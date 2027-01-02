"""Bounded GET acquisition into immutable JSON landing files; no Spark dependency.

Only a completed acquisition is exposed to file ingestion. Identical response pages
produce identical landing paths, allowing the existing content-based file tracker
to suppress unchanged input. Landing publication and Delta writes are separate.
"""

import hashlib
import json
import math
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from lakehouse_framework.common.exceptions import ConfigurationError, IngestionError
from lakehouse_framework.config.models import DatasetConfig
from lakehouse_framework.config.validator import validate_configuration
from lakehouse_framework.monitoring.audit import AuditExecution


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(value):
    return hashlib.sha256(value).hexdigest()


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def get_response(url, headers, timeout, maximum):
    """No redirects: authentication must never be forwarded to another endpoint."""
    opener = build_opener(_NoRedirect())
    try:
        with opener.open(Request(url, headers=headers), timeout=timeout) as response:
            body = response.read(maximum + 1)
            return response.status, dict(response.headers), body
    except HTTPError as error:
        # Never retain a server body, reason, request URL or exception chain.
        return error.code, {"Retry-After": error.headers.get("Retry-After", "0")}, b""


@dataclass(frozen=True, repr=False)
class RestPolicy:
    query: dict = field(default_factory=dict)
    pagination: str = "offset"
    size_parameter: str = "limit"
    position_parameter: str = "offset"
    start: int = 0
    page_size: int = 1000
    max_pages: int = 20
    max_records: int = 20000
    timeout_seconds: float = 30
    max_attempts: int = 3
    max_response_bytes: int = 8 * 1024 * 1024
    max_total_bytes: int = 64 * 1024 * 1024
    retry_delay_seconds: float = 1
    rate_delay_seconds: float = 0
    records_path: tuple = ()

    def __post_init__(self):
        limits = {
            "start": (0, 1000000000),
            "page_size": (1, 10000),
            "max_pages": (1, 1000),
            "max_records": (1, 1000000),
            "max_attempts": (1, 5),
            "max_response_bytes": (1, 64 * 1024 * 1024),
            "max_total_bytes": (1, 256 * 1024 * 1024),
        }
        for name, (low, high) in limits.items():
            value = getattr(self, name)
            if type(value) is not int or not low <= value <= high:
                raise ConfigurationError("REST integer bound is invalid: " + name)
        for name, low, high in (
            ("timeout_seconds", 0.1, 120),
            ("retry_delay_seconds", 0, 30),
            ("rate_delay_seconds", 0, 30),
        ):
            value = getattr(self, name)
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or not low <= value <= high
            ):
                raise ConfigurationError("REST time bound is invalid: " + name)
        if self.pagination not in {"offset", "page"}:
            raise ConfigurationError("REST pagination must be offset or page.")
        for value in (self.size_parameter, self.position_parameter):
            if not isinstance(value, str) or not value or len(value) > 100:
                raise ConfigurationError("REST pagination parameter is invalid.")
        if self.size_parameter == self.position_parameter:
            raise ConfigurationError("REST pagination parameters must differ.")
        if not isinstance(self.query, dict) or any(
            not isinstance(k, str)
            or not k
            or type(v) not in (str, int, float, bool)
            or (isinstance(v, float) and not math.isfinite(v))
            for k, v in self.query.items()
        ):
            raise ConfigurationError("REST query must contain scalar parameters.")
        if {self.size_parameter, self.position_parameter} & self.query.keys():
            raise ConfigurationError("REST query cannot override pagination controls.")
        if not isinstance(self.records_path, (list, tuple)) or any(
            not isinstance(key, str) or not key for key in self.records_path
        ):
            raise ConfigurationError("REST records_path must contain object keys.")
        object.__setattr__(self, "query", dict(self.query))
        object.__setattr__(self, "records_path", tuple(self.records_path))


@dataclass(frozen=True)
class RestLanding:
    records_path: str
    files: tuple
    record_count: int
    page_count: int
    selection_limited: bool
    manifest_path: str

    def file_configuration(self, configuration: DatasetConfig) -> DatasetConfig:
        """Use the existing incremental batch engine, registry and processed-file tracker."""
        values = configuration.to_dict()
        values["source"] = {"type": "file", "format": "json", "path": self.records_path}
        values["execution"]["parameters"]["strategy"] = "incremental"
        return validate_configuration(values)


class RestAcquisition:
    def __init__(self, *, transport=get_response, sleep=time.sleep, secret_resolver=None):
        self.transport = transport
        self.sleep = sleep
        self.secret_resolver = secret_resolver

    def _request(self, url, headers, policy):
        for attempt in range(policy.max_attempts):
            try:
                status, response_headers, body = self.transport(
                    url, headers, policy.timeout_seconds, policy.max_response_bytes
                )
            except (URLError, TimeoutError, OSError):
                status, response_headers, body = 503, {}, b""
            if status == 200:
                if len(body) > policy.max_response_bytes:
                    raise IngestionError("REST response exceeded its configured byte limit.")
                return body
            if status not in {408, 429, 500, 502, 503, 504}:
                raise IngestionError("REST request failed with HTTP status " + str(status))
            if attempt + 1 < policy.max_attempts:
                try:
                    retry_after = float(response_headers.get("Retry-After", "0"))
                    if not math.isfinite(retry_after):
                        retry_after = 0
                except (ValueError, TypeError):
                    retry_after = 0
                delay = max(policy.retry_delay_seconds * 2**attempt, retry_after)
                self.sleep(min(30, max(0, delay)))
        raise IngestionError("REST retry budget exhausted; acquisition was not published.")

    def acquire(self, configuration, context, landing_root, *, audit_sink=None):
        if not isinstance(configuration, DatasetConfig) or configuration.source.type != "api":
            raise ConfigurationError("REST acquisition requires a typed API dataset.")
        source = configuration.source
        if source.method != "GET" or not source.url.startswith("https://"):
            raise ConfigurationError("REST acquisition requires HTTPS GET.")
        if (
            not configuration.execution.enabled
            or context.environment != configuration.environment.name
        ):
            raise ConfigurationError("REST execution must be enabled in the matching environment.")
        try:
            policy = RestPolicy(**source.options)
        except TypeError:
            raise ConfigurationError("Unsupported REST policy fields.") from None
        headers = {"Accept": "application/json", "User-Agent": "lakehouse-framework"}
        if source.authentication is not None:
            if self.secret_resolver is None:
                raise ConfigurationError(
                    "REST authentication requires an explicit secret resolver."
                )
            try:
                value = self.secret_resolver(source.authentication)
                if not isinstance(value, str) or not value or any(c in value for c in "\r\n"):
                    raise ValueError
                headers["Authorization"] = "Bearer " + value
            except Exception:
                raise ConfigurationError("REST authentication resolution failed.") from None
        audit = AuditExecution(context, configuration.name, audit_sink)
        audit.start()
        try:
            pages, total, size = [], 0, 0
            selection_limited = False
            for index in range(policy.max_pages):
                requested = min(policy.page_size, policy.max_records - total)
                query = dict(policy.query)
                query[policy.size_parameter] = requested
                query[policy.position_parameter] = policy.start + (
                    index * policy.page_size if policy.pagination == "offset" else index
                )
                body = self._request(source.url + "?" + urlencode(query), headers, policy)
                try:
                    records = json.loads(body)
                    for key in policy.records_path:
                        records = records[key]
                    if not isinstance(records, list) or any(
                        not isinstance(r, dict) for r in records
                    ):
                        raise ValueError
                    if len(records) > requested:
                        raise ValueError
                    content = b"".join(_json(row) + b"\n" for row in records)
                except (ValueError, TypeError, KeyError, OverflowError):
                    raise IngestionError(
                        "REST response violated the JSON record contract."
                    ) from None
                size += max(len(body), len(content))
                if size > policy.max_total_bytes:
                    raise IngestionError("REST acquisition exceeded its total byte limit.")
                total += len(records)
                if records:
                    pages.append((content, len(records)))
                if total == policy.max_records:
                    selection_limited = True
                    break
                if len(records) < requested:
                    break
                if index + 1 == policy.max_pages:
                    raise IngestionError(
                        "REST page budget exhausted before completing the selection."
                    )
                if policy.rate_delay_seconds:
                    self.sleep(policy.rate_delay_seconds)
            request_sha = _sha(_json(source.to_dict()))
            collection_sha = _sha(_json([_sha(data) for data, _ in pages]))
            root = Path(landing_root) / request_sha[:20] / collection_sha[:20]
            records_dir = root / "records"
            records_dir.mkdir(parents=True, exist_ok=True)
            files = []
            for index, (content, count) in enumerate(pages):
                path = records_dir / f"page-{index:05d}-{_sha(content)[:16]}.json"
                self._immutable(path, content)
                files.append({"path": str(path), "sha256": _sha(content), "records": count})
            # Stable completion manifest contains no request/header/record values.
            manifest = {
                "request_sha256": request_sha,
                "collection_sha256": collection_sha,
                "record_count": total,
                "selection_limited": selection_limited,
                "files": files,
            }
            manifest_path = root / "completed.json"
            self._immutable(manifest_path, _json(manifest))
            # Retrieval receipts are independent of stable completion identity.
            self._immutable(
                root / f"retrieval-{_sha(context.run_id.encode())[:20]}.json",
                _json(
                    {
                        "run_id": context.run_id,
                        "batch_id": context.batch_id,
                        "retrieved_at": datetime.now(UTC).isoformat(),
                        "record_count": total,
                        "request_sha256": request_sha,
                        "collection_sha256": collection_sha,
                    }
                ),
            )
            audit.complete(total)
            return RestLanding(
                str(records_dir),
                tuple(files),
                total,
                len(pages),
                selection_limited,
                str(manifest_path),
            )
        except Exception as error:
            audit.fail(error)
            raise IngestionError(
                "REST acquisition failed; consult safe audit failure type."
            ) from None

    @staticmethod
    def _immutable(path, content):
        if path.exists():
            if path.read_bytes() != content:
                raise IngestionError("Landing artifact collision; existing content was preserved.")
        else:
            with path.open("xb") as stream:
                stream.write(content)
