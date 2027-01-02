import json
from pathlib import Path
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ConfigurationError, IngestionError
from lakehouse_framework.config.validator import validate_configuration
from lakehouse_framework.ingestion.rest import RestAcquisition, RestPolicy
from lakehouse_framework.monitoring.audit import InMemoryAuditSink


def configuration(**options):
    return validate_configuration(
        {
            "name": "customer_inventory",
            "environment": {"name": "dev"},
            "source": {"type": "api", "url": "https://example.org/inventory", "options": options},
            "destination": {"table": "demo.bronze.inventory"},
        }
    )


def context():
    return ExecutionContext("inventory", "rest", "dev")


@pytest.mark.parametrize("pagination,start,positions", [("offset", 0, [0, 2]), ("page", 1, [1, 2])])
def test_pages_publish_stable_landing_and_connect_existing_tracker(
    tmp_path, pagination, start, positions
):
    calls = []

    def transport(url, headers, timeout, maximum):
        query = parse_qs(urlsplit(url).query)
        calls.append(int(query["offset"][0]))
        assert headers["Accept"] == "application/json" and timeout == 30 and maximum > 0
        return 200, {}, json.dumps([{"id": i} for i in range(2)]).encode()

    cfg = configuration(pagination=pagination, start=start, page_size=2, max_records=4)
    sink = InMemoryAuditSink()
    client = RestAcquisition(transport=transport)
    first = client.acquire(cfg, context(), tmp_path, audit_sink=sink)
    again = client.acquire(cfg, context(), tmp_path)
    assert calls == positions * 2
    assert first.files == again.files and first.record_count == 4 and first.selection_limited
    assert [r.status for r in sink.records] == ["running", "success"]
    file_cfg = first.file_configuration(cfg)
    assert file_cfg.source.format == "json"
    assert file_cfg.execution.parameters["strategy"] == "incremental"
    assert file_cfg.source.path == first.records_path
    assert json.loads(open(first.manifest_path).read())["record_count"] == 4


def test_nested_records_short_page_and_empty(tmp_path):
    client = RestAcquisition(transport=lambda *a: (200, {}, b'{"data":[]}'))
    result = client.acquire(configuration(records_path=["data"]), context(), tmp_path)
    assert result.record_count == result.page_count == 0 and not result.selection_limited


def test_explicit_execution_id_cannot_escape_landing_directory(tmp_path):
    ctx = context()
    ctx.run_id = "../../outside"
    result = RestAcquisition(transport=lambda *a: (200, {}, b"[]")).acquire(
        configuration(), ctx, tmp_path
    )
    root = Path(result.manifest_path).parent
    assert len(list(root.glob("retrieval-*.json"))) == 1
    assert all(p.resolve().is_relative_to(tmp_path.resolve()) for p in root.iterdir())


def test_retry_rate_limits_are_bounded(tmp_path):
    responses = iter([(429, {"Retry-After": "999"}, b""), (503, {}, b""), (200, {}, b"[]")])
    sleeps = []
    client = RestAcquisition(transport=lambda *a: next(responses), sleep=sleeps.append)
    client.acquire(configuration(), context(), tmp_path)
    assert sleeps == [30, 2]


@pytest.mark.parametrize(
    "response", [b"private-token-not-json", b"[1]", b"[NaN]", b"[{},{}]", b"null"]
)
def test_malformed_or_oversized_page_does_not_publish(tmp_path, response):
    sink = InMemoryAuditSink()
    client = RestAcquisition(transport=lambda *a: (200, {}, response))
    with pytest.raises(IngestionError, match="acquisition failed") as error:
        client.acquire(configuration(page_size=1), context(), tmp_path, audit_sink=sink)
    assert "private-token" not in str(error.value) and error.value.__suppress_context__
    assert not list(tmp_path.rglob("completed.json"))
    assert sink.records[-1].status == "failed"


@pytest.mark.parametrize(
    "options,body",
    [
        ({"max_response_bytes": 2}, b"[{}]"),
        ({"max_total_bytes": 2}, b"[{}]"),
        ({"max_pages": 1, "page_size": 1}, b"[{}]"),
    ],
)
def test_acquisition_budgets(options, body, tmp_path):
    with pytest.raises(IngestionError):
        RestAcquisition(transport=lambda *a: (200, {}, body)).acquire(
            configuration(**options), context(), tmp_path
        )
    assert not list(tmp_path.rglob("completed.json"))


def test_timeout_and_nonretryable_status_safe(tmp_path):
    calls, sleeps = [], []

    def transport(*args):
        calls.append(1)
        raise URLError("credential-sensitive-query")

    with pytest.raises(IngestionError) as error:
        RestAcquisition(transport=transport, sleep=sleeps.append).acquire(
            configuration(max_attempts=2), context(), tmp_path
        )
    assert len(calls) == 2 and len(sleeps) == 1
    assert "credential" not in str(error.value)
    with pytest.raises(IngestionError):
        RestAcquisition(transport=lambda *a: (302, {}, b"secret")).acquire(
            configuration(), context(), tmp_path
        )


def test_secret_remains_unresolved_until_injected(tmp_path):
    raw = configuration().to_dict()
    raw["source"]["authentication"] = {"secret_ref": {"scope": "demo", "key": "api"}}
    cfg = validate_configuration(raw)
    with pytest.raises(ConfigurationError, match="resolver"):
        RestAcquisition().acquire(cfg, context(), tmp_path)
    observed = []

    def transport(url, headers, *args):
        observed.append(headers["Authorization"])
        return 200, {}, b"[]"

    RestAcquisition(transport=transport, secret_resolver=lambda ref: "sensitive").acquire(
        cfg, context(), tmp_path
    )
    assert observed == ["Bearer sensitive"]
    assert all("sensitive" not in p.read_text() for p in tmp_path.rglob("*.json"))


@pytest.mark.parametrize(
    "options",
    [
        {"max_pages": 0},
        {"max_attempts": 6},
        {"timeout_seconds": float("nan")},
        {"query": {"limit": "override"}},
        {"records_path": "data"},
        {"pagination": "cursor"},
        {"size_parameter": "offset"},
        {"query": {"nested": {}}},
        {"page_size": True},
    ],
)
def test_policy_rejects_invalid_limits(options):
    with pytest.raises(ConfigurationError):
        RestPolicy(**options)
