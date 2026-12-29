"""Bounded file identities and append-only processing history, independent of Spark.

Callers must serialize writers for a dataset and destination. This ledger is not
a distributed lock or a transaction shared with Bronze, quarantine or audit.
"""

import hashlib
import json
from dataclasses import asdict, dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Protocol

from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    IngestionError,
    ValidationError,
)
from lakehouse_framework.common.helpers import generate_run_id, to_json_serializable, utc_now
from lakehouse_framework.common.validators import validate_non_negative_integer
from lakehouse_framework.ingestion.discovery import DiscoveredFile

STATES = frozenset(
    {"DISCOVERED", "PROCESSING", "SUCCEEDED", "SKIPPED", "FAILED", "RECONCILIATION_REQUIRED"}
)
PHASES = frozenset(
    {"DISCOVERED", "PREPARED", "WRITE_INTENT", "BRONZE_COMMITTED", "CONTROLS_COMMITTED", "COMPLETE"}
)


def normalized_path(path: str) -> str:
    return Path(path).resolve().as_posix()


@dataclass(frozen=True)
class FileIdentity:
    path: str
    file_id: str
    signature: str
    identity_kind: str
    size_bytes: int
    modified_at: datetime
    fingerprint: str | None


def identify_file(
    file: DiscoveredFile,
    *,
    max_hash_bytes: int = 64 * 1024 * 1024,
    allow_weak_identity: bool = False,
) -> FileIdentity:
    """Stream SHA-256 in 1 MiB chunks; larger files require explicit weak-identity opt-in.

    A content signature ignores mtime-only changes. Identity remains path-scoped:
    the same content at a new path is a new file. Size/mtime is only an indicator.
    Producers must keep files immutable until execution completes.
    """
    if (
        isinstance(max_hash_bytes, bool)
        or not isinstance(max_hash_bytes, int)
        or max_hash_bytes <= 0
    ):
        raise ConfigurationError("max_hash_bytes must be positive.")
    if not isinstance(allow_weak_identity, bool):
        raise ConfigurationError("allow_weak_identity must be boolean.")
    if Path(file.path).is_symlink():
        raise IngestionError("Source symlinks are unsupported.")
    path = normalized_path(file.path)
    fingerprint = None
    try:
        p = Path(path)
        if p.is_symlink():
            raise IngestionError("Source symlinks are unsupported.")
        before = p.stat()
        if (
            before.st_size != file.size_bytes
            or abs(before.st_mtime - file.modified_at.timestamp()) > 0.000001
        ):
            raise IngestionError("Source changed since discovery.")
        if file.size_bytes > max_hash_bytes:
            if not allow_weak_identity:
                raise ConfigurationError(
                    "File exceeds hashing bound; authorize weak identity or raise the bound."
                )
        else:
            h = hashlib.sha256()
            total = 0
            with p.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    total += len(chunk)
                    if total > max_hash_bytes:
                        raise IngestionError("Source grew beyond the hashing bound.")
                    h.update(chunk)
            fingerprint = h.hexdigest()
        after = p.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise IngestionError("Source changed while computing identity.")
    except OSError:
        raise IngestionError(
            "File identity read failed; inspect secured storage diagnostics."
        ) from None
    kind = "sha256" if fingerprint is not None else "metadata_size_mtime"
    signature = (
        fingerprint
        or hashlib.sha256(f"{file.size_bytes}:{file.modified_at.isoformat()}".encode()).hexdigest()
    )
    return FileIdentity(
        path,
        hashlib.sha256(path.encode()).hexdigest(),
        signature,
        kind,
        file.size_bytes,
        file.modified_at,
        fingerprint,
    )


@dataclass(frozen=True)
class ReplayRequest:
    paths: tuple[str, ...]
    reason: str
    authorized: bool = False

    def __post_init__(self):
        if self.authorized is not True or not isinstance(self.paths, tuple) or not self.paths:
            raise ConfigurationError("Replay requires explicit authorization and selected paths.")
        if not isinstance(self.reason, str) or not self.reason.strip() or len(self.reason) > 256:
            raise ConfigurationError("Replay requires a short, safe operator reason.")
        if any(not isinstance(p, str) or not p for p in self.paths):
            raise ConfigurationError("Replay paths must be non-empty strings.")


@dataclass(frozen=True)
class FileAttempt:
    event_id: str
    event_at: datetime
    attempt_id: str
    environment: str
    dataset_name: str
    identity: FileIdentity
    destination: str
    first_discovered_at: datetime
    run_id: str
    batch_id: str
    status: str = "DISCOVERED"
    phase: str = "DISCOVERED"
    previous_attempt_id: str | None = None
    replay_reason: str | None = None
    retry_count: int = 0
    source_records: int | None = None
    parsed_records: int | None = None
    accepted_records: int | None = None
    rejected_records: int | None = None
    completed_at: datetime | None = None
    failure_type: str | None = None
    sequence: int = 0
    selection_reason: str = "new"
    data_attempt_id: str | None = None

    def __post_init__(self):
        if self.status not in STATES or self.phase not in PHASES:
            raise ValidationError("Unsupported processing lifecycle.")
        for value in (self.event_at, self.first_discovered_at, self.identity.modified_at):
            if not isinstance(value, datetime) or value.utcoffset() is None:
                raise ValidationError("Processing timestamps must be timezone-aware.")
        validate_non_negative_integer(self.retry_count, "retry count")
        validate_non_negative_integer(self.sequence, "event sequence")
        if self.selection_reason not in {"new", "changed", "retry", "replay", "skip"}:
            raise ValidationError("Unsupported file selection reason.")
        counts = (
            self.source_records,
            self.parsed_records,
            self.accepted_records,
            self.rejected_records,
        )
        if any(v is not None for v in counts):
            for value in counts:
                validate_non_negative_integer(value, "processing count")
            if (
                self.source_records != self.parsed_records
                or self.parsed_records != self.accepted_records + self.rejected_records
            ):
                raise ValidationError("Source, parsed, accepted and rejected counts must balance.")
        if self.status == "SUCCEEDED" and (
            self.phase != "COMPLETE" or self.completed_at is None or self.source_records is None
        ):
            raise ValidationError("Successful processing requires completed counts and controls.")

    def to_dict(self):
        return to_json_serializable(asdict(self))

    @classmethod
    def from_dict(cls, value):
        fields = dict(value)
        identity = dict(fields.pop("identity"))
        identity["modified_at"] = datetime.fromisoformat(identity["modified_at"])
        for name in ("event_at", "first_discovered_at", "completed_at"):
            if fields.get(name) is not None:
                fields[name] = datetime.fromisoformat(fields[name])
        return cls(identity=FileIdentity(**identity), **fields)


def transition(attempt: FileAttempt, status: str, phase: str, **fields) -> FileAttempt:
    return replace(
        attempt,
        event_id=generate_run_id(),
        event_at=utc_now(),
        sequence=attempt.sequence + 1,
        status=status,
        phase=phase,
        **fields,
    )


class FileTracker(Protocol):
    def write(self, attempt: FileAttempt) -> None: ...
    def latest(
        self, environment: str, dataset_name: str, paths: tuple[str, ...]
    ) -> dict[str, FileAttempt]: ...
    def by_attempt(self, attempt_id: str) -> FileAttempt: ...


class InMemoryFileTracker:
    def __init__(self):
        self.records: list[FileAttempt] = []

    def write(self, attempt: FileAttempt):
        if not isinstance(attempt, FileAttempt):
            raise ValidationError("Tracker requires a FileAttempt.")
        self.records.append(attempt)

    def latest(self, environment, dataset_name, paths):
        selected = set(paths)
        return {
            r.identity.path: r
            for r in self.records
            if r.environment == environment
            and r.dataset_name == dataset_name
            and r.identity.path in selected
        }

    def by_attempt(self, attempt_id):
        matches = [r for r in self.records if r.attempt_id == attempt_id]
        if not matches:
            raise ValidationError("Unknown processing attempt.")
        return matches[-1]


def selection_action(
    identity: FileIdentity,
    previous: FileAttempt | None,
    *,
    changed_policy="reject",
    retry_failed=False,
    replay=False,
) -> str:
    if previous is None:
        if replay:
            raise ConfigurationError("Replay requires existing processing history.")
        return "new"
    if previous.status in {"DISCOVERED", "PROCESSING", "RECONCILIATION_REQUIRED"}:
        raise IngestionError(
            "Prior attempt is incomplete; recover or reconcile before retry.",
            error_code="RECONCILIATION_REQUIRED",
        )
    if (
        identity.signature != previous.identity.signature
        or identity.identity_kind != previous.identity.identity_kind
    ):
        if changed_policy != "process_new_version":
            raise IngestionError("Changed file requires the process_new_version policy.")
        return "changed"
    if replay:
        return "replay"
    if previous.status == "FAILED":
        if not retry_failed:
            raise IngestionError("Failed file requires explicit retry_failed policy.")
        return "retry"
    return "skip"


def attempt_json(attempt: FileAttempt) -> str:
    return json.dumps(attempt.to_dict(), allow_nan=False, sort_keys=True)
