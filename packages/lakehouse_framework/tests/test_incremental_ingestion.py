"""Identity, eligibility, history and real orchestration failure-window contracts."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    IngestionError,
    ValidationError,
)
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.config import ConfigurationManager
from lakehouse_framework.ingestion import BatchFileIngestion, FileDiscovery
from lakehouse_framework.ingestion.incremental import IncrementalFileIngestion, incremental_settings
from lakehouse_framework.ingestion.reconciliation import (
    InMemoryReconciliationStore,
    reconcile_counts,
)
from lakehouse_framework.ingestion.tracking import (
    FileAttempt,
    InMemoryFileTracker,
    ReplayRequest,
    identify_file,
    selection_action,
    transition,
)
from lakehouse_framework.monitoring import DatasetRegistry, InMemoryAuditSink


@pytest.fixture
def identity(tmp_path):
    path = tmp_path / "data.json"
    path.write_text('{"id":1}\n')
    file = FileDiscovery().discover(path).files[0]
    return identify_file(file)


def attempt(identity, **values):
    now = utc_now()
    return FileAttempt(
        generate_run_id(),
        now,
        generate_run_id(),
        "test",
        "dataset",
        identity,
        "development.bronze.dataset",
        now,
        generate_run_id(),
        generate_run_id(),
        **values,
    )


def succeeded(identity):
    return attempt(
        identity,
        status="SUCCEEDED",
        phase="COMPLETE",
        source_records=4,
        parsed_records=4,
        accepted_records=4,
        rejected_records=0,
        completed_at=utc_now(),
    )


def test_content_identity_is_path_scoped_and_detects_same_size_same_mtime_change(identity):
    import os

    path = Path(identity.path)
    before = path.stat()
    path.write_text('{"id":2}\n')
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    changed = identify_file(FileDiscovery().discover(path).files[0])
    assert changed.file_id == identity.file_id
    assert changed.signature != identity.signature
    assert changed.identity_kind == "sha256"
    assert (
        selection_action(changed, succeeded(identity), changed_policy="process_new_version")
        == "changed"
    )
    with pytest.raises(IngestionError, match="Changed file"):
        selection_action(changed, succeeded(identity))
    other = path.with_name("copy.json")
    other.write_bytes(path.read_bytes())
    copied = identify_file(FileDiscovery().discover(other).files[0])
    assert copied.signature == changed.signature and copied.file_id != changed.file_id


def test_identity_bounds_require_weak_opt_in_and_detect_discovery_change(identity):
    file = FileDiscovery().discover(identity.path).files[0]
    with pytest.raises(ConfigurationError, match="hashing bound"):
        identify_file(file, max_hash_bytes=1)
    weak = identify_file(file, max_hash_bytes=1, allow_weak_identity=True)
    assert weak.fingerprint is None and weak.identity_kind == "metadata_size_mtime"
    Path(identity.path).write_text("changed")
    with pytest.raises(IngestionError, match="changed since discovery"):
        identify_file(file)


@pytest.mark.parametrize("status", ["DISCOVERED", "PROCESSING", "RECONCILIATION_REQUIRED"])
def test_ambiguous_history_blocks_retry_and_replay(identity, status):
    prior = attempt(identity, status=status)
    for replay in (False, True):
        with pytest.raises(IngestionError) as error:
            selection_action(identity, prior, retry_failed=True, replay=replay)
        assert error.value.error_code == "RECONCILIATION_REQUIRED"


def test_skip_retry_and_authorized_replay_are_distinct(identity):
    assert selection_action(identity, None) == "new"
    assert selection_action(identity, succeeded(identity)) == "skip"
    assert selection_action(identity, succeeded(identity), replay=True) == "replay"
    failed = attempt(identity, status="FAILED", failure_type="ControlledFailure")
    with pytest.raises(IngestionError, match="retry_failed"):
        selection_action(identity, failed)
    assert selection_action(identity, failed, retry_failed=True) == "retry"
    with pytest.raises(ConfigurationError):
        ReplayRequest((identity.path,), "operator replay")
    assert ReplayRequest((identity.path,), "operator replay", authorized=True).authorized


def test_history_roundtrip_keeps_counts_and_original_attempt(identity):
    original = succeeded(identity)
    restored = FileAttempt.from_dict(original.to_dict())
    assert restored == original
    tracker = InMemoryFileTracker()
    tracker.write(original)
    replayed = replace(
        original,
        event_id=generate_run_id(),
        attempt_id=generate_run_id(),
        previous_attempt_id=original.attempt_id,
        run_id=generate_run_id(),
        batch_id=generate_run_id(),
    )
    tracker.write(replayed)
    assert tracker.by_attempt(original.attempt_id) == original
    assert tracker.latest("test", "dataset", (identity.path,))[identity.path] == replayed
    assert tracker.latest("dev", "dataset", (identity.path,)) == {}


@pytest.mark.parametrize(
    "bronze,quarantine,valid,status",
    [
        (4, 0, True, "MATCHED"),
        (3, 0, True, "MISMATCH"),
        (4, 1, True, "MISMATCH"),
        (None, 0, True, "MISSING_METADATA"),
        (4, 0, False, "MISSING_METADATA"),
    ],
)
def test_count_reconciliation_uses_attributed_destinations(
    identity, bronze, quarantine, valid, status
):
    record = reconcile_counts(
        succeeded(identity),
        bronze_records=bronze,
        quarantine_records=quarantine,
        metadata_valid=valid,
    )
    assert record.status == status and record.level == "count"
    assert record.attempt_id


def test_empty_and_rejected_record_counts(identity):
    empty = attempt(
        identity, source_records=0, parsed_records=0, accepted_records=0, rejected_records=0
    )
    assert reconcile_counts(empty, bronze_records=0, quarantine_records=0).status == "MATCHED"
    mixed = attempt(
        identity, source_records=4, parsed_records=4, accepted_records=2, rejected_records=2
    )
    assert reconcile_counts(mixed, bronze_records=2, quarantine_records=2).status == "MATCHED"
    with pytest.raises(ValidationError):
        replace(mixed, accepted_records=3)
    with pytest.raises(ValidationError):
        reconcile_counts(mixed, bronze_records=-1, quarantine_records=2)


@pytest.fixture
def engine(identity):
    tracker = InMemoryFileTracker()
    audits = InMemoryAuditSink()
    return IncrementalFileIngestion(
        Mock(),
        tracker=tracker,
        reconciliation_store=InMemoryReconciliationStore(),
        audit_sink=audits,
    )


def test_interrupted_before_write_can_be_recovered_for_explicit_retry(engine, identity):
    record = attempt(identity, status="PROCESSING", phase="PREPARED")
    engine.tracker.write(record)
    with pytest.raises(ConfigurationError):
        engine.recover(record.attempt_id)
    result = engine.recover(record.attempt_id, authorized=True)
    assert result.status == "FAILED" and result.failure_type == "InterruptedBeforeWrite"
    assert selection_action(identity, result, retry_failed=True) == "retry"


@pytest.mark.parametrize("bronze,expected", [(4, "SUCCEEDED"), (0, "RECONCILIATION_REQUIRED")])
def test_recovery_never_rewrites_a_possible_commit(engine, identity, monkeypatch, bronze, expected):
    from lakehouse_framework.ingestion import incremental

    record = transition(succeeded(identity), "RECONCILIATION_REQUIRED", "WRITE_INTENT")
    engine.tracker.write(record)
    monkeypatch.setattr(incremental, "bronze_attempt_count", lambda *_: (bronze, True))
    write = Mock()
    monkeypatch.setattr(incremental, "write_delta_batch", write)
    result = engine.recover(record.attempt_id, authorized=True)
    assert result.status == expected
    write.assert_not_called()
    assert engine.reconciliation_store.records[-1].bronze_records == bronze


def registry_for(identity, **incremental):
    cfg = ConfigurationManager().load(
        {
            "name": "dataset",
            "source": {"type": "file", "path": identity.path, "format": "json"},
            "destination": {"table": "development.bronze.dataset"},
            "execution": {"parameters": {"strategy": "incremental", "incremental": incremental}},
        },
        environment="test",
    )
    registry = DatasetRegistry()
    registry.register(cfg)
    return registry


def test_repeat_skip_is_recorded_and_does_not_read_or_write_source(engine, identity, monkeypatch):
    previous = succeeded(identity)
    engine.tracker.write(previous)
    engine.reconcile = Mock(return_value=SimpleNamespace(status="MATCHED"))
    engine._process = Mock(side_effect=AssertionError("Skipped file must not be read by Spark"))
    result = engine.run(
        registry_for(identity), "dataset", ExecutionContext("p", "ingest", environment="test")
    )
    assert result.skipped_files == 1 and result.accepted_records == 0
    assert result.attempts[0].previous_attempt_id == previous.attempt_id
    assert result.attempts[0].status == "SKIPPED"
    assert result.audit.status == "success"
    engine._process.assert_not_called()


def test_reused_context_and_destination_changes_do_not_skip_unwritten_destination(engine, identity):
    previous = succeeded(identity)
    engine.tracker.write(previous)
    with pytest.raises(ConfigurationError, match="new run"):
        engine.run(
            registry_for(identity),
            "dataset",
            ExecutionContext("p", "i", environment="test", run_id=previous.run_id),
        )
    engine.tracker.records[-1] = replace(previous, destination="development.bronze.other")
    with pytest.raises(ConfigurationError, match="destination changed"):
        engine.run(
            registry_for(identity), "dataset", ExecutionContext("p", "i", environment="test")
        )


def test_replay_creates_new_attempt_and_links_history(engine, identity):
    prior = succeeded(identity)
    engine.tracker.write(prior)

    def process(file, record, *_):
        result = transition(
            record,
            "PROCESSING",
            "CONTROLS_COMMITTED",
            source_records=4,
            parsed_records=4,
            accepted_records=4,
            rejected_records=0,
        )
        engine.tracker.write(result)
        return result

    engine._process = process
    result = engine.run(
        registry_for(identity),
        "dataset",
        ExecutionContext("p", "i", environment="test"),
        replay=ReplayRequest((identity.path,), "acceptance replay", True),
    )
    current = result.attempts[0]
    assert current.attempt_id != prior.attempt_id and current.run_id != prior.run_id
    assert (
        current.previous_attempt_id == prior.attempt_id
        and current.replay_reason == "acceptance replay"
    )
    assert current.status == "SUCCEEDED" and engine.tracker.by_attempt(prior.attempt_id) == prior


def test_failed_retry_and_terminal_audit_failure_keep_tracker_unsuccessful(engine, identity):
    prior = attempt(identity, status="FAILED", failure_type="ControlledFailure")
    engine.tracker.write(prior)

    def process(file, record, *_):
        assert record.previous_attempt_id == prior.attempt_id and record.retry_count == 1
        result = transition(
            record,
            "PROCESSING",
            "CONTROLS_COMMITTED",
            source_records=4,
            parsed_records=4,
            accepted_records=4,
            rejected_records=0,
        )
        engine.tracker.write(result)
        return result

    engine._process = process

    class FailedCompletion(InMemoryAuditSink):
        def write(self, record):
            if record.status == "success":
                raise OSError("synthetic audit unavailable")
            super().write(record)

    engine.audit_sink = FailedCompletion()
    with pytest.raises(IngestionError):
        engine.run(
            registry_for(identity, retry_failed=True),
            "dataset",
            ExecutionContext("p", "i", environment="test"),
        )
    current = engine.tracker.latest("test", "dataset", (identity.path,))[identity.path]
    assert current.status == "PROCESSING" and current.phase == "CONTROLS_COMMITTED"
    assert engine.audit_sink.records[-1].status == "failed"
    with pytest.raises(IngestionError):
        selection_action(identity, current, retry_failed=True)


@pytest.mark.parametrize(
    "settings",
    [
        {"retry_failed": "true"},
        {"unknown": 1},
        {"changed_policy": "overwrite"},
        {"rejection_policy": "ignore"},
        {"required_fields": "id"},
        {"max_hash_bytes": True},
    ],
)
def test_invalid_settings_fail_before_spark(identity, settings):
    configuration = registry_for(identity, **settings).get("dataset", environment="test")
    with pytest.raises(ConfigurationError):
        incremental_settings(configuration)


def test_batch_dispatches_explicit_incremental_strategy(engine, identity, monkeypatch):
    import lakehouse_framework.ingestion.incremental as module

    cls = Mock(return_value=engine)
    engine.run = Mock(return_value="incremental_result")
    monkeypatch.setattr(module, "IncrementalFileIngestion", cls)
    batch = BatchFileIngestion(
        Mock(), tracker=engine.tracker, reconciliation_store=engine.reconciliation_store
    )
    assert (
        batch.run(registry_for(identity), "dataset", ExecutionContext("p", "i", environment="test"))
        == "incremental_result"
    )
    assert cls.call_args.kwargs["tracker"] is engine.tracker


@pytest.mark.parametrize(
    "failure", ["parse", "write", "tracker_after_write", "reconcile", "source_after_write", None]
)
def test_real_orchestration_write_windows(engine, identity, monkeypatch, failure):
    """Mock platform IO only; exercise actual intents, failures and recovery gates."""
    import sys
    from types import ModuleType

    from lakehouse_framework.ingestion import incremental

    sql = ModuleType("pyspark.sql")
    sql.functions = Mock()
    monkeypatch.setitem(sys.modules, "pyspark", ModuleType("pyspark"))
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)
    source = SimpleNamespace(dataframe=object(), inspect=lambda: object())
    monkeypatch.setattr(incremental, "read_source", Mock(return_value=source))
    profile = Mock(return_value=SimpleNamespace(record_count=4))
    if failure == "parse":
        profile.side_effect = ValueError("SYNTHETIC_SENSITIVE_PARSE_TEXT")
    monkeypatch.setattr(incremental, "profile_dataframe", profile)
    monkeypatch.setattr(incremental, "enrich_attempt", lambda *_: object())
    committed = []

    def write(*_):
        if failure == "write":
            raise OSError("SYNTHETIC_UNCERTAIN_WRITE")
        committed.append(True)

    monkeypatch.setattr(incremental, "write_delta_batch", write)
    engine.reconcile = Mock(
        return_value=SimpleNamespace(status="MISMATCH" if failure == "reconcile" else "MATCHED")
    )
    original_write = engine.tracker.write

    def tracker_write(record):
        if failure == "tracker_after_write" and (
            record.phase == "BRONZE_COMMITTED" or record.status == "RECONCILIATION_REQUIRED"
        ):
            raise OSError("SYNTHETIC_TRACKER_OUTAGE")
        original_write(record)

    engine.tracker.write = tracker_write
    if failure == "source_after_write":
        identify = Mock(side_effect=[identity, identity, IngestionError("Source changed")])
        monkeypatch.setattr(incremental, "identify_file", identify)
    if failure:
        with pytest.raises(IngestionError) as error:
            engine.run(
                registry_for(identity), "dataset", ExecutionContext("p", "i", environment="test")
            )
        assert "SYNTHETIC_" not in str(error.value)
    else:
        result = engine.run(
            registry_for(identity), "dataset", ExecutionContext("p", "i", environment="test")
        )
        assert result.accepted_records == 4 and result.attempts[0].status == "SUCCEEDED"
    latest = engine.tracker.latest("test", "dataset", (identity.path,))[identity.path]
    if failure == "parse":
        assert latest.status == "FAILED" and not committed
        assert selection_action(identity, latest, retry_failed=True) == "retry"
    elif failure:
        assert latest.status in {"PROCESSING", "RECONCILIATION_REQUIRED"}
        with pytest.raises(IngestionError):
            selection_action(identity, latest, retry_failed=True)
        if failure == "tracker_after_write":
            assert latest.phase == "WRITE_INTENT" and committed
        if failure == "source_after_write":
            assert latest.failure_type == "SOURCE_CHANGED"
            with pytest.raises(IngestionError):
                engine.recover(latest.attempt_id, authorized=True)
    else:
        assert latest.sequence > 0 and committed


def test_delta_adapter_contracts_and_tampered_payload(engine, identity):
    import json

    from lakehouse_framework.ingestion.delta import DeltaFileTracker, DeltaReconciliationStore
    from lakehouse_framework.ingestion.tracking import attempt_json

    record = succeeded(identity)
    delta = DeltaFileTracker(Mock(), "development.config.tracker")
    delta._append = Mock()
    delta.write(record)
    row = delta._append.call_args.args[0][0]
    assert json.loads(row["payload_json"]) == record.to_dict()
    assert delta._decode(row) == record
    row["event_sequence"] += 1
    with pytest.raises(ValidationError):
        delta._decode(row)
    store = DeltaReconciliationStore(Mock(), "development.config.reconciliation")
    store._append = Mock()
    result = reconcile_counts(record, bronze_records=4, quarantine_records=0)
    store.write(result)
    assert store._append.call_args.args[0][0]["status"] == "MATCHED"
    assert "fingerprint" in attempt_json(record)


def test_repeated_skips_reconcile_original_write_not_only_zero_new_rows(engine, identity):
    original = succeeded(identity)
    engine.tracker.write(original)
    engine.reconcile = Mock(return_value=SimpleNamespace(status="MATCHED"))
    for _ in range(2):
        result = engine.run(
            registry_for(identity), "dataset", ExecutionContext("p", "i", environment="test")
        )
        assert result.attempts[0].data_attempt_id == original.attempt_id
    engine.reconcile = Mock(return_value=SimpleNamespace(status="MISMATCH"))
    with pytest.raises(IngestionError, match="Previously committed"):
        engine.run(
            registry_for(identity), "dataset", ExecutionContext("p", "i", environment="test")
        )
    blocked = engine.tracker.latest("test", "dataset", (identity.path,))[identity.path]
    assert blocked.attempt_id == original.attempt_id and blocked.accepted_records == 4
    assert blocked.status == "RECONCILIATION_REQUIRED"


def test_sequence_survives_clock_ties_and_audit_repair_uses_new_execution(
    engine, identity, monkeypatch
):
    from lakehouse_framework.ingestion import incremental

    original = succeeded(identity)
    pending = transition(original, "PROCESSING", "WRITE_INTENT")
    assert pending.sequence > original.sequence
    engine.tracker.write(pending)
    monkeypatch.setattr(incremental, "bronze_attempt_count", lambda *_: (4, True))
    repaired = engine.recover(pending.attempt_id, authorized=True)
    assert repaired.sequence > pending.sequence
    assert engine.audit_sink.records[-1].run_id != original.run_id
    assert engine.audit_sink.records[-1].batch_id != original.batch_id
