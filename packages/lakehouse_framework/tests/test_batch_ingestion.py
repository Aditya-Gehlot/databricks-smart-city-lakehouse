"""Batch orchestration and data-integrity contracts without requiring Spark."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    IngestionError,
    ValidationError,
)
from lakehouse_framework.config import ConfigurationManager
from lakehouse_framework.ingestion import BatchFileIngestion
from lakehouse_framework.ingestion.batch import (
    add_ingestion_metadata,
    validate_batch_configuration,
    write_delta_batch,
)
from lakehouse_framework.ingestion.discovery import DiscoveredFile, FileInventory
from lakehouse_framework.monitoring import DatasetRegistry, InMemoryAuditSink
from lakehouse_framework.profiling import DatasetProfile, SchemaInspection
from lakehouse_framework.profiling.delta import DeltaProfileStore


def configuration(**overrides):
    raw = {
        "name": "independent_dataset",
        "source": {"type": "file", "path": "/tmp/data.csv", "format": "csv"},
        "destination": {"table": "other.bronze.dataset"},
    }
    raw.update(overrides)
    return ConfigurationManager().load(raw, environment="test")


@pytest.mark.parametrize(
    "destination",
    [
        {"table": "other.bronze.dataset", "write_mode": "overwrite"},
        {"table": "other.bronze.dataset", "write_mode": "merge"},
        {"table": "other.bronze.dataset", "options": {"mergeSchema": True}},
    ],
)
def test_unsafe_write_intentions_rejected(destination):
    with pytest.raises(ConfigurationError):
        validate_batch_configuration(
            configuration(destination=destination),
            ExecutionContext("p", "ingest", environment="test"),
        )


@pytest.mark.parametrize(
    "options",
    [
        {"mode": "PERMISSIVE"},
        {"mode": "DROPMALFORMED"},
        {"ignoreCorruptFiles": True},
        {"ignoreMissingFiles": "true"},
    ],
)
def test_no_silent_reader_data_loss(options):
    config = configuration(
        source={"type": "file", "path": "/tmp/a.csv", "format": "csv", "options": options}
    )
    with pytest.raises(ConfigurationError):
        validate_batch_configuration(config, ExecutionContext("p", "ingest", environment="test"))


@pytest.mark.parametrize(
    "overrides",
    [
        {"execution": {"enabled": False}},
        {"source": {"type": "api", "url": "https://example.invalid"}},
        {"source": {"type": "file", "path": "/tmp/a.xml", "format": "xml"}},
        {"execution": {"parameters": {"discovery": [1]}}},
        {"execution": {"parameters": {"discovery": {"unexpected": True}}}},
    ],
)
def test_batch_preconditions(overrides):
    with pytest.raises(ConfigurationError):
        validate_batch_configuration(
            configuration(**overrides), ExecutionContext("p", "ingest", environment="test")
        )


def test_context_mismatch():
    with pytest.raises(ConfigurationError):
        validate_batch_configuration(configuration(), ExecutionContext("p", "ingest"))


@pytest.mark.parametrize("name", ["_lh_run_id", "_LH_DATASET", "_metadata"])
def test_source_metadata_collisions_fail_before_spark_import(name):
    with pytest.raises(ValidationError):
        add_ingestion_metadata(
            SimpleNamespace(columns=[name]), ExecutionContext("p", "ingest"), "data"
        )


def frame_and_spark(exists=False, mismatch=False):
    frame = Mock()
    frame.schema = [SimpleNamespace(name="id", dataType="long")]
    frame.write.format.return_value = frame.write
    frame.write.option.return_value = frame.write
    frame.write.mode.return_value = frame.write
    spark = Mock()
    spark.catalog.tableExists.return_value = exists
    spark.table.return_value.schema = [
        SimpleNamespace(name="id", dataType="string" if mismatch else "long")
    ]
    return frame, spark


@pytest.mark.parametrize("mode", ["append", "errorifexists"])
def test_writer_never_enables_overwrite_or_schema_evolution(mode):
    frame, spark = frame_and_spark()
    write_delta_batch(spark, frame, "other.bronze.dataset", mode)
    frame.write.option.assert_called_once_with("mergeSchema", "false")
    frame.write.mode.assert_called_once_with("error" if mode == "errorifexists" else mode)
    frame.write.saveAsTable.assert_called_once_with("`other`.`bronze`.`dataset`")


@pytest.mark.parametrize("mode,mismatch", [("errorifexists", False), ("append", True)])
def test_existing_destination_preserved(mode, mismatch):
    frame, spark = frame_and_spark(exists=True, mismatch=mismatch)
    with pytest.raises(ConfigurationError):
        write_delta_batch(spark, frame, "other.bronze.dataset", mode)
    frame.write.saveAsTable.assert_not_called()


@pytest.mark.parametrize("stage", ["inspection", "write"])
def test_external_framework_exception_text_is_not_trusted(stage):
    frame, spark = frame_and_spark()
    if stage == "inspection":
        spark.catalog.tableExists.side_effect = ConfigurationError("SYNTHETIC_CREDENTIAL")
    else:
        frame.write.saveAsTable.side_effect = ConfigurationError("SYNTHETIC_CREDENTIAL")
    with pytest.raises(IngestionError) as error:
        write_delta_batch(spark, frame, "other.bronze.dataset", "append")
    assert "SYNTHETIC" not in str(error.value)


@pytest.fixture
def orchestration(monkeypatch):
    import lakehouse_framework.ingestion.batch as module

    registry = DatasetRegistry()
    registry.register(
        configuration(
            execution={"parameters": {"schema_ddl": "id LONG", "profiling": {"distinct": "exact"}}}
        )
    )
    inventory = FileInventory(
        "/tmp", (DiscoveredFile("/tmp/data.csv", "data.csv", "csv", 12, datetime.now(UTC)),)
    )
    discovery = Mock()
    discovery.discover_dataset.return_value = inventory
    inspection = SchemaInspection("explicit", (), '{"type":"struct","fields":[]}')
    profile = DatasetProfile(4, 0, (), "exact", 1, datetime.now(UTC))
    reader = Mock(return_value=SimpleNamespace(dataframe=Mock(), inspect=lambda: inspection))
    monkeypatch.setattr(module, "read_source", reader)
    monkeypatch.setattr(module, "profile_dataframe", Mock(return_value=profile))
    monkeypatch.setattr(module, "add_ingestion_metadata", Mock(return_value=Mock()))
    writer = Mock()
    monkeypatch.setattr(module, "write_delta_batch", writer)
    sink = InMemoryAuditSink()
    store = Mock()
    engine = BatchFileIngestion(None, discovery=discovery, audit_sink=sink, profile_store=store)
    return SimpleNamespace(
        registry=registry,
        inventory=inventory,
        discovery=discovery,
        reader=reader,
        writer=writer,
        sink=sink,
        store=store,
        engine=engine,
    )


def test_successful_configuration_driven_orchestration(orchestration):
    o = orchestration
    context = ExecutionContext("p", "ingest", environment="test")
    result = o.engine.run(o.registry, "independent_dataset", context, logger=Mock())
    assert [r.status for r in o.sink.records] == ["running", "success"]
    assert result.written_records == 4 and result.to_dict()["profile"]["record_count"] == 4
    assert all(
        r.run_id == context.run_id and r.batch_id == context.batch_id for r in o.sink.records
    )
    assert o.reader.call_args.kwargs["schema"] == "id LONG"
    o.store.save.assert_called_once()
    o.writer.assert_called_once()


def test_changing_source_stops_before_write_and_records_failure(orchestration):
    o = orchestration
    o.discovery.discover_dataset.side_effect = [o.inventory, FileInventory("/tmp", ())]
    with pytest.raises(IngestionError):
        o.engine.run(
            o.registry,
            "independent_dataset",
            ExecutionContext("p", "ingest", environment="test"),
            logger=Mock(),
        )
    o.writer.assert_not_called()
    assert [r.status for r in o.sink.records] == ["running", "failed"]


def test_committed_data_and_failed_control_write_is_explicit(orchestration):
    o = orchestration

    class Sink:
        def write(self, record):
            if record.status == "success":
                raise RuntimeError("SYNTHETIC_CREDENTIAL")

    o.engine.audit_sink = Sink()
    with pytest.raises(IngestionError) as error:
        o.engine.run(
            o.registry,
            "independent_dataset",
            ExecutionContext("p", "ingest", environment="test"),
            logger=Mock(),
        )
    assert error.value.error_code == "DATA_COMMITTED_CONTROL_FAILURE"
    assert "SYNTHETIC" not in str(error.value)
    o.writer.assert_called_once()


def test_profile_store_persists_bounded_structured_snapshot(orchestration, monkeypatch):
    o = orchestration
    store = DeltaProfileStore(None, "other.control.profiles")
    append = Mock()
    monkeypatch.setattr(store, "_append", append)
    result = o.engine.run(
        o.registry,
        "independent_dataset",
        ExecutionContext("p", "ingest", environment="test"),
        logger=Mock(),
    )
    store.save(
        ExecutionContext("p", "profile"), "data", result.inventory, result.schema, result.profile
    )
    row = append.call_args.args[0][0]
    assert row["record_count"] == 4 and '"file_count": 1' in row["inventory_json"]
    assert row["run_id"] and row["batch_id"]
