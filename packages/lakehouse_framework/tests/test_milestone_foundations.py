"""Behavior-focused tests for logging, audit, registry and native file discovery."""

import io
import json
import logging
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ConfigurationError, StorageError, ValidationError
from lakehouse_framework.config import ConfigurationManager
from lakehouse_framework.ingestion import FileDiscovery, identify_format
from lakehouse_framework.monitoring import (
    AuditExecution,
    DatasetRegistry,
    InMemoryAuditSink,
    JsonFormatter,
    get_structured_logger,
)
from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore
from lakehouse_framework.profiling import ProfileOptions


def config(name="inventory", environment="test", enabled=True):
    return ConfigurationManager().load(
        {
            "name": name,
            "source": {"type": "file", "path": "/tmp/input.csv", "format": "csv"},
            "destination": {"table": "other.raw.inventory"},
            "execution": {"enabled": enabled},
            "metadata": {"owner": "data-team", "ingestion_policy": {"mode": "batch"}},
        },
        environment=environment,
    )


def test_logging_correlation_masking_filtering_and_no_duplicate_handlers():
    stream = io.StringIO()
    context = ExecutionContext("pipeline", "discovery", metadata={"api_token": "SYNTHETIC"})
    logger = get_structured_logger("test.milestone", context, stream=stream)
    logger.log("DEBUG", "hidden")
    logger.log("INFO", "started", details={"nested": {"password": "SYNTHETIC"}, "files": 2})
    result = json.loads(stream.getvalue())
    assert result["event"] == "started" and result["details"]["files"] == 2
    assert result["context"]["run_id"] == context.run_id
    assert result["context"]["batch_id"] == context.batch_id
    assert result["context"]["metadata"]["api_token"] == "[REDACTED]"
    assert result["details"]["nested"]["password"] == "[REDACTED]"
    logger = get_structured_logger("test.milestone", context, level="ERROR", stream=stream)
    logger.log("ERROR", "failed", error=RuntimeError("SYNTHETIC"))
    assert len(stream.getvalue().splitlines()) == 2
    assert "SYNTHETIC" not in stream.getvalue()
    assert json.loads(stream.getvalue().splitlines()[1])["failure"] == {
        "exception_type": "RuntimeError"
    }
    with pytest.raises(ValueError, match="Log level"):
        logger.log("invalid", "bad")


def test_formatter_works_with_standard_logging_without_exception_text():
    record = logging.LogRecord("normal", logging.ERROR, __file__, 1, "safe event", (), None)
    try:
        raise ValueError("SYNTHETIC_CREDENTIAL")
    except ValueError:
        import sys

        record.exc_info = sys.exc_info()
    result = JsonFormatter().format(record)
    assert "SYNTHETIC" not in result and json.loads(result)["exception_type"] == "ValueError"


def test_audit_lifecycle_counts_and_correlated_safe_metadata():
    sink = InMemoryAuditSink()
    context = ExecutionContext("pipeline", "profile", metadata={"token": "SYNTHETIC"})
    execution = AuditExecution(context, "inventory", sink)
    started = execution.start()
    completed = execution.complete(10, rejected_records=2)
    assert [record.status for record in sink.records] == ["running", "partial_success"]
    assert started.run_id == completed.run_id == context.run_id
    assert completed.batch_id == context.batch_id
    assert completed.event_id != started.event_id
    assert completed.successful_records == 8 and completed.rejected_records == 2
    assert completed.completed_at >= completed.started_at
    assert completed.duration_seconds >= 0
    assert json.loads(completed.metadata_json) == {"token": "[REDACTED]"}
    assert "SYNTHETIC" not in json.dumps(completed.to_dict())
    with pytest.raises(ValidationError):
        execution.complete(10)
    with pytest.raises(ValidationError):
        execution.start()


def test_audit_zero_count_failure_and_invalid_transitions():
    context = ExecutionContext("pipeline", "profile")
    execution = AuditExecution(context, "inventory")
    with pytest.raises(ValidationError):
        execution.complete(0)
    execution.start()
    with pytest.raises(ValidationError):
        execution.complete(1, rejected_records=2)
    completed = execution.complete(0)
    assert completed.status == "success" and completed.processed_records == 0
    failed = AuditExecution(context, "inventory")
    failed.start()
    result = failed.fail(RuntimeError("SYNTHETIC_CREDENTIAL"))
    assert result.status == "failed" and result.processed_records is None
    assert result.failure_type == "RuntimeError"
    assert "SYNTHETIC" not in json.dumps(result.to_dict())
    with pytest.raises(ValidationError):
        failed.fail("not an exception")
    with pytest.raises(ValidationError):
        InMemoryAuditSink().write({})


@pytest.mark.parametrize(
    "updates",
    [
        {"status": "unknown"},
        {"started_at": datetime(2020, 1, 1)},
        {"duration_seconds": -1},
        {"duration_seconds": float("nan")},
        {"processed_records": 3},
        {"status": "failed"},
        {"completed_at": None},
        {"metadata_json": "[]"},
        {"status": "partial_success"},
    ],
)
def test_audit_record_rejects_inconsistent_contracts(updates):
    execution = AuditExecution(ExecutionContext("pipeline", "component"), "dataset")
    execution.start()
    record = execution.complete(2)
    with pytest.raises(ValidationError):
        replace(record, **updates)


def test_registry_owns_inputs_outputs_and_filters_environments_and_enabled():
    registry = DatasetRegistry()
    original = config()
    registry.register(original)
    original.metadata["owner"] = "changed"
    result = registry.get("inventory", environment="test")
    assert result.metadata["owner"] == "data-team"
    result.metadata["owner"] = "also changed"
    assert registry.get("inventory", environment="test").metadata["owner"] == "data-team"
    registry.register(config("disabled", enabled=False))
    registry.register(config(environment="dev"))
    assert [c.name for c in registry.select(environment="test")] == ["inventory"]
    assert len(registry.select(environment="test", enabled_only=False)) == 2
    with pytest.raises(ConfigurationError, match="already registered"):
        registry.register(config())
    registry.register(config(enabled=False), replace=True)
    assert registry.select(environment="test") == ()
    with pytest.raises(ConfigurationError, match="not registered"):
        registry.get("absent", environment="test")
    with pytest.raises(ConfigurationError):
        registry.register({})
    with pytest.raises(ConfigurationError):
        registry.select(environment="test", enabled_only=1)
    with pytest.raises(ConfigurationError):
        registry.register(config(), replace=1)


def test_registry_loading_reuses_configuration_precedence():
    registry = DatasetRegistry()
    result = registry.load_and_register(
        config().to_dict(),
        environment="test",
        environment_overrides={"test": {"execution": {"parameters": {"batch": 20}}}},
        runtime_overrides={"execution": {"parameters": {"batch": 2}}},
    )
    assert result.execution.parameters["batch"] == 2


def test_discovery_metadata_selection_hidden_files_and_recursive_directories(tmp_path):
    (tmp_path / "b.CSV").write_text("id\n1\n", encoding="utf-8")
    (tmp_path / "a.jsonl").write_text('{"id":1}\n', encoding="utf-8")
    (tmp_path / "_SUCCESS").write_text("")
    (tmp_path / ".hidden.csv").write_text("id\n2")
    (tmp_path / "notes.txt").write_text("unsupported")
    nested = tmp_path / "nested"
    nested.mkdir()
    (nested / "part.parquet").write_bytes(b"synthetic inventory only, not real parquet")
    discovery = FileDiscovery()
    flat = discovery.discover(tmp_path)
    assert [file.relative_path for file in flat.files] == ["a.jsonl", "b.CSV"]
    assert flat.total_size_bytes == sum(file.size_bytes for file in flat.files)
    assert flat.files[0].modified_at.utcoffset().total_seconds() == 0
    assert flat.to_dict()["file_count"] == 2
    assert len(discovery.discover(tmp_path, recursive=True).files) == 3
    assert len(discovery.discover(tmp_path, include_hidden=True).files) == 3
    selected = discovery.discover(tmp_path, recursive=True, pattern="nested/*.parquet")
    assert selected.files[0].format == "parquet"
    direct = discovery.discover(tmp_path / "b.CSV")
    assert direct.files[0].relative_path == "b.CSV"
    assert identify_format("x.JSONL") == "json"
    with pytest.raises(ValidationError):
        identify_format("x.zip")
    with pytest.raises(StorageError):
        discovery.discover(tmp_path / "missing")


@pytest.mark.parametrize(
    "options",
    [
        {"max_files": 1},
        {"max_entries": 1},
        {"max_depth": 1, "recursive": True},
        {"formats": ("xml",)},
        {"recursive": 1},
        {"pattern": ""},
        {"max_files": 0},
    ],
)
def test_discovery_limits_and_invalid_options(tmp_path, options):
    (tmp_path / "one.csv").write_text("a")
    (tmp_path / "two.csv").write_text("b")
    (tmp_path / "a" / "b").mkdir(parents=True)
    with pytest.raises(ValidationError):
        FileDiscovery().discover(tmp_path, **options)


def test_dataset_discovery_and_empty_inventory(tmp_path):
    assert FileDiscovery().discover(tmp_path).files == ()
    (tmp_path / "one.csv").write_text("id\n1")
    configuration = ConfigurationManager().load(
        config().to_dict(),
        environment="test",
        runtime_overrides={"source": {"path": str(tmp_path)}},
    )
    assert len(FileDiscovery().discover_dataset(configuration).files) == 1
    with pytest.raises(ValidationError, match="native filesystem"):
        FileDiscovery().discover("s3://bucket/data")
    with pytest.raises(ValidationError):
        FileDiscovery().discover(123)


def test_spark_adapters_import_without_platform_and_validate_identifiers():
    class Spark:
        def __init__(self):
            self.statements = []

        def sql(self, statement):
            self.statements.append(statement)

    spark = Spark()
    audit = DeltaAuditSink(spark, "catalog.control.audit")
    registry = DeltaRegistryStore(spark, "catalog.control.registry")
    audit.setup()
    audit.setup()
    registry.setup()
    assert spark.statements[0] == spark.statements[1]
    assert all(
        "CREATE TABLE IF NOT EXISTS" in sql and "USING DELTA" in sql for sql in spark.statements
    )
    assert "`catalog`.`control`.`audit`" in spark.statements[0]
    with pytest.raises(ValidationError):
        DeltaAuditSink(spark, "catalog.control.audit;DROP")
    with pytest.raises(ValidationError):
        audit.write({})
    empty = DatasetRegistry()
    registry.save(empty, environment="test")


@pytest.mark.parametrize(
    "options",
    [
        {"distinct": "bad"},
        {"duplicates": 1},
        {"max_columns": 0},
        {"approximate_rsd": 0.001},
        {"columns": ("a", "a")},
        {"columns": ()},
    ],
)
def test_profile_option_contract(options):
    with pytest.raises(ValidationError):
        ProfileOptions(**options)


def test_delta_adapters_append_validated_contracts_without_overwrite():
    class Writer:
        def __init__(self, capture):
            self.capture = capture

        def format(self, value):
            self.capture["format"] = value
            return self

        def mode(self, value):
            self.capture["mode"] = value
            return self

        def saveAsTable(self, table):
            self.capture["table"] = table

    class Spark:
        def __init__(self):
            self.capture = {}
            self.schema = [SimpleNamespace(name="field", dataType="string")]

        def createDataFrame(self, rows, schema):
            if rows:
                self.capture["rows"] = rows
                self.capture["schema"] = schema
            return SimpleNamespace(schema=self.schema, write=Writer(self.capture))

        def table(self, table):
            return SimpleNamespace(schema=self.schema)

    spark = Spark()
    execution = AuditExecution(ExecutionContext("pipeline", "component"), "dataset")
    record = execution.start()
    DeltaAuditSink(spark, "catalog.control.audit").write(record)
    assert spark.capture["format"] == "delta" and spark.capture["mode"] == "append"
    assert spark.capture["rows"][0]["run_id"] == record.run_id
    assert isinstance(spark.capture["rows"][0]["started_at"], datetime)
    registry = DatasetRegistry()
    registry.register(config(enabled=False))
    DeltaRegistryStore(spark, "catalog.control.registry").save(registry, environment="test")
    row = spark.capture["rows"][0]
    assert row["enabled"] is False
    assert json.loads(row["configuration_json"])["metadata"]["owner"] == "data-team"


def test_delta_external_errors_are_safe_even_framework_errors():
    class FailingSpark:
        def sql(self, *args):
            raise ValidationError("SYNTHETIC_CREDENTIAL")

        def createDataFrame(self, *args, **kwargs):
            raise ValidationError("SYNTHETIC_CREDENTIAL")

    sink = DeltaAuditSink(FailingSpark(), "catalog.control.audit")
    execution = AuditExecution(ExecutionContext("pipeline", "component"), "dataset")
    record = execution.start()
    for operation in (sink.setup, lambda: sink.write(record)):
        with pytest.raises(StorageError) as error:
            operation()
        assert "SYNTHETIC" not in str(error.value)


def test_discovery_io_errors_are_safe_and_api_sources_are_rejected(tmp_path, monkeypatch):
    api = ConfigurationManager().load(
        {
            "name": "api",
            "source": {"type": "api", "url": "https://example.invalid"},
            "destination": {"table": "other.raw.api"},
        },
        environment="test",
    )
    with pytest.raises(ValidationError, match="file source"):
        FileDiscovery().discover_dataset(api)

    def fail(*args, **kwargs):
        raise PermissionError("SYNTHETIC_CREDENTIAL")

    monkeypatch.setattr("lakehouse_framework.ingestion.discovery.os.walk", fail)
    with pytest.raises(StorageError) as error:
        FileDiscovery().discover(tmp_path)
    assert "SYNTHETIC" not in str(error.value)
