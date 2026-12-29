"""Optional real Spark integration; run with the isolated spark-test extra."""

import io
import json
import os
import sys
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    DataQualityError,
    ValidationError,
)
from lakehouse_framework.config import (
    ConfigurationLoader,
    ConfigurationManager,
    SourceConfig,
    merge_configurations,
)
from lakehouse_framework.ingestion import FileDiscovery
from lakehouse_framework.monitoring import (
    DatasetRegistry,
    InMemoryAuditSink,
    get_structured_logger,
)
from lakehouse_framework.profiling import (
    ProfileOptions,
    inspect_schema,
    profile_dataframe,
    profile_dataset,
    read_source,
)
from pyspark.sql import SparkSession


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    original_directory = Path.cwd()
    os.chdir(tmp_path_factory.mktemp("spark-runtime"))
    session = (
        SparkSession.builder.master("local[2]")
        .appName("lakehouse-milestone-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
    os.chdir(original_directory)


def test_profile_actual_numeric_null_distinct_duplicate_calculations(spark):
    frame = spark.createDataFrame(
        [(1, 2.0), (2, None), (2, None), (None, 6.0)], "id INT, value DOUBLE"
    )
    result = profile_dataframe(
        frame, options=ProfileOptions(distinct="exact", duplicates=True)
    )
    assert (
        result.record_count == 4
        and result.column_count == 2
        and result.duplicate_records == 1
    )
    identifier, value = result.columns
    assert (
        identifier.null_count,
        identifier.null_percentage,
        identifier.distinct_count,
    ) == (1, 25, 2)
    assert (
        value.null_count,
        value.null_percentage,
        value.minimum,
        value.maximum,
        value.mean,
    ) == (2, 50, 2, 6, 4)
    assert value.standard_deviation == pytest.approx(2.8284271247461903)
    assert json.loads(json.dumps(result.to_dict()))["record_count"] == 4


def test_empty_null_only_and_disabled_expensive_metrics(spark):
    empty = spark.createDataFrame([], "id INT, value STRING")
    result = profile_dataframe(empty, options=ProfileOptions(duplicates=True))
    assert result.record_count == result.duplicate_records == 0
    assert all(
        column.null_percentage == 0 and column.distinct_count == 0
        for column in result.columns
    )
    all_null = spark.createDataFrame([(None,), (None,)], "value DOUBLE")
    result = profile_dataframe(
        all_null,
        options=ProfileOptions(distinct="none", min_max=False, numeric_summary=False),
    )
    assert result.columns[0].null_percentage == 100
    assert result.columns[0].distinct_count is result.columns[0].mean is None


def test_non_finite_values_and_escaped_column_names(spark):
    frame = spark.createDataFrame(
        [(1.0,), (float("nan"),), (float("inf"),), (None,)], "`a.b` DOUBLE"
    )
    column = profile_dataframe(frame, options=ProfileOptions(distinct="exact")).columns[
        0
    ]
    assert column.non_finite_count == 2 and column.null_count == 1
    assert column.minimum == column.maximum == column.mean == 1
    frame = spark.createDataFrame([(1,)], "`odd``name` INT")
    assert profile_dataframe(frame).columns[0].name == "odd`name"


def test_selected_complex_columns_and_validation(spark):
    frame = spark.createDataFrame([(1, [1, 2]), (2, None)], "id INT, nested ARRAY<INT>")
    result = profile_dataframe(frame)
    assert (
        result.columns[1].null_count == 1 and result.columns[1].distinct_count is None
    )
    selected = profile_dataframe(
        frame, options=ProfileOptions(columns=("id",), duplicates=True)
    )
    assert selected.column_count == 1 and selected.duplicate_records == 0
    with pytest.raises(ValidationError):
        profile_dataframe(frame, options=ProfileOptions(duplicates=True))
    with pytest.raises(ValidationError):
        profile_dataframe(frame, options=ProfileOptions(max_columns=1))
    with pytest.raises(ValidationError):
        profile_dataframe(frame, options=ProfileOptions(columns=("absent",)))
    with pytest.raises(ValidationError):
        profile_dataframe(frame, options={})
    ambiguous = spark.createDataFrame([(1, 2)], "a INT, A INT")
    with pytest.raises(ValidationError):
        profile_dataframe(ambiguous)
    streaming = spark.readStream.format("rate").load()
    with pytest.raises(ValidationError):
        profile_dataframe(streaming)


def test_csv_inference_explicit_schema_and_schema_metadata(spark, tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("id,value\n1,2.5\n2,3.5\n", encoding="utf-8")
    source = SourceConfig("file", str(path), "csv", options={"header": True})
    strings = read_source(spark, source)
    assert (
        strings.schema_mode == "strings"
        and strings.dataframe.schema["id"].dataType.simpleString() == "string"
    )
    inferred = read_source(
        spark,
        SourceConfig(
            "file", str(path), "csv", options={"HEADER": True, "INFERSCHEMA": True}
        ),
    )
    assert (
        inferred.schema_mode == "inferred"
        and inferred.dataframe.schema["id"].dataType.simpleString() == "int"
    )
    explicit = read_source(spark, source, schema="id LONG, value DOUBLE")
    assert (
        explicit.inspect().mode == "explicit"
        and explicit.inspect().columns[0]["nullable"]
    )
    assert json.loads(explicit.inspect().schema_json)["type"] == "struct"
    assert inspect_schema(explicit.dataframe).mode == "provided"


def test_json_and_parquet_reading(spark, tmp_path):
    path = tmp_path / "data.json"
    path.write_text('{"id":1,"label":"a"}\n{"id":2,"label":null}\n', encoding="utf-8")
    loaded = read_source(spark, SourceConfig("file", str(path), "json"))
    assert (
        loaded.schema_mode == "inferred"
        and profile_dataframe(loaded.dataframe).record_count == 2
    )
    # A genuine four-row Parquet fixture avoids requiring Windows Hadoop write helpers.
    parquet = (
        Path(__file__).resolve().parents[1]
        / "projects/smart_city/fixtures/nyc_taxi_synthetic.parquet"
    )
    inventory = FileDiscovery().discover(parquet, formats=("parquet",))
    result = read_source(
        spark, SourceConfig("file", str(parquet), "parquet"), files=inventory.files
    )
    assert result.dataframe.count() == 4
    assert result.schema_mode == "stored"


def test_integrated_project_configs_registry_discovery_profile_audit(spark):
    root = Path(__file__).resolve().parents[1]
    loader = ConfigurationLoader()
    registry = DatasetRegistry()
    for name, filename in [
        ("nyc_taxi", "nyc_taxi_synthetic.csv"),
        ("nyc_311", "nyc_311_synthetic.json"),
    ]:
        combined = merge_configurations(
            loader.load(root / "projects/smart_city/configs/base.json"),
            loader.load(
                root / f"projects/smart_city/configs/datasets/{name}_synthetic.json"
            ),
        )
        registry.load_and_register(
            combined,
            environment="test",
            runtime_overrides={
                "source": {
                    "path": str(root / "projects/smart_city/fixtures" / filename)
                }
            },
        )
    sink = InMemoryAuditSink()
    for configuration in registry.select(environment="test"):
        context = ExecutionContext(
            "smart_city_synthetic", "profile", environment="test"
        )
        stream = io.StringIO()
        result = profile_dataset(
            spark,
            configuration,
            context,
            audit_sink=sink,
            logger=get_structured_logger("test.integrated", context, stream=stream),
            options=ProfileOptions(distinct="exact", duplicates=True),
        )
        assert (
            result.profile.record_count == 4 and result.profile.duplicate_records == 1
        )
        assert result.audit.processed_records == 4 and result.audit.status == "success"
        assert result.to_dict()["schema"]["mode"] == "inferred"
        assert "profiling_completed" in stream.getvalue()
    assert [record.status for record in sink.records] == [
        "running",
        "success",
        "running",
        "success",
    ]


def test_integrated_failure_records_and_preconditions(spark, tmp_path):
    configuration = ConfigurationManager().load(
        {
            "name": "absent",
            "source": {"type": "file", "path": str(tmp_path), "format": "csv"},
            "destination": {"table": "other.raw.absent"},
        },
        environment="test",
    )
    sink = InMemoryAuditSink()
    context = ExecutionContext("pipeline", "profile", environment="test")
    with pytest.raises(ValidationError, match="non-empty"):
        profile_dataset(spark, configuration, context, audit_sink=sink)
    assert (
        sink.records[-1].status == "failed"
        and sink.records[-1].failure_type == "ValidationError"
    )
    with pytest.raises(ConfigurationError):
        profile_dataset(spark, configuration, ExecutionContext("pipeline", "profile"))


def test_reader_rejects_invalid_contracts_before_spark_access():
    for source in [
        SourceConfig("api", url="https://example.invalid"),
        SourceConfig("file", "/tmp/x.xml", "xml"),
        SourceConfig("file", "/tmp/x.csv", "csv", options={"path": "bad"}),
        SourceConfig(
            "file", "/tmp/x.csv", "csv", options={"header": True, "HEADER": False}
        ),
    ]:
        with pytest.raises(ValidationError):
            read_source(None, source)
    source = SourceConfig("file", "/tmp/x.csv", "csv")
    with pytest.raises(ValidationError):
        read_source(None, source, files=())
    with pytest.raises(ValidationError):
        inspect_schema(None, mode="wrong")


def test_profile_failure_message_does_not_echo_spark_exception(spark, monkeypatch):
    frame = spark.range(1)

    def fail(*args):
        raise RuntimeError("SYNTHETIC_CREDENTIAL")

    monkeypatch.setattr(frame, "agg", fail)
    with pytest.raises(DataQualityError) as error:
        profile_dataframe(frame)
    assert "SYNTHETIC" not in str(error.value)


def test_decimal_date_timestamp_and_zero_column_profiles(spark):
    from datetime import UTC, date, datetime
    from decimal import Decimal

    frame = spark.createDataFrame(
        [
            (Decimal("1.25"), date(2026, 1, 1), datetime(2026, 1, 1, tzinfo=UTC)),
            (Decimal("2.75"), date(2026, 1, 2), datetime(2026, 1, 2, tzinfo=UTC)),
        ],
        "amount DECIMAL(10,2), day DATE, instant TIMESTAMP",
    )
    result = profile_dataframe(frame, options=ProfileOptions(distinct="exact"))
    assert result.columns[0].mean == 2.0
    serialized = result.to_dict()
    assert serialized["columns"][0]["minimum"] == "1.25"
    assert serialized["columns"][1]["minimum"] == "2026-01-01"
    assert serialized["columns"][2]["maximum"].startswith("2026-01-02")
    no_columns = spark.range(3).select()
    result = profile_dataframe(no_columns)
    assert result.record_count == 3 and result.column_count == 0
    with pytest.raises(ValidationError):
        profile_dataframe(no_columns, options=ProfileOptions(duplicates=True))


def test_registry_latest_snapshots_filter_bounds_and_corruption(spark):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace

    from lakehouse_framework.monitoring.delta import REGISTRY_SCHEMA, DeltaRegistryStore

    configuration = ConfigurationManager().load(
        {
            "name": "inventory",
            "source": {"type": "file", "path": "/tmp/data.csv", "format": "csv"},
            "destination": {"table": "other.raw.inventory"},
        },
        environment="test",
    )
    original = configuration.to_dict()
    disabled = configuration.to_dict()
    disabled["execution"]["enabled"] = False
    now = datetime.now(UTC)
    rows = [
        {
            "registration_id": "old",
            "registered_at": now,
            "environment": "test",
            "dataset_name": "inventory",
            "enabled": True,
            "configuration_json": json.dumps(original),
        },
        {
            "registration_id": "new",
            "registered_at": now + timedelta(seconds=1),
            "environment": "test",
            "dataset_name": "inventory",
            "enabled": False,
            "configuration_json": json.dumps(disabled),
        },
        {
            "registration_id": "dev",
            "registered_at": now,
            "environment": "dev",
            "dataset_name": "inventory",
            "enabled": True,
            "configuration_json": json.dumps(original),
        },
    ]
    frame = spark.createDataFrame(rows, REGISTRY_SCHEMA)
    store = DeltaRegistryStore(
        SimpleNamespace(table=lambda name: frame), "catalog.control.registry"
    )
    registry = store.load(environment="test", max_datasets=1)
    assert registry.select(environment="test") == ()
    assert registry.get("inventory", environment="test").execution.enabled is False
    corrupt = dict(rows[1], enabled=True)
    frame = spark.createDataFrame([corrupt], REGISTRY_SCHEMA)
    with pytest.raises(ValidationError, match="disagree"):
        store.load(environment="test")
    another = dict(rows[0], dataset_name="another")
    frame = spark.createDataFrame([rows[0], another], REGISTRY_SCHEMA)
    with pytest.raises(ValidationError, match="limit"):
        store.load(environment="test", max_datasets=1)


def test_ingestion_metadata_uses_native_file_fields(spark, tmp_path):
    from lakehouse_framework.ingestion.batch import (
        METADATA_COLUMNS,
        add_ingestion_metadata,
    )

    path = tmp_path / "metadata.csv"
    path.write_text("id,value\n1,2.5\n2,3.5\n", encoding="utf-8")
    source = SourceConfig("file", str(path), "csv", options={"header": True})
    context = ExecutionContext("independent", "ingestion")
    frame = add_ingestion_metadata(
        read_source(spark, source).dataframe, context, "independent"
    )
    assert set(METADATA_COLUMNS).issubset(frame.columns)
    assert (
        frame.filter(
            "_lh_source_file IS NULL OR _lh_source_modified_at IS NULL OR _lh_source_size <= 0"
        ).count()
        == 0
    )
    assert frame.filter(frame._lh_run_id == context.run_id).count() == 2
