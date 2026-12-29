"""Real Spark parsing and safe metadata projection; Delta writes run on Databricks."""

import pytest

pytest.importorskip("pyspark")

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.config import ConfigurationManager
from lakehouse_framework.ingestion.discovery import FileDiscovery
from lakehouse_framework.ingestion.incremental import enrich_attempt
from lakehouse_framework.ingestion.quarantine import (
    QUARANTINE_SCHEMA,
    isolate_json_lines,
    quarantine_frame,
)
from lakehouse_framework.ingestion.tracking import FileAttempt, identify_file

pytest_plugins = ["test_spark_milestone"]


def source_for(path, format="json", options=None):
    return (
        ConfigurationManager()
        .load(
            {
                "name": "fixture",
                "source": {
                    "type": "file",
                    "path": str(path),
                    "format": format,
                    "options": options or {},
                },
                "destination": {"table": "test.bronze.fixture"},
            },
            environment="test",
        )
        .source
    )


def test_json_lines_isolates_syntax_type_missing_and_blank_records(spark, tmp_path):
    path = tmp_path / "mixed.json"
    path.write_text(
        '{"id":1,"name":"valid"}\n{broken\n{"id":"bad-type","name":"invalid"}\n{"id":null,"name":"missing"}\n\n{"id":2,"name":"valid"}\n'
    )
    from pyspark.sql import functions as F

    classified = isolate_json_lines(
        spark,
        source_for(path),
        str(path),
        "id BIGINT, name STRING",
        required_fields=["id"],
    )
    assert classified.count() == 6
    assert classified.filter(F.col("_lh_rejection_reason").isNull()).count() == 2
    assert (
        classified.filter(F.col("_lh_rejection_reason") == "MALFORMED_JSON").count()
        == 3
    )
    assert (
        classified.filter(
            F.col("_lh_rejection_reason") == "REQUIRED_FIELD_MISSING"
        ).count()
        == 1
    )
    assert (
        "_corrupt_record" not in classified.columns
        and "value" not in classified.columns
    )


def test_quarantine_projection_contains_only_safe_metadata(spark, tmp_path):
    path = tmp_path / "mixed.json"
    path.write_text('{"id":1}\n{synthetic-private-payload\n')
    from pyspark.sql import functions as F

    classified = isolate_json_lines(spark, source_for(path), str(path), "id BIGINT")
    identity = identify_file(FileDiscovery().discover(path).files[0])
    now = utc_now()
    record = FileAttempt(
        generate_run_id(),
        now,
        generate_run_id(),
        "test",
        "fixture",
        identity,
        "test.bronze.fixture",
        now,
        generate_run_id(),
        generate_run_id(),
    )
    rejected = classified.filter(F.col("_lh_rejection_reason").isNotNull())
    safe = quarantine_frame(rejected, record)
    expected = spark.createDataFrame([], QUARANTINE_SCHEMA).schema
    assert [(f.name, f.dataType) for f in safe.schema] == [
        (f.name, f.dataType) for f in expected
    ]
    assert safe.count() == 1
    assert "payload" not in safe.toJSON().first()
    accepted = classified.filter(F.col("_lh_rejection_reason").isNull()).drop(
        "_lh_rejection_reason"
    )
    bronze = enrich_attempt(accepted, record)
    assert bronze.filter(F.col("_lh_attempt_id") == record.attempt_id).count() == 1
    assert bronze.schema["_lh_source_size"].dataType.simpleString() == "bigint"
    assert len(bronze.columns) == 9


@pytest.mark.parametrize(
    "format,schema,options",
    [
        ("csv", "id INT", {}),
        ("json", None, {}),
        ("json", "id INT", {"multiLine": True}),
        ("json", "id INT", {"ignoreCorruptFiles": True}),
    ],
)
def test_quarantine_rejects_unsupported_file_contract(
    spark, tmp_path, format, schema, options
):
    path = tmp_path / ("input." + format)
    with pytest.raises(ConfigurationError):
        isolate_json_lines(spark, source_for(path, format, options), str(path), schema)


def test_empty_json_lines_has_zero_source_and_rejections(spark, tmp_path):
    path = tmp_path / "empty.json"
    path.write_text("")
    assert (
        isolate_json_lines(spark, source_for(path), str(path), "id BIGINT").count() == 0
    )
