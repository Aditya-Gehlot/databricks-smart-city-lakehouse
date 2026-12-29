"""Real Spark conversion, routing and stable winner selection."""

import pytest

pytest.importorskip("pyspark")
from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.quality import QualityConfig, QualityEngine
from lakehouse_framework.transformations import (
    TransformationConfig,
    TransformationEngine,
)

pytest_plugins = ["test_spark_milestone"]


def config(*operations, **kwargs):
    return TransformationConfig.from_dict({"operations": list(operations), **kwargs})


def test_standardization_conversion_failure_routing_and_metadata(spark):
    source = spark.sql("""SELECT * FROM VALUES
        ('1', ' A ', '2026-01-02', 'NA', 'original'),
        ('bad', ' b ', 'invalid', 'x', 'original')
        AS t(`Record ID`, label, day, token, _lh_run_id)""")
    engine = TransformationEngine()
    cfg = config(
        {"name": "normalize", "type": "normalize_columns"},
        {"name": "rename", "type": "rename", "mapping": {"label": "category"}},
        {"name": "trim", "type": "trim", "column": "category"},
        {"name": "upper", "type": "case", "column": "category", "case": "upper"},
        {"name": "null", "type": "null_values", "column": "token", "values": ["NA"]},
        {"name": "cast", "type": "cast", "column": "record_id", "data_type": "bigint"},
        {"name": "date", "type": "date", "column": "day", "format": "yyyy-MM-dd"},
        {
            "name": "derived",
            "type": "derive",
            "column": "text",
            "operation": "concat",
            "columns": ["category", "token"],
        },
        {
            "name": "select",
            "type": "select",
            "columns": ["record_id", "category", "day", "token", "text"],
        },
        {"name": "exclude", "type": "exclude", "columns": ["text"]},
    )
    actual = engine.standardize(source, cfg)
    result = QualityEngine().evaluate(
        actual, QualityConfig(), ExecutionContext("p", "c"), "inventory"
    )
    assert (result.metrics.total_records, result.metrics.quarantined_records) == (2, 1)
    row = result.valid_records.first()
    assert row.record_id == 1 and row.category == "A" and row.token is None
    assert row._lh_run_id == "original" and str(row.day) == "2026-01-02"
    assert set(result.rejected_records.first()._dq_failures) == {"cast", "date"}


@pytest.mark.parametrize(
    "action,status,rejected",
    [
        ("fail", "failed", 1),
        ("null_warn", "success", 0),
        ("quarantine", "partial_success", 1),
    ],
)
def test_conversion_actions(spark, action, status, rejected):
    frame = spark.sql("SELECT 'invalid' AS time")
    converted = TransformationEngine().standardize(
        frame,
        config(
            {
                "name": "ts",
                "type": "timestamp",
                "column": "time",
                "format": "yyyy-MM-dd HH:mm:ss",
                "invalid_action": action,
            }
        ),
    )
    result = QualityEngine().evaluate(
        converted, QualityConfig(), ExecutionContext("p", "c"), "inventory"
    )
    assert (
        result.metrics.status == status
        and result.metrics.quarantined_records == rejected
    )


def test_deduplication_stable_and_explicit_duplicate_output(spark):
    source = spark.sql(
        "SELECT * FROM VALUES (1,10,'a'), (1,20,'b'), (2,5,'c') AS t(id,revision,label)"
    )
    cfg = config(keys=["id"], order_by=["revision"])
    engine = TransformationEngine()
    result = engine.deduplicate(source, cfg)
    assert result.records.count() == 2 and result.duplicates.count() == 1
    assert result.records.filter("id=1").first().label == "b"
    assert (
        engine.deduplicate(source.repartition(2), cfg)
        .records.exceptAll(result.records)
        .count()
        == 0
    )
    assert engine.deduplicate(source, config()).duplicates.count() == 0


@pytest.mark.parametrize(
    "operation",
    [
        {"name": "missing", "type": "trim", "column": "missing"},
        {"name": "collision", "type": "rename", "mapping": {"a": "b"}},
        {"name": "wrong_type", "type": "trim", "column": "a"},
        {
            "name": "overwrite",
            "type": "derive",
            "column": "a",
            "columns": ["a", "b"],
            "operation": "add",
        },
    ],
)
def test_schema_errors_are_controlled(spark, operation):
    with pytest.raises(ConfigurationError):
        TransformationEngine().standardize(
            spark.sql("SELECT 1 AS a, 2 AS b"), config(operation)
        )
