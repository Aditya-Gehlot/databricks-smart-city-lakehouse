"""Native Spark quality rules and action semantics on a non-Smart-City dataset."""

import pytest

pytest.importorskip("pyspark")
pytest_plugins = ["test_spark_milestone"]


def test_operation_blocking_cannot_be_bypassed_by_dataset_rename(spark):
    from types import SimpleNamespace

    from lakehouse_framework.common.exceptions import StorageError
    from lakehouse_framework.monitoring.operations import DeltaOperationStore

    events = spark.sql("""SELECT * FROM VALUES
        ('old_dataset', 'dev.silver.inventory', 'operation', 0, 'INTENT'),
        ('old_dataset', 'dev.silver.inventory', 'operation', 1, 'RECONCILIATION_REQUIRED'),
        ('closed_dataset', 'dev.silver.other', 'closed', 0, 'INTENT'),
        ('closed_dataset', 'dev.silver.other', 'closed', 1, 'COMPLETE')
        AS t(dataset_name,destination,operation_id,sequence,phase)""")
    store = DeltaOperationStore(
        SimpleNamespace(table=lambda _: events), "dev.audit.operations"
    )
    with pytest.raises(StorageError, match="Unresolved"):
        store.assert_available("renamed_dataset", "dev.silver.inventory")
    store.assert_available("any_dataset", "dev.silver.other")
    from lakehouse_framework.common.exceptions import ValidationError

    with pytest.raises(ValidationError, match="already exists"):
        store.assert_new("closed")
    store.assert_new("new_operation")


from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ConfigurationError, DataQualityError
from lakehouse_framework.quality import (
    QualityConfig,
    QualityEngine,
    QualityRule,
    RuleRegistry,
)


@pytest.fixture
def inventory(spark):
    return spark.sql("""SELECT * FROM VALUES
       (1, 'G', 10.0D, 'abc', 'AB', 'A', '1', '2026-01-02', '2026-01-02 12:00:00', 1, 2),
       (2, 'G', -1.0D, 'toolong', 'bad', 'Z', 'bad', 'invalid', 'invalid', 3, 2),
       (2, 'G', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2)
       AS t(id, grp, score, label, code, category, numeric_text, day, event_time, low, high)""")


def evaluate(frame, rule, **kwargs):
    return QualityEngine().evaluate(
        frame,
        QualityConfig((QualityRule.from_dict({"name": "rule", **rule}),)),
        ExecutionContext("inventory", "quality", environment="test"),
        "independent_inventory",
        **kwargs,
    )


@pytest.mark.parametrize(
    "rule,failures",
    [
        ({"type": "not_null", "column": "label"}, 1),
        ({"type": "type", "column": "numeric_text", "data_type": "int"}, 1),
        ({"type": "range", "column": "score", "minimum": 0, "maximum": 100}, 1),
        ({"type": "length", "column": "label", "maximum": 3}, 1),
        ({"type": "regex", "column": "code", "pattern": "^[A-Z]{2}$"}, 1),
        ({"type": "allowed_values", "column": "category", "values": ["A", "B"]}, 1),
        ({"type": "date", "column": "day"}, 1),
        ({"type": "timestamp", "column": "event_time"}, 1),
        ({"type": "unique", "column": "id"}, 2),
        ({"type": "composite_unique", "columns": ["id", "grp"]}, 2),
        (
            {
                "type": "compare",
                "column": "low",
                "other_column": "high",
                "operator": "le",
            },
            1,
        ),
    ],
)
def test_native_rule_metrics(inventory, rule, failures):
    result = evaluate(inventory, rule)
    assert (
        result.metrics.total_records == 3 and result.metrics.failed_records == failures
    )
    assert result.rejected_records.count() == failures
    assert result.valid_records.count() == 3 - failures


def test_reference_join_does_not_multiply_records(spark, inventory):
    reference = spark.sql("SELECT 'A' AS category UNION ALL SELECT 'A' AS category")
    result = evaluate(
        inventory,
        {
            "type": "reference",
            "column": "category",
            "reference_dataset": "categories",
            "reference_column": "category",
        },
        references={"categories": reference},
    )
    assert result.metrics.total_records == 3 and result.metrics.failed_records == 1
    with pytest.raises(ConfigurationError):
        evaluate(
            inventory,
            {
                "type": "reference",
                "column": "category",
                "reference_dataset": "missing",
                "reference_column": "category",
            },
        )


@pytest.mark.parametrize(
    "action,accepted,rejected,status",
    [
        ("WARN", 3, 0, "success"),
        ("QUARANTINE", 2, 1, "partial_success"),
        ("FAIL", 0, 0, "failed"),
    ],
)
def test_actions_and_empty_input(inventory, action, accepted, rejected, status):
    rule = {"type": "not_null", "column": "label", "action": action}
    result = evaluate(inventory, rule)
    assert result.metrics.status == status and result.valid_records.count() == accepted
    assert result.rejected_records.count() == rejected
    if action == "FAIL":
        with pytest.raises(DataQualityError):
            result.require_success()
    else:
        result.require_success()
    empty = evaluate(inventory.limit(0), rule)
    assert empty.metrics.total_records == 0 and empty.metrics.pass_percentage == 100
    assert empty.metrics.status == "success"


def test_multi_failure_reasons_and_threshold_tolerance(inventory):
    config = QualityConfig.from_dict(
        {
            "rules": [
                {"name": "required", "type": "not_null", "column": "code"},
                {
                    "name": "syntax",
                    "type": "regex",
                    "column": "code",
                    "pattern": "^[A-Z]{2}$",
                    "ignore_nulls": False,
                },
            ]
        }
    )
    result = QualityEngine().evaluate(
        inventory, config, ExecutionContext("p", "q"), "inventory"
    )
    assert (
        result.metrics.quarantined_records == 2 and result.rejected_records.count() == 2
    )
    from pyspark.sql import functions as F

    assert (
        result.rejected_records.filter(F.size("_dq_rejection_rules") == 2).count() == 1
    )
    tolerated = evaluate(
        inventory,
        {"type": "not_null", "column": "label", "action": "FAIL", "max_failures": 1},
    )
    assert (
        tolerated.metrics.status == "success"
        and tolerated.metrics.accepted_records == 3
    )


def test_schema_validation_safe_evaluation_error_and_custom_reuse(
    inventory, monkeypatch
):
    for rule in [
        {"type": "range", "column": "label", "minimum": 0},
        {"type": "not_null", "column": "missing"},
    ]:
        with pytest.raises(ConfigurationError):
            evaluate(inventory, rule)
    strict = evaluate(
        inventory,
        {
            "type": "type",
            "column": "numeric_text",
            "data_type": "int",
            "strict_schema": True,
        },
    )
    assert strict.metrics.failed_records == 2
    registry = RuleRegistry()
    registry.register(
        "independent_inventory_positive", lambda df, r, refs: (df, df.score >= 0)
    )
    config = QualityConfig(
        (QualityRule("score_check", "independent_inventory_positive", column="score"),)
    )
    result = QualityEngine(registry).evaluate(
        inventory, config, ExecutionContext("inventory", "custom"), "unrelated_project"
    )
    assert result.metrics.failed_records == 1

    def broken(*_):
        raise RuntimeError("SYNTHETIC_PRIVATE_VALUE")

    monkeypatch.setattr(registry, "build", broken)
    with pytest.raises(DataQualityError) as error:
        QualityEngine(registry).evaluate(
            inventory, config, ExecutionContext("p", "q"), "inventory"
        )
    assert "SYNTHETIC_PRIVATE" not in str(error.value)
