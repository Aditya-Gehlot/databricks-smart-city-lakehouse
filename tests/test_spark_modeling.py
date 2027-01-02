"""Unrelated inventory examples verify generic modeling plans with real Spark."""

import pytest

pytest.importorskip("pyspark")

from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.modeling.scd import (
    SCDConfig,
    scd1_plan,
    scd2_plan,
    validate_history,
)

pytest_plugins = ["test_spark_milestone"]


def inventory(spark, values):
    return spark.sql(
        f"SELECT sku, label, CAST(day AS TIMESTAMP) AS event_time FROM VALUES {values} AS t(sku,label,day)"
    )


def test_type1_inventory_latest_duplicate_and_null_attribute(spark):
    frame = inventory(
        spark,
        "(1,'old','2025-01-01'),(1,'new','2025-02-01'),(1,'new','2025-02-01'),(2,NULL,'2025-01-01')",
    )
    result = scd1_plan(frame, SCDConfig(["sku"], ["label"], "event_time"))
    rows = {r.sku: r for r in result.collect()}
    assert len(rows) == 2 and rows[1].label == "new" and rows[2].label is None


def test_type2_inventory_history_replay_multiple_changes_and_late_rejection(spark):
    cfg = SCDConfig(["sku"], ["label"], "event_time")
    initial = inventory(spark, "(1,'a','2025-01-01'),(2,NULL,'2025-01-01')")
    history = scd2_plan(initial, cfg)
    validate_history(history, cfg.keys)
    changed = inventory(
        spark,
        "(1,'a','2025-02-01'),(1,'b','2025-03-01'),(1,'c','2025-04-01'),(2,NULL,'2025-02-01')",
    )
    plan = scd2_plan(changed, cfg, history)
    actual = history.filter("NOT is_current").unionByName(plan)
    rows = actual.filter("sku = 1").orderBy("effective_start").collect()
    assert [r.label for r in rows] == ["a", "b", "c"]
    assert rows[0].effective_end == rows[1].effective_start
    assert rows[1].effective_end == rows[2].effective_start and rows[2].is_current
    assert (
        rows[0]._scd_surrogate_id == history.filter("sku = 1").first()._scd_surrogate_id
    )
    validate_history(actual, cfg.keys)
    assert set(map(tuple, scd2_plan(changed, cfg, actual).collect())) <= set(
        map(tuple, actual.collect())
    )
    with pytest.raises(ValidationError, match="Retroactive"):
        scd2_plan(inventory(spark, "(1,'wrong','2025-02-01')"), cfg, actual)


def test_scd_conflicting_order_and_null_key_are_rejected(spark):
    cfg = SCDConfig(["sku"], ["label"], "event_time")
    for values in [
        "(1,'a','2025-01-01'),(1,'b','2025-01-01')",
        "(NULL,'a','2025-01-01')",
    ]:
        with pytest.raises(ValidationError):
            scd1_plan(inventory(spark, values), cfg)


def test_unchanged_later_observation_blocks_retroactive_scd2_change(spark):
    cfg = SCDConfig(["sku"], ["label"], "event_time")
    initial = scd2_plan(inventory(spark, "(1,'a','2025-01-01')"), cfg)
    observed = scd2_plan(inventory(spark, "(1,'a','2025-03-01')"), cfg, initial)
    row = observed.first()
    assert observed.count() == 1 and row.effective_start.month == 1
    assert row._scd_observed_through.month == 3
    with pytest.raises(ValidationError, match="Retroactive"):
        scd2_plan(inventory(spark, "(1,'b','2025-02-01')"), cfg, observed)
