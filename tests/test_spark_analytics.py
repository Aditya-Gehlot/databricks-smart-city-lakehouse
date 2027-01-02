import pytest

pytest.importorskip("pyspark")

from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.modeling.aggregation import Aggregate, aggregate
from lakehouse_framework.modeling.dimensions import dimension
from lakehouse_framework.modeling.facts import fact
from lakehouse_framework.modeling.metrics import Ratio, derive_ratios

pytest_plugins = ["test_spark_milestone"]


def test_customer_dimension_fact_grain_aggregates_and_ratio(spark):
    frame = spark.sql(
        "SELECT * FROM VALUES (1,'a',10D),(2,'a',NULL),(3,'b',30D) AS t(id,category,amount)"
    )
    dim = dimension(frame, ["category"], surrogate_key="category_key")
    assert dim.count() == 2 and dim.select("category_key").distinct().count() == 2
    assert fact(frame, ["id"]).count() == 3
    metrics = aggregate(
        frame,
        ["category"],
        [
            Aggregate("rows", "count_rows"),
            Aggregate("total", "sum", "amount"),
            Aggregate("known", "count", "amount"),
            Aggregate("average", "avg", "amount"),
        ],
    )
    result = (
        derive_ratios(metrics, [Ratio("known_rate", "known", "rows", 100)])
        .orderBy("category")
        .collect()
    )
    assert result[0].rows == 2 and result[0].total == 10 and result[0].average == 10
    assert result[0].known_rate == 50 and result[1].known_rate == 100
    with pytest.raises(ValidationError, match="duplicate"):
        fact(frame.unionByName(frame), ["id"])


def test_zero_denominator_and_null_metric_semantics(spark):
    frame = spark.sql("SELECT * FROM VALUES (1D,0D),(NULL,2D),(2D,NULL) AS t(n,d)")
    assert all(
        r.ratio is None
        for r in derive_ratios(frame, [Ratio("ratio", "n", "d")]).collect()
    )
    empty = spark.sql("SELECT CAST(NULL AS DOUBLE) AS amount WHERE false")
    row = aggregate(
        empty,
        [],
        [Aggregate("rows", "count_rows"), Aggregate("total", "sum", "amount")],
    ).first()
    assert row.rows == 0 and row.total is None
