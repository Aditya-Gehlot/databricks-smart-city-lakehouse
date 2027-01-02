import pytest

pytest.importorskip("pyspark")

from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.modeling.enrichment import EnrichmentConfig, enrich

pytest_plugins = ["test_spark_milestone"]


def test_inventory_reference_counts_null_and_unmatched(spark):
    inventory = spark.sql(
        "SELECT * FROM VALUES (1,10),(2,20),(3,NULL) AS t(sku,category_id)"
    )
    categories = spark.sql(
        "SELECT * FROM VALUES (10,'tools'),(30,'food') AS t(id,name)"
    )
    cfg = EnrichmentConfig({"category_id": "id"}, {"name": "category_name"})
    rows = enrich(inventory, categories, cfg).orderBy("sku").collect()
    assert len(rows) == 3 and rows[0].category_name == "tools"
    assert [r._reference_matched for r in rows] == [True, False, False]
    with pytest.raises(ValidationError, match="Unmatched"):
        enrich(
            inventory,
            categories,
            EnrichmentConfig(cfg.keys, cfg.columns, unmatched="error"),
        )
    with pytest.raises(ValidationError, match="null enrichment"):
        enrich(
            inventory,
            categories,
            EnrichmentConfig(cfg.keys, cfg.columns, null_keys="error"),
        )


def test_duplicate_reference_is_rejected_before_multiplication(spark):
    source = spark.sql("SELECT 1 AS id")
    reference = spark.sql("SELECT * FROM VALUES (1,'a'),(1,'b') AS t(id,name)")
    with pytest.raises(ValidationError, match="unique"):
        enrich(source, reference, EnrichmentConfig({"id": "id"}, {"name": "name"}))
