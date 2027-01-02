# Reusable SCD and analytical modeling

The `lakehouse_framework.modeling` package is independent of NYC field names.
All operations use native Spark plans; persistence uses Delta. Spark imports are
lazy. Writers must be externally serialized. Use Spark timestamps representing
instants for SCD ordering; convert source wall times deliberately before calling.

## SCD Type 1 and Type 2

```python
from pyspark.sql import functions as F
from lakehouse_framework.modeling.scd import SCDConfig, SCDEngine

events = inventory_changes.withColumn("observed_at", F.to_timestamp("event_time"))
cfg = SCDConfig(keys=["sku"], attributes=["description", "category"],
                event_time="observed_at")
engine = SCDEngine(spark)
current = engine.type1(events, "demo.silver.inventory_current", cfg)
history = engine.type2(events, "demo.silver.inventory_history", cfg)
```

Keys, attributes and event-time fields have separate roles. Null keys/time and
conflicting attributes at the same key/time are rejected before writing. Exact
duplicates collapse. Null attributes participate in stable attribute hashes.
Unsupported case-insensitive field collisions are rejected. Configuration does
not accept executable expressions.

Type 1 selects the latest source event per key, inserts new keys and updates only
changed attributes at an equal/newer persisted observation time. Conflicting
persisted equal-time events are rejected. Older observations do not replace newer
changes. Newer unchanged observations advance only the ordering metadata; repeated
identical observations remain no-ops. Its
surrogate SHA-256 is derived from business keys, independent of mutable attributes.

Type 2 retains change history and uses `[effective_start, effective_end)` intervals,
with null end and `is_current=true` for the current version. Surrogate identity is
SHA-256 of business keys plus effective-start UTC microseconds. Multiple ordered
changes in one batch create consecutive intervals; repeated unchanged attributes
do not create new versions. `_scd_observed_through` retains the latest observation
time even when attributes do not change, so a later-arriving conflicting older
event cannot evade the temporal rejection boundary. This can update control
metadata without creating another history row. A replay within an existing historical interval is
accepted only when its attributes match that interval. A conflicting retroactive
event is rejected; historical correction/re-segmentation and entity deletion are
not implemented.

Existing history must have valid nonnull keys/start, positive closed intervals,
non-overlap and exactly one current row per key. The engine closes current rows
and inserts new versions in one table-level Delta MERGE by surrogate identity.
There is no cross-table transaction. Repeated batches retain stable keys and
history. The isolated inventory acceptance fixtures demonstrate history changes;
the static official taxi-zone lookup is not represented as historical evidence.

## Reference enrichment

```python
from lakehouse_framework.modeling.enrichment import EnrichmentConfig, enrich

enriched = enrich(inventory, categories, EnrichmentConfig(
    keys={"category_id": "id"}, columns={"name": "category_name"},
    match_column="category_matched", unmatched="keep", null_keys="keep",
))
```

Reference keys must be unique and nonnull. Both key types must match explicitly.
Aliases must be unique and cannot collide with source fields. The engine performs
a left join, ensuring unmatched/null source keys do not multiply or remove rows.
Policies `keep` and `error` are supported independently for unmatched/null source
keys. No guessed relationship or automatic cast is introduced.

## Dimensions, facts, aggregates and ratios

```python
from lakehouse_framework.modeling.dimensions import dimension
from lakehouse_framework.modeling.facts import fact
from lakehouse_framework.modeling.aggregation import Aggregate, aggregate
from lakehouse_framework.modeling.metrics import Ratio, derive_ratios

dim = dimension(products, ["category"], surrogate_key="category_key")
sales_fact = fact(sales, ["sale_id"])
summary = aggregate(sales_fact, ["category"], [
    Aggregate("sales", "count_rows"), Aggregate("revenue", "sum", "amount"),
    Aggregate("known_amounts", "count", "amount"),
])
summary = derive_ratios(summary, [Ratio("known_percentage", "known_amounts", "sales", 100)])
```

Dimensions require one attribute tuple per nonnull business key and add a stable
key-derived surrogate. Facts require an explicit, nonnull unique grain retained by
projection. Aggregates support count_rows/count/count_distinct/sum/avg/min/max;
sum/avg require numeric Spark types. Group/alias collisions are rejected. Spark SQL
null semantics apply: count ignores null values, count_rows counts rows, and sum/avg
of an empty/all-null measure population are null. A ratio with zero/null denominator
or null numerator yields null. No arbitrary eval, exec or configuration SQL is used.

`modeling.persistence.GoldWriter` refreshes only its configured three-part table
prefix and verifies `lakehouse.model_owner` before replacing an existing model.
Initial creation atomically includes ownership. Strict schema checks require an
explicit migration for changes. Snapshot refresh replaces an owned model in a
single Delta transaction, including removal of obsolete aggregate groups; it never
appends duplicate aggregates or overwrites unrelated tables. A model's row grain is
checked first, then successful/failed refresh audit records are written. A set of
models is not one atomic transaction; rerun the deterministic workflow after a
partial model-set failure.

```python
from lakehouse_framework.modeling.persistence import GoldWriter

writer = GoldWriter(spark, table_prefix="demo.gold.inventory_acceptance_",
                    owner="inventory_acceptance_001", audit_sink=audit_sink)
writer.refresh("sales_by_category", summary, grain=["category"], context=context)
```
