# Reusable Spark transformations

`TransformationConfig` owns a bounded list of typed `Transformation` operations.
`TransformationEngine.standardize(df, config)` retains every row and reserved
ingestion/Silver metadata. `deduplicate(df, config)` returns both selected records
and explicit duplicate records. Imports require no Spark; execution requires Spark 4+.

Operations execute in configured order:

| Operation | Required fields |
| --- | --- |
| `rename` | `mapping` from existing business names to unique business names |
| `normalize_columns` | none; shared snake-case normalization with collision checks |
| `cast` | `column`, `data_type` |
| `trim` | string `column` |
| `case` | string `column`, `case: upper/lower` |
| `null_values` | string `column`, explicit string `values` tokens |
| `date`, `timestamp` | string `column`, Spark `format` |
| `select`, `exclude` | explicit business `columns`; technical metadata preserved |
| `derive` | new `column`, `columns`, approved `operation` |

Approved derivations are add, subtract, multiply, tolerant divide, concat,
coalesce, year and month. Division by zero returns null; use required-value rules
when that result is unacceptable. Derivations cannot replace existing columns.
Configuration cannot contain arbitrary SQL, Python expressions, eval or exec.
Supported casts are string/int/bigint/double/float/boolean/date/timestamp and
bounded decimal precision/scale. Complex Spark types are outside this milestone.

Non-null cast/parse failures add the operation name to `_tf_errors` by default.
`invalid_action: fail` additionally sets `_tf_fatal`; `null_warn` records an
explicit warning and retains the null conversion. Quality evaluation consumes
these fields. Invalid source values remain in Bronze; they are not silently
dropped. `standardize` returns a lazy Spark plan, so action-time Spark failures
must still be handled by the calling execution lifecycle.

Standalone example:

```python
from lakehouse_framework.transformations import TransformationConfig, TransformationEngine

config = TransformationConfig.from_dict({
    "operations": [
        {"name": "trim_item", "type": "trim", "column": "item"},
        {"name": "quantity_type", "type": "cast", "column": "quantity", "data_type": "int"},
    ],
    "keys": ["item"],
    "order_by": ["revision"],
})
standard = TransformationEngine().standardize(inventory_df, config)
# Evaluate quality on standard, then deduplicate the accepted DataFrame.
```

Deduplication requires explicit keys and descending ordering columns, nulls last.
A SHA-256 digest of the complete row breaks remaining ties deterministically.
Identical tied rows are observationally equivalent; their multiplicity is exposed
through the duplicate output. The Silver pipeline first orders by original
ingestion time, then configured ordering columns. Avoid nondeterministic source
expressions or mutable input/reference datasets during one execution.

Pipeline order is raw schema/lineage validation and stable input identity,
standardization, typed quality validation, accepted-record deduplication, strict
Delta MERGE, version/identity reconciliation and audit completion. The current
dataset configurations express required-value rules in the typed quality stage;
there is no separate raw business-rule stage.
