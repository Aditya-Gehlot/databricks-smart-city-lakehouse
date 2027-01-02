# Reusable data quality and managed quarantine

The quality contracts import without Spark. Evaluation uses an injected Spark 4+
batch DataFrame and native expressions. The package has no Spark dependency on
Databricks; the workspace supplies Spark. JSON and optional YAML use the existing
configuration loader and precedence: base, environment, explicit runtime overrides.

## Public interfaces

```python
from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.quality import QualityConfig, QualityEngine, QualityRule

rules = QualityConfig((QualityRule(
    name="stock_nonnegative", type="range", column="stock",
    action="QUARANTINE", parameters={"minimum": 0},
),), version="inventory-v1")
result = QualityEngine().evaluate(
    inventory_df, rules, ExecutionContext("inventory", "quality"), "inventory",
)
result.require_success()  # Raises when a FAIL threshold blocks the batch.
accepted = result.valid_records
rejected = result.rejected_records
```

Dataset-owned configuration uses flat rule parameters:

```yaml
quality:
  version: "1"
  rules:
    - name: stock_nonnegative
      type: range
      column: stock
      minimum: 0
      action: QUARANTINE
```

Names and types, parameters, actions, thresholds, duplicate names and JSON value
ownership are checked before evaluation. Referenced columns and compatible input
types are checked against Spark schemas. Invalid execution expressions produce
controlled exceptions without embedding source values in framework messages.

## Rule contracts

| Type | Parameters | Behavior |
| --- | --- | --- |
| `not_null` | optional `allow_blank` | Rejects null; blank/whitespace strings also fail by default |
| `type` | `data_type`, optional `strict_schema` | Native `try_cast` compatibility, or exact Spark schema type |
| `range` | `minimum` and/or `maximum`, optional `inclusive` | Numeric bounds; floating NaN/infinity fail |
| `length` | `minimum` and/or `maximum` | String length bounds |
| `regex` | `pattern` | Spark/Java regex; use patterns in the Python/Java common subset |
| `allowed_values` | bounded `values` | Membership in explicit non-null scalar values |
| `date`, `timestamp` | optional `format` | Native tolerant timestamp parsing; typed temporal columns accepted |
| `unique` | one `column` | Every member of a duplicate group fails |
| `composite_unique` | `columns` | Every member of a duplicate composite-key group fails |
| `compare` | `other_column`, `operator` | Native `eq/ne/gt/ge/lt/le` comparison |
| `reference` | `reference_dataset`, `reference_column` | Injected reference DataFrame; exact key types; duplicate reference keys collapsed |

All except `not_null` ignore null inputs by default. Set `ignore_nulls: false`
to treat them as failures. Composite/comparison rules ignore a row when any
participating column is null under the default. Add explicit required-value rules
where completeness matters. Empty datasets have zero counts and 100% pass rates.
Default date formats are `yyyy-MM-dd` and `yyyy-MM-dd HH:mm:ss`. Spark validates
format semantics when the expression is evaluated.

`RuleRegistry.register(name, factory, required_parameters=(), optional_parameters=())`
accepts a factory installed by trusted application Python code. It receives
`(dataframe, rule, references)` and returns `(row_preserving_dataframe, valid_column)`.
Factories must preserve row multiplicity and lineage. Configuration cannot load
Python classes, evaluate expressions or replace a registered rule.

## Actions, thresholds and metrics

Actions accept upper/lower case and use the existing `DataQualityAction` enum.
`WARN` keeps records and counts warnings. `QUARANTINE` excludes each rejected
record once, with arrays of failed rule names. `FAIL` blocks the whole accepted
output when its configured tolerance is exceeded. Default tolerance is zero.
`max_failures` and `max_failure_percentage` are optional; exceeding either supplied
bound blocks a FAIL batch. Failures within an explicitly supplied FAIL tolerance
continue. WARN/QUARANTINE always retain their row-routing semantics regardless of
thresholds; their breach flags remain useful metrics.

`failed_records` is the union of rows failing any rule or conversion, including
warnings; it is not the sum of rule counts. `passed_records + failed_records =
total_records`. `accepted_records` includes warnings. A FAIL batch has zero
accepted records; `held_records` describes otherwise eligible rows held back.
`quarantined_records` describes routing eligibility, not a physical Delta commit.
The Silver pipeline persists metrics for a FAIL batch and performs no quarantine
or Silver write. Consult operation phases for physical persistence evidence.

`DeltaQualityStore(spark, execution_table, rule_table)` reuses the control-table
adapter and writes execution/rule records by evaluation identity using insert-only
MERGE. Tables contain counts, safe identifiers, configuration version/hash and UTC
timestamps. They contain no rejected payloads. An enclosing operation journal
detects incomplete persistence across the two tables.

## Managed quarantine and remediation

`ManagedQuarantineStore` extends the existing `DeltaQuarantineStore`; the original
JSON Lines quarantine schema and historical tables remain intact. New dedicated
tables add stable rejection identity, failed rules, original ingestion lineage,
original destination, canonical payload/schema, multiplicity and lifecycle events.
Raw malformed values remain in the original Bronze evidence; the managed table
stores only the configured canonical business-field allowlist. Preserve Bronze
evidence for investigation. Identical physical rejections share one stable
identity with `occurrence_count`; multiple rule failures never multiply them.
Subsequent evaluations retain first-observed rejection evidence.

Payload/schema access requires explicit `retrieve(ids, include_payload=True)`.
Selection is bounded to 100 identifiers. Captured payload JSON is bounded to
65,536 characters; corrections are separately bounded to 64 KiB serialized JSON.
Ordinary retrieval omits payload/schema; ordinary audits contain only operational
metadata. `retrieve` returns immutable original evidence, whose initial
`remediation_status` remains PENDING; use `latest(id)` for the current lifecycle state. This is an application access boundary, not a substitute for existing
Unity Catalog access controls. Deployment changes no permissions.

1. `PENDING`: original evidence exists; an invalid correction is audited and
   appends a safe `CORRECTION_REJECTED` event without changing evidence.
2. `correct(id, payload, quality, context, audit_sink)` requires exactly the stored
   canonical field set, verifies Spark types and reruns quality. Corrections must
   have zero rule failures, including warnings. The accepted JSON correction is
   appended as `CORRECTED`; original data is never replaced.
3. `replay(id, authorized=True, pipeline=..., configuration=..., context=...)`
   checks dataset/environment/destination, appends `REPLAY_REQUESTED`, restores
   original ingestion lineage and reruns the pipeline's applicable quality rules.
4. `RESOLVED` follows a successful, audited Silver application. Repeated replay
   returns `already_resolved` and performs no Silver write.
5. `RECONCILIATION_REQUIRED` blocks uncertain correction/replay outcomes. A failed
   status acknowledgement after a real write never authorizes blind replay.

Corrections currently accept JSON scalar canonical fields supported by Spark's
explicit schema constructor. Applications needing rich temporal/decimal correction
payload serialization should add an explicit typed transport contract.

## Failure and recovery contract

Every writer must be externally serialized per destination, including remediation.
Incomplete original ingestion lineage is rejected before data persistence.
The unscheduled acceptance job uses `max_concurrent_runs=1`. There is no distributed
lock, cross-table transaction or exactly-once claim. Do not run separate jobs
against the same destination concurrently.

`DeltaOperationStore` records `INTENT -> METRICS -> QUARANTINE -> SILVER -> AUDIT ->
COMPLETE`. An exception after an intent leaves an unresolved phase or explicitly
records `RECONCILIATION_REQUIRED`. Subsequent writes to that destination
are blocked, including after a dataset rename. Operation identities cannot be reused. A known quality FAIL closes with failed audit and COMPLETE, since
no quarantine/Silver write was attempted.

For an uncertain operation, retain the original Bronze snapshot/configuration,
operation and evaluation identifiers; compare quality/rule identities, quarantine
rejection IDs, Silver `_sl_record_version`/`_sl_operation_id`, lifecycle history,
audit events and Delta history. An operator must establish the actual outcome
before any repair. This milestone deliberately provides no automatic clearance
or destructive rollback API: unresolved cases remain blocked and actionable.
The existing incremental Bronze recovery API is unchanged.
