# Initial Smart City Silver pipeline

`lakehouse_framework.transformations.silver.SilverPipeline` is generic and uses
the existing configuration, execution context, audit, quality and quarantine
adapters. Project configurations and `projects/smart_city/silver/pipeline.py`
provide dataset-owned orchestration. The framework contains no NYC business rules.

The workflow is landing discovery -> existing incremental Bronze ingestion ->
registered table source -> lineage validation -> transformations -> quality ->
deduplication -> Silver MERGE -> reconciliation -> audit. Quality metrics and
quarantine writes have explicit operation phases before Silver persistence.

| Dataset | Classification | Canonical fields and identity |
| --- | --- | --- |
| Taxi fixture | Synthetic | trip_id BIGINT key, passenger_count INT, trip_distance DOUBLE, fare_amount DOUBLE |
| 311 fixture | Synthetic | request_id BIGINT key, borough STRING, complaint_type STRING, resolution_hours DOUBLE |
| Four-row NYC 311 sample | Genuine public data | unique_key STRING key, agency STRING, complaint_type STRING, borough STRING |

The taxi fixture's trip_id is a synthetic fixture identifier. It is not asserted
to exist in genuine TLC taxi records. The public 311 sample retains its actual
unique_key values. Public provenance is preserved alongside the original fixture;
no replacement data or identifiers are invented.

Taxi acceptance assumptions are passenger_count 1..6, nonnegative distance/fare
with upper bounds 1,000; these illustrative development bounds need owner/domain
approval before use on real taxi data. Missing passenger count is quarantined.
311 borough/complaint names are trimmed and uppercased; a missing borough is
quarantined. Synthetic resolution hours are bounded 0..8,760; missing resolution
is a warning. Duplicate keys warn before deduplication. Public 311 checks actual
key syntax and required fields; it does not invent absent timestamps or outcomes.

## Incremental policy

Silver scans the supplied Bronze snapshot and MERGEs by the explicit configured
key. This is incremental destination behavior, without a source watermark.
The full retained Bronze source must remain stable during an execution; preserve
original ingestion metadata. The supported contract requires externally serialized
writers. All acceptance resources use dedicated `smartcity_dev` tables.

Within one snapshot, the newest original ingestion timestamp wins, then configured
descending business ordering, then a deterministic row hash. Delta updates an
existing key only when the incoming tuple is greater:

`(original ingestion timestamp, policy version, correction revision, record version)`.

An unchanged version produces no update or duplicate. A newer source record
updates its existing key; a new key inserts. Older/superseded source versions are
retained in Bronze and do not replace newer Silver rows. There are no deletes,
overwrites, schema evolution or implicit table replacement. Different rule or
transformation content under an existing policy version is rejected; increase
`execution.parameters.silver.policy_version` deliberately.

Every row preserves the known `_lh_*` ingestion lineage plus stable `_sl_input_id`,
policy/hash/version, correction revision and operation ID. Reconciliation checks
selected identities exist; remediation additionally requires its exact version
to be present. Destination counts describe the complete table, not a single
batch's inserted count. `accepted` counts include duplicate rows before explicit
deduplication; `selected` and `duplicates` expose the difference.

## Scope and operations

The acceptance notebook deploys independently of the edited Databricks Git folder.
It builds one consolidated wheel, verifies the full committed module inventory,
uploads immutable artifacts, and runs Serverless tasks without schedules.
See [quality and failure contracts](data_quality_framework.md) and
[transformations](transformation_framework.md).

Uncertain multi-table operations and replay acknowledgements remain blocked for
explicit operator reconciliation. No automatic journal-clearance API, distributed
lock, cross-table atomicity or exactly-once guarantee is implemented.
Advanced transformations, SCD Type 2, source watermarks, CDC and production
orchestration remain later Phase 6 work. Broader Phase 3 ingestion remains partial.

## Completed-attempt consumption in the advanced milestone

The original full-snapshot `SilverPipeline.run` interface remains available. The
advanced milestone adds an `IncrementalSilver` wrapper over completed tracked
Bronze attempts, durable per-consumer checkpoints, restart finalization and
unchanged business-payload update suppression. See
[advanced pipeline contracts](advanced_pipeline_contracts.md) for ordering,
checkpoint/recovery semantics and an independent inventory example. This mechanism
is not CDC and does not process source deletes. Phase 6 remains partial.
