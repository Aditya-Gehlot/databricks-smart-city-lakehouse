# Reconciliation, bounded REST and incremental Silver

These interfaces extend the accepted configuration, registry, execution context,
audit, quality and processed-file contracts. Spark remains an injected dependency;
the base wheel has no mandatory third-party runtime dependencies.

## Read-only operational reconciliation

`monitoring.reconciliation.DeltaOperationReconciler` uses the existing append-only
operation journal. `incomplete(limit=100)` and `unresolved_replays(limit=100)` return
bounded operational identities without quarantine payloads. `inspect(operation_id)`
compares journal identities, expected counts, operation-attributed destination rows,
quality metrics and terminal audit evidence. Results include expected/observed
state, write acknowledgments, classification, recommended action and automatic
recovery eligibility. Inspection never changes data or clears a block.

```python
from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.monitoring.reconciliation import DeltaOperationReconciler

# stores are the existing injected Delta adapters for an inventory deployment.
inspector = DeltaOperationReconciler(
    spark, operation_store,
    quality_table="demo.controls.inventory_quality",
    audit_table="demo.controls.inventory_audit",
    quarantine_event_table="demo.controls.inventory_replay_events",
    audit_sink=audit_sink,
)
report = inspector.inspect(selected_operation_id)
print(report.to_dict())  # Counts and control identities; no source-row payload.
if report.automated_recovery_safe and operator_authorized:
    inspector.recover(
        selected_operation_id, authorized=True,
        context=ExecutionContext("inventory", "reconciliation", environment="dev"),
    )
```

Recovery only appends a missing final journal checkpoint after durable successful
AUDIT, METRICS, QUARANTINE and SILVER acknowledgments agree, the exact selected
operation row count is present, quality/audit identities agree and required
quarantine count is zero. It records a separate recovery audit before closure.
It never rewrites business data. Superseded rows, partial writes, nonzero rejection
requirements or missing evidence remain blocked. A COMPLETE journal entry denotes
the recorded closed outcome; inspection still exposes observed count differences.
No repair of arbitrary altered data or uncertain quarantine replay is automatic.

## Bounded HTTPS GET acquisition

`ingestion.rest.RestAcquisition` accepts a typed API `DatasetConfig`. Its
`SourceConfig.options` contains `RestPolicy` fields: scalar query parameters,
offset/page pagination, parameter names, start position, page size, maximum pages
and records, socket timeout, maximum attempts, per-response/total byte caps,
bounded retry/rate delays and an optional nested JSON record path.

```python
from lakehouse_framework.config import validate_configuration
from lakehouse_framework.ingestion.rest import RestAcquisition

cfg = validate_configuration({
    "name": "inventory_api", "environment": {"name": "dev"},
    "source": {
        "type": "api", "url": "https://inventory.example.org/products",
        "options": {"page_size": 100, "max_records": 500, "max_pages": 6,
                    "pagination": "page", "start": 1,
                    "position_parameter": "page", "query": {"active": True}},
    },
    "destination": {"table": "demo.bronze.inventory"},
})
landing = RestAcquisition().acquire(cfg, context, landing_root, audit_sink=audit_sink)
registry.register(landing.file_configuration(cfg))
result = file_ingestor.run(registry, cfg.name, bronze_context)
```

This example expects the API to honor its configured size/position controls. A
page exceeding the requested row count is rejected. A short/empty page completes
selection; hitting `max_records` explicitly reports a bounded selection. Hitting
the page budget first fails rather than claiming complete acquisition. API offset
pagination is not a transactional source snapshot: callers must choose stable
ordering and record retrieval time and selection scope.

Only HTTP 408/429/500/502/503/504 and transport timeout/network failures retry, with
at most five attempts. Retry-After numeric seconds and exponential delays are
clamped to 30 seconds. The urllib timeout bounds socket operations, not a global
wall-clock SLA. Redirects are rejected so credentials cannot be forwarded.
Diagnostics omit response bodies, endpoints, query values and headers. Authentication
is optional: an unresolved `SecretReference` requires an explicitly injected
resolver returning the Bearer token. Credentials are not written to landing manifests.

Pages are canonical JSON Lines. Request/content hashes produce stable acquisition
directories; full SHA-256 values remain in `completed.json`. Receipt filenames hash
the run identity. The acquisition returns only after every file and completion
manifest is persisted. Producers must ingest returned completed paths, not glob
partially written acquisition roots. Existing unequal files are never overwritten.
Identical response pages at the same path/content skip through the existing file
tracker. Changed source page boundaries or a new acquisition directory can produce
new Bronze rows; business-key Silver reconciliation remains necessary. Acquisition,
audit and Delta writes are separate transactions.

The Smart City script `projects/smart_city/acquire_advanced_sources.py` uses official
bounded sources and optional local PyArrow for the taxi sample. It writes ignored
raw data and provenance under `.databricks/advanced-data/`. This is local acquisition
followed by checksum-verified Volume upload, distinct from the optional native
Serverless GET probe. Contract details are in `configs/advanced_sources.json`.

## Completed-attempt incremental Silver

`transformations.incremental.IncrementalSilver` wraps the existing `SilverPipeline`.
It consumes only completed, successful tracked Bronze attempts for the exact
environment, dataset and source table. A dedicated append-only
`DeltaSilverCheckpoints` table records PENDING and COMPLETE per
consumer/destination/source-attempt/configuration hash.

```python
from lakehouse_framework.transformations.incremental import (
    DeltaSilverCheckpoints, IncrementalSilver,
)

checkpoints = DeltaSilverCheckpoints(spark, "demo.controls.inventory_checkpoints")
checkpoints.setup()
consumer = IncrementalSilver(silver_pipeline, tracker=file_tracker, checkpoints=checkpoints)
result = consumer.run(silver_configuration, context,
                      bronze_dataset="inventory_bronze", max_attempts=100)
```

Only unconsumed payload attempts pass through transformations and quality gates.
Discovery still scans distinct Bronze attempt metadata and control records; it
does not promise Delta file pruning, CDC, deletes or transactional change capture.
No source timestamp watermark excludes late new entities. The existing deterministic
Silver ordering uses original ingestion time, policy/correction versions and stable
record version; business event dates do not override later observed changes.
Overlapping new attempts evaluate quality but suppress unchanged business-payload
updates, retaining the prior Silver lineage. Explicit corrections/policy upgrades
can still update metadata. Callers must increment Silver policy version when rules
change, as required by the existing pipeline.

A checkpoint becomes COMPLETE only after successful Silver and audit completion.
If the checkpoint acknowledgment is lost, a restart verifies the same deterministic
operation's successful complete journal before finalizing it without replaying data.
A closed quality failure is never considered consumed. An uncertain operation blocks
restart and requires read-only inspection/operator reconciliation. Every writer for
a destination must be externally serialized; the journal is not a distributed lock.

See [SCD/modeling](scd_modeling.md), [Gold contracts](smart_city_gold_model.md) and
the milestone runtime report for actual acceptance results. Historical dev6
unresolved cases remain preserved.
