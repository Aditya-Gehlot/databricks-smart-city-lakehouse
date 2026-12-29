# Incremental file ingestion, recovery and quarantine

The development milestone is `0.2.0.dev4`. The previous verified `0.2.0.dev3`
artifact remains unchanged. Implementation, local verification and actual Serverless acceptance passed.
See [the runtime record](incremental_runtime_verification.md) and its sanitized receipt.

## Baseline and Git organization

Completed work was organized on `feature/foundation-discovery-profiling` and
pushed normally. Its clean baseline is `0b9f48be015188e00a3a06a349d89fc84d04a828`.
Development continues on `feature/incremental-ingestion-recovery`, without merging
or modifying `develop` or `main`. Historical wheel bytes and original runtime
receipts remain preserved locally. Published receipts explicitly redact workspace
user paths; their execution results and artifact checksums are unchanged.

The two interactive workspace notebooks were exported, hashed and compared under
the ignored `.databricks/workspace-preserved` directory. Their Serverless environment
metadata and historical configuration version edits remain untouched. The workspace
Git folder remains on `develop`; independent Jobs notebooks provide deployment.

## Public interfaces

| Module | Interfaces |
| --- | --- |
| `ingestion.tracking` | `FileIdentity`, `identify_file`, `FileAttempt`, `FileTracker`, `InMemoryFileTracker`, `ReplayRequest`, `selection_action`, `transition` |
| `ingestion.incremental` | `IncrementalFileIngestion.run`, `.reconcile`, `.recover`, `IncrementalResult` |
| `ingestion.reconciliation` | `reconcile_counts`, `ReconciliationRecord`, `InMemoryReconciliationStore` |
| `ingestion.quarantine` | `QuarantineRecord`, `isolate_json_lines`, `quarantine_frame` |
| `ingestion.delta` | `DeltaFileTracker`, `DeltaReconciliationStore`, `DeltaQuarantineStore` |
| Existing `ingestion.BatchFileIngestion` | Dispatches explicit configuration strategy and accepts injected stores |

Generic contracts import without Spark or Databricks. Spark is imported lazily at
adapter/execution boundaries. Existing registry, configuration, profiles, logging,
execution context and audit contracts are reused.

```mermaid
flowchart LR
    C[Configuration and registry] --> D[Bounded file discovery]
    D --> I[Identity and history]
    I --> S[Eligibility or recorded skip]
    S --> P[Schema, parsing and profile]
    P --> W[Durable write intent]
    W --> B[Bronze Delta]
    B --> Q[Safe quarantine Delta]
    Q --> R[Count reconciliation]
    R --> A[Audit completion]
    A --> T[Successful file history]
```

## Configuration and identity

`execution.parameters.strategy` defaults to `append`, retaining the accepted
engine behavior. Set it to `incremental` and inject the tracking/reconciliation
stores. Use a dedicated incremental destination: it adds `_lh_attempt_id` alongside
the seven existing ingestion metadata fields. Schema evolution remains disabled.
CSV, JSON and Parquet use Spark-native readers and append writes.

`execution.parameters.incremental` supports:

| Setting | Default and behavior |
| --- | --- |
| `changed_policy` | `reject`; `process_new_version` deliberately appends a changed file's full new version |
| `retry_failed` | `false`; explicit `true` permits failures proved to precede write intent |
| `max_hash_bytes` | 64 MiB per file; streaming SHA-256 uses 1 MiB buffers |
| `allow_weak_identity` | `false`; opt-in permits size/mtime indicators above the hash bound |
| `rejection_policy` | `fail_batch`; `quarantine` supports the JSON Lines contract below |
| `required_fields` | Empty; optional explicit JSON fields whose nulls are quarantined |

The existing discovery bounds still apply. Delta history selection collects only
latest records for the selected paths, capped at 10,000 files. Profiles and counts
use Spark aggregates, without collecting whole production datasets.

The ledger key is environment, dataset and normalized absolute path. `file_id` is
the path hash within that namespace. SHA-256 signatures detect content changes,
including equal-size/equal-mtime replacements. Mtime-only changes with identical
content remain unchanged. A new path is eligible even if its content equals
another file. Size/mtime identities are explicitly labeled weaker indicators and
do not prove equal content. Producers must keep selected files immutable through
the full read/write window. Hashing before and after persistence detects observed
changes; it cannot prevent a concurrent producer from violating that contract.

## State and recovery contract

History is append-only, with event and attempt IDs, UTC discovery/completion times,
run/batch correlation, identity metadata, selection reason, counts, prior attempt,
retry count and replay reason. A per-path sequence orders events independently of
wall-clock ties. States are DISCOVERED, PROCESSING, SUCCEEDED, SKIPPED, FAILED and
RECONCILIATION_REQUIRED. Processing phases distinguish PREPARED, WRITE_INTENT,
BRONZE_COMMITTED, CONTROLS_COMMITTED and COMPLETE.

| Window | Outcome and permitted action |
| --- | --- |
| Parser/profile failure before intent | FAILED; explicit failed-file retry creates a new attempt/run/batch |
| Interrupted DISCOVERED/PREPARED | After stopping the former writer, authorized recovery closes FAILED; retry is then explicit |
| Writer exception after intent | Outcome is uncertain; automatic retry and replay are blocked |
| Bronze committed, tracker unavailable | Durable intent survives; authorized recovery counts original attempt rows without writing data again |
| Bronze succeeds, quarantine is incomplete | Counts mismatch; retain RECONCILIATION_REQUIRED for investigation |
| Audit completion fails | Successful file status is withheld; recovery verifies actual counts and records a correlated repair execution |
| Source changed during persistence | Automatic recovery is refused; count equality alone cannot resolve source mutation |
| Unchanged successful file | Reconcile the original successful data attempt, then record zero new rows and a SKIPPED attempt |
| Missing/inconsistent metadata or count mismatch | Persist structured reconciliation and block ingestion; no blind full-file append |

Use `engine.recover(attempt_id, authorized=True)` only after confirming the old
writer has stopped. Recovery never appends Bronze/quarantine rows. Complete
attempt-attributed counts can establish count-level persistence and close controls;
missing or partial data remains unresolved. Repair audits get new execution IDs
and refer to the original run, batch and attempt. Historical failures remain.

Use `ReplayRequest((path,), reason, authorized=True)` with a new execution context
for intentional replay. Only selected discovered paths are replayed. Replay adds
new rows and a new linked attempt; it is intentionally different from suppression
of accidental duplicate-file ingestion. Rejected records retain PENDING remediation
metadata; automatic row-level repair/remediation is not implemented.

Writers must be serialized across **all** jobs using the same dataset/destination.
Jobs use `max_concurrent_runs=1`, but that does not coordinate separate jobs or
interactive callers. The tracker is not a lock. Bronze, quarantine, profile,
tracker, reconciliation and audit commits are separate transactions. No
transactional exactly-once, distributed multi-writer guarantee or automatic
row-level recovery is claimed.

## Reconciliation and quarantine

Reconciliation records source-reader count, parsed count, accepted/rejected counts,
actual Bronze rows attributed to `_lh_attempt_id`, quarantine rows, differences,
processing state and UTC status. The adapter validates run/batch/dataset metadata
as well as counts. MATCHED includes balanced empty input; MISMATCH and
MISSING_METADATA are distinct. This is count-level validation, not proof of
row-by-row equality, content equality or business-key uniqueness.

Quarantine initially supports UTF-8 JSON Lines with an explicit Spark struct
schema. A physical line is one source record, including a rejected blank line.
Spark `from_json` isolates malformed syntax and supported type parsing failures;
`required_fields` isolates explicitly selected null fields. Extra JSON keys follow
the supplied Spark schema projection. Multiline JSON, CSV/Parquet row quarantine,
unreadable files and arbitrary data-quality rules are outside this contract.
CSV/Parquet and default JSON ingestion retain FAILFAST behavior. No option can
silently ignore corrupt or missing files. File-level failures are not rejected rows.

Quarantine stores environment/dataset/file/path, run/batch/attempt IDs, a bounded
reason code, fixed safe description, timestamp and PENDING remediation state.
It never stores unrestricted raw rejected content. The two initial reason codes
are MALFORMED_JSON and REQUIRED_FIELD_MISSING. Raw payload access, row-level replay,
permissions policies and richer quality rules require future design.

## Verification and deployment

The synthetic-only acceptance notebook exercises new input, repeated skip, new
path, rejected/accepted changed versions, intentional replay, mixed quarantine,
strict file failure and successful retry, pre-write interruption, actual Bronze
commit followed by tracker/audit outages, retained partial-write mismatch, empty
input and CSV/Parquet append compatibility. Failure injection affects only uniquely
named acceptance tables; a genuine three-versus-four mismatch is retained for
investigation. Historical objects and interactive notebooks remain unchanged.

Use `deployment/incremental-dev.json` and a fresh state. The existing `snapshot`,
`build`, `upload`, `notebooks`, `create-job`, `run`, `wait`, `collect`, `verify`
workflow remains intact; `verification_kind=incremental` selects its independent
notebook. One consolidated wheel is built and all packaged source modules and
uploaded artifacts are verified. No schedules or permissions are changed.

The consolidated self-review added original-attempt reconciliation before skipping,
sequence-based history ordering, immutable-source recovery guards and explicit
required-field policy validation. Remaining improvements are distributed writer
coordination, scalable external inventories, row-level recovery and broader
quarantine/data-quality capabilities. These are outside this milestone.
