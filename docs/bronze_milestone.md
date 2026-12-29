# Integrated foundations, profiling and initial Bronze batch ingestion

Verified development version: `0.2.0.dev3`. The source baseline remains approved Step 1.5
commit `9cfb5b51da0e3548b9d31ff7c233eefd4e6d46f2`; this milestone includes owner
working-tree changes and is packaged from a checksummed source snapshot. It is
not presented as an approved Git commit. Historical `0.1.0` and `0.2.0.dev1`
artifacts and verification evidence remain separate.

## Existing components reused

The implementation reuses the common/configuration framework, structured logger,
execution context, run/batch identifiers, audit lifecycle, owned dataset registry,
Delta audit/registry adapters, bounded native file discovery, lazy Spark readers,
schema inspection and aggregate profiler. It extends the existing deployment
automation rather than creating a second deployment framework.

## New integration

```mermaid
flowchart LR
    A[ConfigurationLoader and ConfigurationManager] --> B[DatasetRegistry]
    B --> C[Delta registry snapshots]
    B --> D[BatchFileIngestion]
    E[ExecutionContext] --> D
    D --> F[FileDiscovery and inventory]
    F --> G[Spark CSV / JSON / Parquet reader]
    G --> H[SchemaInspection and aggregate profile]
    H --> I[DeltaProfileStore]
    H --> J[Native file and run metadata]
    J --> K[Bronze Delta write]
    D --> L[Running / success / failed audit]
    L --> M[DeltaAuditSink]
```

`BatchFileIngestion(spark, *, discovery=None, audit_sink=None, profile_store=None)`
accepts an injected Spark session. `run(registry, dataset_name, context, *,
schema=None, profile_options=None, logger=None)` resolves the selected environment's
configuration, discovers files, inspects schema, profiles, persists optional
profiling metadata, writes Bronze and completes audit records. Generic components
contain no Smart City table names, credentials or notebook globals.

`DeltaProfileStore` persists one bounded snapshot per attempted profile containing
run/batch identifiers, dataset/environment, schema JSON, file inventory JSON,
profile JSON, row/column counts and a UTC timestamp. Audit, registry and profile
setup use `CREATE TABLE IF NOT EXISTS` in an existing schema. Schema mismatches
fail instead of evolving or overwriting existing control tables.

## Configuration and supported contracts

- File sources support CSV, JSON/JSONL and Parquet. API sources, streaming and
  Auto Loader are outside this batch engine's scope.
- Reader options use `source.options`. CSV defaults to strings unless inference
  is explicitly enabled. JSON defaults to JSON Lines. Parquet inspection labels
  its stored schema as `stored`; explicit reader schemas are labeled `explicit`.
- `execution.parameters.schema_ddl` supplies a Spark DDL schema. A caller's
  `schema=` argument takes precedence.
- `execution.parameters.discovery` supports pattern, recursion, hidden-file
  selection and bounded scan/file/depth limits. Native `/Volumes/...` paths work
  through the existing filesystem discovery implementation.
- `execution.parameters.profiling` configures existing `ProfileOptions`, including
  exact/approximate distinct counts, duplicate indicators and selected columns.
- Initial ingestion requires FAILFAST and rejects corrupt/missing-file skipping.
  Rejected-row quarantine is deferred, so successful audit records report zero
  rejected rows. Malformed data must fail before a destination write.
- `destination.write_mode=append` appends to a compatible existing table or creates
  a new Delta table. `errorifexists` creates a table and fails safely if it already
  exists. The shared configuration vocabulary also contains merge/overwrite,
  but this engine explicitly rejects both.
- Source column names must also be compatible with Delta table column naming.
  Destination options and implicit schema evolution are disabled for this first
  batch implementation. Existing destination names/types must match the enriched
  source schema before append.

Each Bronze row adds `_lh_run_id`, `_lh_batch_id`, `_lh_dataset`,
`_lh_ingested_at`, `_lh_source_file`, `_lh_source_size` and
`_lh_source_modified_at`. Source columns using `_lh_` or `_metadata` are rejected
to avoid collisions. File fields come from explicitly selected Spark
[`_metadata` fields](https://docs.databricks.com/aws/en/ingestion/file-metadata-column).

## Repeat, retry and failure behavior

Append rereads **all selected files on every call**. It retains duplicate rows and
does not maintain a processed-file ledger. Two successful executions against one
four-row source produce four and then eight target rows. Use fresh run/batch IDs
for each attempt. There is no automatic retry and no exactly-once guarantee.

Sources must remain immutable while processing. The engine compares discovery
size/mtime inventory again before writing; this detects changes observed at that
checkpoint, not every possible concurrent replacement. Producers and consumers
must coordinate file publication. Do not append to an actively changing source.
Concurrent writers also require caller coordination.

Each Delta write is separate from registry, profile and audit transactions. A
profile can describe an attempt whose subsequent write fails. If data commits
but terminal audit persistence fails, `DATA_COMMITTED_CONTROL_FAILURE` explicitly
requires reconciliation before retry. If failure auditing also fails,
`FAILURE_AUDIT_UNAVAILABLE` is surfaced. A write/network error can have an unknown
commit outcome; inspect the target's run/batch metadata and Delta history before
retrying. The engine never rolls back or deletes committed rows.

Structured logs carry correlation identifiers and mask nested sensitive keys;
external write/inspection exception text is sanitized. Audit stores failure
types rather than exception payloads. Registry configurations retain unresolved
secret references and must not contain inline credentials. Profiling min/max
values can reveal data; use suitable existing access controls or disable them.
The deployment does not change permissions.

## Data and acceptance workflow

The deterministic taxi CSV/Parquet and 311 JSON fixtures are **synthetic**, with
four rows each and one retained duplicate. They support exact null/statistical
assertions. `acceptance/malformed.json` is intentionally invalid synthetic input.

`fixtures/public/nyc_311_public_sample.json` contains **four genuine public NYC
311 records**, obtained from the official
[NYC Open Data dataset](https://data.cityofnewyork.us/d/erm2-nwe9/). Only unique key,
agency, complaint type and borough were selected. The neighboring provenance JSON
records the exact query and retrieval time. JSON-array-to-JSON-Lines conversion
preserves original values. This is a retained sample used by the file engine;
no production REST ingestion engine is introduced.

The independent `notebooks/demos/bronze_acceptance.py` workflow verifies all wheel
modules and uploaded checksums, sets up dedicated controls twice, persists and
reloads registry entries, ingests all four datasets twice, verifies schemas,
profiles and row metadata, checks create-only behavior, and exercises malformed
JSON, blocked overwrite and existing-table failures. It also checks empty and
null-only profiles using actual Spark expressions.

The notebook creates unique `smartcity_dev.config.acceptance_batch_*` controls and
`smartcity_dev.bronze.acceptance_batch_*` targets. Existing unrelated objects and
workspace Git edits are never modified. New runs use a fresh deployment state and
fresh table names; existing evidence and tables are retained.

## Deployment and version strategy

`deployment/bronze-dev.json` selects snapshot source mode, `verification_kind=bronze`,
one consolidated wheel, the configuration inventory and fixture uploads. Use the
same state for resumable deployment commands and a separate state for building:

```powershell
.\.venv\Scripts\python.exe -m deployment.deploy snapshot --settings deployment/bronze-dev.json --state .databricks/deployments/bronze-build.json
.\.venv\Scripts\python.exe -m deployment.deploy build --settings deployment/bronze-dev.json --state .databricks/deployments/bronze-build.json
.\.venv\Scripts\python.exe -m deployment.deploy deploy --settings deployment/bronze-dev.json --state .databricks/deployments/bronze.json
.\.venv\Scripts\python.exe -m deployment.deploy wait --settings deployment/bronze-dev.json --state .databricks/deployments/bronze.json
```

Snapshot capture refuses an existing snapshot directory; build refuses an existing
output directory in snapshot mode. The executed snapshot/build should be resumed
with deployment commands, not recaptured. Future milestones must select new
directories and a new development suffix. Increment to `0.2.0.dev4` for changed
package contents published after this wheel; never replace an existing published
wheel under the same path. `0.2.0` is reserved for the eventual release decision.
The retained `0.2.0.dev2` run exposed an unsupported Spark Connect writer alias;
`0.2.0.dev3` maps create-only configuration to Spark canonical `error` mode.
Setuptools continues to derive version metadata from the package `__init__.py`.

The source manifest records every captured file hash and the baseline commit.
The artifact manifest explicitly marks `approved_commit=null` for worktree
snapshots and records `base_commit` plus `snapshot_sha256`. Source inventory checks
compare the wheel to these exact bytes. Fixture paths preserve their `public/`
and `acceptance/` structure. Independent notebooks run in one unscheduled
Serverless job; the existing dirty Git folder is not synchronized.

## Consolidated self-review and deferred improvements

The focused integration review retained existing contracts and addressed the
blocking gaps: missing batch writes/profile persistence, unsupported write
intentions, silent reader-loss options, metadata collisions, unsafe external
exception propagation in destination inspection/writes, exact source provenance
for uncommitted builds, and accurate stored-Parquet schema labeling.

Deferred improvements: a transactional file-processing ledger and replay design,
cross-table reconciliation, controlled schema evolution, partition-aware writes,
rejected-row quarantine, scalable cloud-object discovery beyond native Volumes,
concurrent-writer controls and production scheduling/observability. Production
REST, streaming, Auto Loader, Silver/Gold and dashboards remain later milestones.

## Actual acceptance

The consolidated `0.2.0.dev3` milestone passed actual Serverless acceptance on
29 December 2026. See [the full runtime record](bronze_runtime_verification.md) and
[structured evidence](../deployment/evidence/bronze-2026-12-29.json) for table names,
row counts, profiles, audits, artifact checksums and the preserved earlier failure.
