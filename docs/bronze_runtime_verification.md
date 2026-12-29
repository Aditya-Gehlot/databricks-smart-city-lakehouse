# Integrated Bronze runtime verification ? 29 December 2026

**Result: passed.** Remaining Phase 1 foundations and the requested native-file Phase 2 scope are runtime verified. Initial Phase 3 batch file ingestion and the first Phase 4 Bronze workflow are delivered. Full Phase 3/4 remain in progress.

[Completed Databricks run](https://dbc-55a80da0-202b.cloud.databricks.com/?o=7474654410532212#job/359278087193803/run/883459259314977) ? job `359278087193803`, run `883459259314977`. The parent and `bronze_integration` task both finished `SUCCESS`, with complete, non-truncated structured output.

Runtime: Databricks Free Edition Serverless environment 2; Python **3.11.10**; Spark **4.2.0**; framework **0.2.0.dev3**.

[Full machine-readable evidence](../deployment/evidence/bronze-2026-12-29.json) contains every source profile/schema/inventory, framework run/batch identifier, successful lifecycle record, controlled-failure identifier, checksum, observed Delta schema and deployment result.

## Implemented scope

Already present: common/configuration foundations, structured logging, execution context, run/batch IDs, audit contracts, typed dataset registry, Delta audit/registry adapters, Volume discovery, Spark schema inspection, aggregate profiling and deployment automation.

Added: reusable `BatchFileIngestion`, append-only `DeltaProfileStore`, create-only write vocabulary and Spark mapping, configuration-supplied reader schema/profiling/discovery settings, native ingestion metadata, integrated Bronze notebook/configurations, immutable working-tree snapshots, fixture uploads and milestone-specific automated execution. Parquet inspection now distinguishes its stored schema.

Generic contracts retain no Smart City dependencies or mandatory third-party package dependencies. Spark is injected. No existing component was recreated.

## Source and destination counts

Three deterministic fixtures are synthetic. The public 311 sample is genuine data from the official [NYC Open Data source](https://data.cityofnewyork.us/d/erm2-nwe9/); its four selected records preserve original values, with adjacent provenance JSON. This is file ingestion of a retained sample, not a production REST ingestion engine.

| Dataset | Data | Source rows per call | Bronze after first / second call | Source duplicate rows |
| --- | --- | ---: | ---: | ---: |
| `nyc_taxi_csv` | Synthetic | 4 | 4 / 8 | 1 |
| `nyc_311_json` | Synthetic | 4 | 4 / 8 | 1 |
| `nyc_taxi_parquet` | Synthetic | 4 | 4 / 8 | 1 |
| `nyc_311_public` | Genuine public 311 sample | 4 | 4 / 8 | 0 |

The additional create-only taxi target contains **4** rows. Its second attempt raised the expected `ConfigurationError` and retained those four rows. All Bronze rows contain the seven run/batch/dataset/time/file metadata fields; per-run row counts and non-null metadata were asserted.

Append intentionally reprocesses all selected files and retains source duplicates. It provides no processed-file deduplication or exactly-once guarantee. The two calls used distinct framework run/batch IDs. Data/control transactions are separate; operators must reconcile unknown commit outcomes or terminal-control failures before retries.

## Actual schema inspection

| Dataset | Mode | Fields and Spark types |
| --- | --- | --- |
| `nyc_taxi_csv` | inferred | `trip_id:int, passenger_count:int, trip_distance:double, fare_amount:double` |
| `nyc_311_json` | explicit | `request_id:bigint, borough:string, complaint_type:string, resolution_hours:double` |
| `nyc_taxi_parquet` | stored | `trip_id:bigint, passenger_count:bigint, trip_distance:double, fare_amount:double` |
| `nyc_311_public` | inferred | `agency:string, borough:string, complaint_type:string, unique_key:string` |

All four source fields in each dataset were nullable in their Spark schema. Bronze targets contain **11** columns: four source fields and seven ingestion metadata fields. Registry/audit/profile tables and all five final Bronze targets were independently confirmed as Delta using the Unity Catalog API. An additional explicit-schema CSV read also passed.

## Actual profiles

- Every main source: 4 records and 4 columns, using exact distinct counts.
- Taxi CSV and Parquet: passenger nulls **1 / 25%**; passenger distinct non-null count **2**. Fare min **8.0**, max **21.5**, mean **15.75**, sample deviation approximately **6.8374**. Trip-distance mean **3.375**. Each fixture has one duplicate row.
- Synthetic 311: borough nulls **1 / 25%**, distinct non-null boroughs **2**; resolution nulls **2 / 50%**, mean **4.0**, min **2.0**, max **6.0**. One duplicate row.
- Genuine public 311: **4 distinct unique keys**, **0 duplicate rows**, no nulls in the selected columns.
- Empty frame: 0 records, 0 duplicate records and 0 null percentages. Null-only double column: 2 nulls, 100% null percentage, 0 distinct non-null values and null mean.
- Profiling uses bounded Spark aggregates, not full source-row collection. Ten structured profile/inventory/schema snapshots were persisted, including the create-only attempts.

## Controls and execution audit

- Registry: **4** persisted dataset snapshots, reloaded and compared to the configured dataset set.
- Audit: **24** events = **12 running**, **9 success**, **3 failed**. These represent 12 executions with one start and one terminal event each; the running records are retained history, not 12 unfinished executions.
- Successful records report processed/successful counts of 4 and rejected count 0. Terminal timestamps and durations, per-run batch correlation and nested token masking were asserted.
- Three controlled failures: create-only target already exists; unsupported overwrite intention; malformed synthetic JSON. Each produced one failed terminal record, and existing Bronze counts were unchanged.
- Profile snapshots: **10**. Profile persistence precedes data writing, so a valid profile can describe an attempt whose later write fails.
- Control-table setup was executed twice using CREATE TABLE IF NOT EXISTS. There was no destructive reset, schema evolution or cleanup.

## Final created Delta tables

| Purpose | Fully qualified table | Actual rows |
| --- | --- | ---: |
| `audit` | `smartcity_dev.config.acceptance_batch_20261229t073001z_742b4983_audit` | 24 |
| `registry` | `smartcity_dev.config.acceptance_batch_20261229t073001z_742b4983_registry` | 4 |
| `profiles` | `smartcity_dev.config.acceptance_batch_20261229t073001z_742b4983_profiles` | 10 |
| `nyc_taxi_csv` | `smartcity_dev.bronze.acceptance_batch_20261229t073001z_742b4983_nyc_taxi_csv` | 8 |
| `nyc_311_json` | `smartcity_dev.bronze.acceptance_batch_20261229t073001z_742b4983_nyc_311_json` | 8 |
| `nyc_taxi_parquet` | `smartcity_dev.bronze.acceptance_batch_20261229t073001z_742b4983_nyc_taxi_parquet` | 8 |
| `nyc_311_public` | `smartcity_dev.bronze.acceptance_batch_20261229t073001z_742b4983_nyc_311_public` | 8 |
| `taxi_create_only` | `smartcity_dev.bronze.acceptance_batch_20261229t073001z_742b4983_taxi_create_only` | 4 |

## Wheel and deployment provenance

One consolidated final milestone artifact contains all **34** Python modules. It passed full inventory/byte comparison against the immutable source snapshot and a fresh installed-wheel verifier. All **14** remote files were checksummed after upload and again after execution.

```text
D:\DataEngineering\databricks-smart-city-lakehouse\packages\lakehouse_framework\dist\bronze-0.2.0.dev3-31a5688f\lakehouse_framework-0.2.0.dev3-py3-none-any.whl
```

SHA-256:

```text
a2962d6d7c807794f372454608b10d20c388ef44500a4ac405d6173fc9b8511f
```

Volume artifact directory:

```text
/Volumes/smartcity_dev/config/framework_artifacts/wheels/bronze-0.2.0.dev3-31a5688f/
```

Workspace notebook:

```text
/Shared/smartcity_dev_verification/20261229T073001Z-742b4983/bronze_integration
```

Snapshot SHA-256: `d6c66194e8c88ca057c51859233eee880bc184f1cfb0414104f76cf06984e726`. Baseline commit: `9cfb5b51da0e3548b9d31ff7c233eefd4e6d46f2`. The manifest explicitly marks this as uncommitted development source, not an approved commit. No staging, commit, push or merge occurred. Post-runtime documentation updates do not change the captured wheel/source bytes.

Job settings were read back: one Serverless task, max concurrent runs 1, wheel plus PyYAML 6.0.5 dependencies, and no schedule, trigger or continuous mode. Existing dirty workspace Git notebooks were not synchronized or modified.

## Initial runtime failure, correction and retained objects

The first `0.2.0.dev2` [run](https://dbc-55a80da0-202b.cloud.databricks.com/?o=7474654410532212#job/887630733978180/run/386732579885826) successfully appended all four datasets twice, then failed at the optional create-only write. An isolated diagnostic returned `PySparkValueError`, condition `UNSUPPORTED_OPERATION`: `errorifexists is not supported.`

The adapter now maps the framework create-only intention to Spark canonical `error` mode. An independent diagnostic verified successful four-row creation with that mode. The corrected package was published as **0.2.0.dev3**, with a new immutable path and fresh acceptance tables, and the complete workflow then passed. The failed wheel, run and partial tables remain intact.

Additional retained development tables from the first attempt/diagnostic:

- `smartcity_dev.config.acceptance_batch_20261229t071821z_8e97285b_audit` ? 18 rows when inspected.
- `smartcity_dev.config.acceptance_batch_20261229t071821z_8e97285b_registry` ? 4 rows when inspected.
- `smartcity_dev.config.acceptance_batch_20261229t071821z_8e97285b_profiles` ? 9 rows when inspected.
- `smartcity_dev.bronze.acceptance_batch_20261229t071821z_8e97285b_nyc_taxi_csv` ? 8 rows when inspected.
- `smartcity_dev.bronze.acceptance_batch_20261229t071821z_8e97285b_nyc_311_json` ? 8 rows when inspected.
- `smartcity_dev.bronze.acceptance_batch_20261229t071821z_8e97285b_nyc_taxi_parquet` ? 8 rows when inspected.
- `smartcity_dev.bronze.acceptance_batch_20261229t071821z_8e97285b_nyc_311_public` ? 8 rows when inspected.
- `smartcity_dev.bronze.write_diagnostic_1000fd68` ? 4 diagnostic rows.

These eight additional tables are separate from the eight final tables above. None was cleaned up. Diagnostic job/run details and the exact first failure are retained in the JSON receipt.

## Tests, review and remaining work

- **1,065** framework unit tests passed against the final captured source in an isolated build environment, including the Serverless create-mode mapping regression.
- **30** deployment contract tests passed, including snapshot-tampering detection, path isolation, no-overwrite uploads and complete-result requirements.
- **13** real local Spark tests passed for the discovery/profiling/metadata implementation (Python 3.12.10, Spark 4.0.5, Java 17). The canonical create-only mapping was then verified through actual Databricks diagnostics and the final complete run.
- Fresh base-only wheel installation, source-aware verification, dependency checks, lint, formatting and whitespace checks passed. The base package has no mandatory external runtime dependencies.
- One consolidated integration review identified missing batch/profile persistence and confirmed blockers; the actual Serverless alias failure was corrected and regression tested. Historical Step 1.5 evidence was preserved.
- **Outstanding blocking issues for this scope: none.** Manual Git edit reconciliation remains optional before a future pull and did not block independent deployment. No manual uploads or notebook execution are required for the verified milestone.
- Next milestone: processed-file ledger/replay and unknown-outcome reconciliation, rejected-row quarantine/data quality, then incremental source-specific Bronze ingestion. REST, streaming, Auto Loader, schema evolution, Silver/Gold and production schedules remain deferred.

[Architecture, contracts and repeat/retry policy](bronze_milestone.md) ? [Deployment commands](../deployment/README.md) ? [Updated roadmap](../README.md)
