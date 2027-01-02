# Smart City Intelligence Lakehouse

## Project Overview

A Databricks-based Data Engineering project under development, with a reusable
Python framework and a separate Smart City implementation. The planned platform
will process transportation, public service, weather, demographic and geographical
data to produce city-level insights.

**Current development:** `0.2.0.dev7` on `feature/advanced-silver-gold-analytics`.
The new scoped milestone adds operational reconciliation, bounded GET acquisition,
completed-attempt Silver checkpoints, SCD 1/2, reference enrichment and initial
Gold dimensions, facts and marts. Local regression passed; actual Serverless
verification is being recorded separately. The preceding accepted quality/Silver
baseline is `0.2.0.dev6`; its historical artifacts and evidence remain unchanged.
See [advanced pipeline contracts](docs/advanced_pipeline_contracts.md),
[SCD/modeling examples](docs/scd_modeling.md) and
[the Gold model/KPI dictionary](docs/smart_city_gold_model.md).

The preceding `0.2.0.dev3` foundation/profiling/initial Bronze milestone also passed
Serverless acceptance, including three synthetic fixtures and a separate genuine
four-record NYC 311 sample. Its historical artifacts and results are preserved.

Step 1.4 remains accepted. Step 1.5 passed actual automated Databricks verification
on 29 December 2026; see [its acceptance record](docs/step15_automated_verification.md).
Historical artifacts and verification evidence remain unchanged. Broader ingestion, advanced CDC, production orchestration and dashboards remain
later work. See [the integrated batch/Bronze contracts](docs/bronze_milestone.md).

## Getting Started

Requires Python **3.11+**; development verification uses Python **3.12**.
Run from the repository root in Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".\packages\lakehouse_framework[dev]"
.\.venv\Scripts\python.exe -m pytest -c packages/lakehouse_framework/pyproject.toml packages/lakehouse_framework/tests
.\.venv\Scripts\python.exe -m ruff check packages/lakehouse_framework
$milestoneBuildId = [guid]::NewGuid().ToString('N').Substring(0,8)
.\.venv\Scripts\python.exe -m build --wheel --outdir "packages/lakehouse_framework/dist/milestone-0.2.0.dev7-$milestoneBuildId" packages/lakehouse_framework
```

The base package has **no third-party runtime dependencies**. Spark is injected by
Databricks. Optional local Spark integration tests use an isolated `[spark-test]`
environment with a compatible Java runtime; pure Python unit tests need no Spark.
YAML configuration uses the optional `[yaml]` extra (`PyYAML>=6.0.2,<7`); JSON and
in-memory configuration require only the base wheel. Development extras include YAML.

- [Foundation architecture, API contracts and final structure](docs/framework_foundation.md)
- [Local setup, testing, linting and clean wheel verification](docs/local_development_setup.md)
- [Databricks wheel installation and manual notebook verification](docs/databricks_framework_setup.md)
- [Databricks execution evidence and Step 1.4 acceptance status](docs/databricks_verification_record.md)
- [Configuration framework contracts, examples and Step 1.5 verification](docs/configuration_framework.md)
- [Foundation/profiling milestone APIs, setup, versioning and verification](docs/foundation_profiling_milestone.md)
- [Integrated batch ingestion and Bronze contracts](docs/bronze_milestone.md)
- [Actual Bronze runtime results, tables and artifact evidence](docs/bronze_runtime_verification.md)
- [Reusable development deployment automation](deployment/README.md)

## Objectives

- Build independently reusable Data Engineering components.
- Support structured, semi-structured and unstructured data.
- Implement Medallion Architecture.
- Support incremental data processing.
- Implement configurable data quality rules.
- Enable pipeline monitoring and auditing.
- Generate business-ready analytical datasets.

## Technology Stack

- Databricks
- Python
- PySpark
- Apache Spark
- Spark SQL
- Delta Lake
- Unity Catalog
- Databricks Auto Loader
- Lakeflow Jobs
- Databricks AI/BI Dashboards
- Declarative Automation Bundles
- GitHub

## Architecture

The intended processing flow is:

```mermaid
flowchart LR
    Sources[Data Sources] --> Acquisition[Data Acquisition]
    Acquisition --> Landing[Landing Storage]
    Landing --> Bronze[Bronze Layer]
    Bronze --> Quality[Data Quality]
    Quality --> Silver[Silver Layer]
    Silver --> Gold[Gold Layer]
    Gold --> BI[Business Intelligence]
```

## Repository Structure

| Directory | Responsibility |
|-----------|----------------|
| packages | Reusable Python framework |
| projects | Business-specific implementation |
| notebooks | Execution and demonstrations |
| resources | Jobs and deployment definitions |
| tests | Integration and end-to-end testing |
| docs | Technical documentation |

The framework's `common`, `config`, `monitoring`, file discovery in `ingestion`, and
`profiling` packages are implemented locally. Documents, geospatial, quality and
transformations remain placeholders. The initial reusable batch file engine and
Smart City Bronze demonstration are implemented; broader ingestion and processing
layers remain planned. Project-owned templates are under `projects/smart_city/configs/`;
small invented fixtures are under `projects/smart_city/fixtures/`.
Notebooks use `execution/`, `exploration/`, `setup/` and `demos/`; package unit tests
are under `packages/lakehouse_framework/tests/`. Root `tests/` contains real Spark integration checks; Databricks end-to-end
acceptance is captured by the deployment notebooks and runtime receipts. `resources/` is reserved for deployment.

## Planned Reusable Components

1. File Ingestion Engine
2. REST API Ingestion Engine
3. File Discovery Engine
4. Schema Management Engine
5. Data Quality Engine
6. Transformation Library
7. Incremental Load Engine
8. SCD Type 2 Engine
9. Document Processing Engine
10. Geospatial Processing Engine
11. Audit and Logging Engine
12. Quarantine and Replay Engine
13. Data Profiling Engine
14. Monitoring Framework
15. Deployment Framework

## Development Principles

- Configuration-driven execution
- Separation of business and engineering logic
- Independent component execution
- Reusable Python packages
- Automated testing
- Incremental and repeatable processing
- Secure credential management

## Development Status

- [x] Phase 0 - Environment setup
- [x] Phase 1 - Framework foundation, including actual Delta registry/audit controls
- [x] Phase 2 - Native file discovery, CSV/JSON/Parquet schema inspection and persisted profiling
- [ ] Phase 3 - Partial: reusable tracked batch files and bounded GET acquisition; broader ingestion remains
- [ ] Phase 4 - Partial: genuine 311/taxi/zone development Bronze pipelines; broader source coverage remains
- [x] Phase 5 - Scoped native quality rules, Delta metrics and managed JSON-scalar quarantine remediation
- [ ] Phase 6 - Partial: quality-gated checkpointed Silver, SCD 1/2 and reference enrichment; CDC/history repair remain
- [ ] Phase 7 - Document processing
- [ ] Phase 8 - Partial: initial dimensions, facts and six sample-specific analytical marts
- [ ] Phase 9 - Broader orchestration; initial unscheduled development jobs and result collection delivered
- [ ] Phase 10 - Analytics and dashboards
- [ ] Phase 11 - Performance optimization
- [ ] Phase 12 - Broader testing/deployment; initial local-to-Serverless automation delivered
- [ ] Phase 13 - Advanced analytics and AI

| Foundation/delivery | Status |
| --- | --- |
| Steps 1.1-1.3 | Completed according to the project owner's milestone record |
| Step 1.4 - Reusable Python foundation | Completed on 24 December 2026; historical owner-confirmed acceptance preserved |
| Step 1.5 - Configuration management | Completed; actual automated Databricks acceptance passed on 29 December 2026 |
| Remaining Phase 1 - Logging, context, audit, registry and Delta controls | Completed; actual registry/audit persistence and successful/failed lifecycle records verified |
| Phase 2 - Discovery, schema inspection and profiling | Completed for requested native Volume CSV/JSON/Parquet scope; profiles/inventories persisted to Delta |
| Initial Phase 3 - Reusable batch file ingestion | Delivered; append and create-only behavior, metadata and controlled failures verified |
| Initial Phase 4 - First Bronze pipeline | Delivered; four datasets processed twice, including a genuine NYC 311 sample; source/destination counts verified |
| Incremental ingestion milestone | Delivered and Databricks-verified: file ledger, repeat suppression, explicit replay/recovery, count reconciliation and initial JSON Lines quarantine; 16 dedicated Delta tables |

The earlier consolidated Bronze artifact is `0.2.0.dev3`, with 34 verified modules, 14
checksummed uploaded files and actual Serverless acceptance. Each main source has
four rows; append produced four then eight Bronze rows. Nine successful and three
controlled failed executions produced 24 audit lifecycle events. That earlier artifact has no
exactly-once or file-deduplication guarantee.

[Successful runtime record and all created tables](docs/bronze_runtime_verification.md)
contains the actual job/run link, schemas, profiles, tests and checksum. The
`0.2.0.dev2` attempt exposed a Serverless writer-alias incompatibility; it was
retained and corrected in the newly versioned final artifact. Historical Step 1.4
and Step 1.5 evidence remains unchanged.

Processed-file tracking, replay/recovery, count reconciliation and initial JSON
Lines quarantine are now delivered and Databricks-verified in `0.2.0.dev4`. The
unchanged-file repeat added zero rows; explicit changed-version and replay policies
appended intentionally. One controlled partial-write mismatch remains blocked for
investigation. The subsequent quality/Silver milestone implements the scoped Phase 5
contracts and initial Phase 6 pipelines; see the current status below. Broader
Phase 3/4 ingestion, production REST, streaming, Auto Loader, schema evolution,
full CDC, historical SCD repair and production schedules remain future scope.
No production readiness or completion of full Phase 3/4/6 is claimed.


## Quality and initial Silver delivery

The preceding accepted quality/Silver framework is `0.2.0.dev6`, built from committed
source with a complete 52-module inventory. It adds configurable native Spark
quality rules, typed configuration, Delta metrics, managed quarantine with
validated correction/replay, reusable transformations and deterministic Silver
MERGE. The original ingestion, profiling, audit and registry components are reused.

Three dataset-owned pipelines distinguish synthetic taxi and synthetic 311 from
the previously verified genuine four-row NYC 311 sample. Repeated unchanged input
preserves Silver identities; newer source records update by an explicit policy.
Warnings, rejected records, duplicates and held FAIL batches have separate counts.
Historical evidence and artifacts remain unchanged.

- [Quality rules, metrics and quarantine lifecycle](docs/data_quality_framework.md)
- [Transformation contracts](docs/transformation_framework.md)
- [Silver identity, update policy and operational limitations](docs/silver_pipeline.md)
- [Actual runtime report, artifacts, test results and Git delivery](docs/quality_silver_runtime_verification.md)

Phase 5 is complete for the documented serialized-writer, canonical JSON-scalar
remediation scope. The dev6 record remains historical. The next milestone adds
completed-attempt Silver checkpoints, conservative operation finalization recovery,
SCD 1/2 and initial Gold models while preserving those safeguards. Phase 6 remains
partial: full CDC, entity deletes and retroactive SCD history repair are pending.
Uncertain multi-table outcomes remain blocked. No distributed lock, cross-table
transaction, exactly-once guarantee or production readiness is claimed.
