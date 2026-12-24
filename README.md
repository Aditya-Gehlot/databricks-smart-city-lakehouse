# Smart City Intelligence Lakehouse

## Project Overview

A Databricks-based Data Engineering project under development, with a reusable
Python framework and a separate Smart City implementation. The planned platform
will process transportation, public service, weather, demographic and geographical
data to produce city-level insights.

**Implemented:** Step 1.3 repository corrections and Step 1.4 reusable Python
foundation, version `0.1.0`. This includes packaging, exceptions, constants,
validators, helpers, execution context, unit tests and demonstration notebooks.
Data ingestion, distributed transformations, storage, jobs and dashboards remain
future work. The project owner reported successful artifact verification and both
Spark demonstrations on Databricks Free Edition Serverless on 24 December 2026.
Step 1.4 was closed on 24 December 2026 after the owner confirmed all remaining
notebook acceptance checks. Phase 1 remains in progress.
Step 1.5 configuration management is implemented and verified locally; its new
Databricks notebook and YAML installation still require manual runtime acceptance.
The Step 1.4 review fixes cover nested metadata masking and ownership, glob and
Volume-name validation, and fresh wheel verification with source-content checks.

## Getting Started

Requires Python **3.11+**; development verification uses Python **3.12**.
Run from the repository root in Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".\packages\lakehouse_framework[dev]"
.\.venv\Scripts\python.exe -m pytest -c packages/lakehouse_framework/pyproject.toml packages/lakehouse_framework/tests --cov=lakehouse_framework.common --cov=lakehouse_framework.config --cov-config=packages/lakehouse_framework/pyproject.toml --cov-branch --cov-report=term-missing
.\.venv\Scripts\python.exe -m ruff check packages/lakehouse_framework
.\.venv\Scripts\python.exe -m build --wheel packages/lakehouse_framework
```

The base package has **no third-party runtime dependencies**. Do not install
PySpark locally for this step. All distributed data processing remains on Databricks.
YAML configuration uses the optional `[yaml]` extra (`PyYAML>=6.0.2,<7`); JSON and
in-memory configuration require only the base wheel. Development extras include YAML.

- [Foundation architecture, API contracts and final structure](docs/framework_foundation.md)
- [Local setup, testing, linting and clean wheel verification](docs/local_development_setup.md)
- [Databricks wheel installation and manual notebook verification](docs/databricks_framework_setup.md)
- [Databricks execution evidence and Step 1.4 acceptance status](docs/databricks_verification_record.md)
- [Configuration framework contracts, examples and Step 1.5 verification](docs/configuration_framework.md)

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

The framework's `common` and `config` packages are implemented locally. The other
seven framework subpackages and Smart City processing-layer directories remain
placeholders. Project-owned templates are under `projects/smart_city/configs/`.
Notebooks use `execution/`, `exploration/`, `setup/` and `demos/`; package unit tests
are under `packages/lakehouse_framework/tests/`. Root `tests/` is reserved for
future integration and end-to-end tests. `resources/` is reserved for deployment.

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
- [ ] Phase 1 - Framework foundation
- [ ] Phase 2 - Source discovery and profiling
- [ ] Phase 3 - Ingestion framework
- [ ] Phase 4 - Bronze layer
- [ ] Phase 5 - Data quality framework
- [ ] Phase 6 - Silver transformations
- [ ] Phase 7 - Document processing
- [ ] Phase 8 - Gold modeling
- [ ] Phase 9 - Orchestration
- [ ] Phase 10 - Analytics and dashboards
- [ ] Phase 11 - Performance optimization
- [ ] Phase 12 - Testing and deployment
- [ ] Phase 13 - Advanced analytics and AI

| Phase 1 step | Status |
|---|---|
| Step 1.1 | Completed |
| Step 1.2 | Completed |
| Step 1.3 — Repository corrections | Completed |
| Step 1.4 — Reusable Python foundation | Completed — 24 December 2026; local review and owner-confirmed Databricks acceptance passed |
| Step 1.5 — Configuration Management Framework | Implemented and verified locally; pending Databricks runtime verification |

The completed status of Steps 1.1–1.3 follows the project owner's milestone record.
See the [Step 1.4 acceptance checklist](docs/databricks_verification_record.md#step-14-acceptance-checklist)
for the completed checks and evidence provenance. Phase 1 remains in progress;
Phases 2–13 remain planned. Configuration runtime acceptance and future logging/audit
work are still outstanding.
