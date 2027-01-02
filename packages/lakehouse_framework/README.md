# Lakehouse Framework

A reusable, Spark-independent Python foundation for Databricks components.
Requires Python 3.11 or newer and has no third-party runtime dependencies.
The version is defined only in `src/lakehouse_framework/__init__.py`.

Implemented: exceptions, string enums, syntax validators, IDs, UTC timestamps,
column normalization, safe diagnostics, JSON conversion, execution context and
configuration loading, merging, models, environment selection and validation.
The preceding `0.2.0.dev3` milestone additionally implements structured logging, audit
lifecycle records, a configuration-backed registry, optional injected-Spark Delta
adapters, native file discovery, Spark schema inspection and aggregate profiling.
The initial reusable batch file engine and Delta profile persistence are implemented.
CSV/JSON/Parquet Bronze ingestion passed actual Serverless acceptance, including
repeat append and controlled failures. The quality/transformation engines and initial Silver pipeline are now implemented;
REST, streaming and broader ingestion remain future work.
See [the integrated milestone](../../docs/bronze_milestone.md) and
[actual runtime record](../../docs/bronze_runtime_verification.md).

Metadata snapshots support read-only mappings and mutable Enum payloads. Diagnostic
masking follows nested Enum values but remains key-based, not free-text scrubbing.
Source validation rejects glob syntax and checks Unity Catalog Volume object names.

`lakehouse_framework.config` works without Spark or a Databricks connection.
JSON and mapping inputs need no additional dependencies. YAML uses the optional
`[yaml]` extra (`PyYAML>=6.0.2,<7`); `[dev]` includes it for the complete test suite.
Configuration references secrets without retrieving them. Step 1.5 passed actual
automated Databricks acceptance; its historical 0.1.0 artifact is preserved.

From this directory:

```powershell
python -m pip install -e ".[dev]"
python -m pytest
python -m ruff check .
$packageBuildId = [guid]::NewGuid().ToString('N').Substring(0,8)
python -m build --wheel --outdir "dist/milestone-0.2.0.dev8-$packageBuildId"
python -I scripts/verify_wheel.py "dist/milestone-0.2.0.dev8-$packageBuildId/lakehouse_framework-0.2.0.dev8-py3-none-any.whl"
```

Use a virtual environment for development. Install the resulting wheel without
the `dev` extra on Databricks. See the repository's `docs/` directory for complete
PowerShell setup, API contracts, examples and Databricks verification steps.
See [configuration framework documentation](../../docs/configuration_framework.md)
for independent Python and Databricks usage.
See [the grouped milestone guide](../../docs/foundation_profiling_milestone.md) for
the new interfaces, synthetic end-to-end notebook, optional Spark tests and Delta
setup. Base imports remain Spark-independent; install `[spark-test]` only in an
isolated local testing environment, never on Databricks Serverless.

Prior `0.2.0.dev4` added opt-in incremental tracking, replay/recovery, count reconciliation and JSON Lines quarantine. Actual Serverless verification passed; see [the contracts](../../docs/incremental_ingestion.md) and [runtime receipt](../../docs/incremental_runtime_verification.md). Existing append behavior remains available.

## Quality and initial Silver milestone

Accepted historical `0.2.0.dev6` contains the reusable native-Spark quality rules, typed configuration,
quality metrics persistence, managed quarantine and validated remediation/replay,
transformation engine and quality-gated Silver MERGE. Execution requires Spark 4+;
base imports and configuration models remain Spark-independent.
See [quality contracts](../../docs/data_quality_framework.md),
[transformations](../../docs/transformation_framework.md),
[Silver semantics](../../docs/silver_pipeline.md) and
[actual acceptance evidence](../../docs/quality_silver_runtime_verification.md).

The artifact is built from an exact committed source inventory in a new directory,
not from an editable working copy. Prior versions and their artifacts remain immutable.
Serialized writers, canonical JSON scalar remediation and explicit reconciliation
blocking are the supported operational scope; there is no distributed lock,
cross-table transaction, automatic uncertainty clearance or exactly-once claim.

## Advanced Silver and initial Gold milestone

`0.2.0.dev8` adds a dependency-free bounded REST landing client, read-only operation
reconciliation with evidenced finalization, completed-Bronze-attempt checkpoints,
native SCD 1/2, unique reference enrichment, dimensions/facts, typed aggregates,
null-safe KPI ratios and ownership-protected Delta model refresh.
See [pipeline contracts](../../docs/advanced_pipeline_contracts.md),
[independent inventory modeling examples](../../docs/scd_modeling.md) and
[project Gold contracts and metric formulas](../../docs/smart_city_gold_model.md).
Generic components contain no NYC field names. Business source contracts and Gold
models remain under `projects/smart_city`, outside this wheel. Development versions
are immutable milestone artifacts: increment the `.devN` version when packaged
contents change after publication; preserve historical paths and checksums.
