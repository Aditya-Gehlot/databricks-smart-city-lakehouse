# Foundation and first profiling milestone

Current status: this initial local milestone has been integrated into the verified
`0.2.0.dev3` batch/Bronze delivery. See [the actual runtime record](bronze_runtime_verification.md).
The following original development notes retain their historical local results.

Development branch: `feature/foundation-discovery-profiling`, based on approved
Step 1.5 commit `9cfb5b51da0e3548b9d31ff7c233eefd4e6d46f2`.
Development version: `0.2.0.dev1`. Actual Databricks acceptance is pending.

## Scope and roadmap

The authoritative roadmap is the root README: Phase 1 is framework foundation;
Phase 2 is source discovery and profiling. It defines no remaining numbered
Phase 1 steps beyond 1.5. This milestone groups the requested logging, audit and
registry foundations with the first CSV/JSON/Parquet discovery/profiling delivery.
It does not introduce ingestion engines, Auto Loader, Medallion transformations,
orchestration, forecasting or production deployment.

Step 1.4 remains accepted. Step 1.5 development remains independently approved,
with runtime acceptance performed separately by the owner. This milestone does
not extend the historical runtime evidence to new code.

## Execution flow and public interfaces

```mermaid
flowchart LR
    Config[ConfigurationLoader and ConfigurationManager] --> Registry[DatasetRegistry]
    Registry --> Selection[Explicit environment and enabled datasets]
    Selection --> Discovery[FileDiscovery]
    Context[ExecutionContext] --> Logging[StructuredLogger]
    Context --> Audit[AuditExecution]
    Discovery --> Read[read_source: injected Spark]
    Read --> Schema[SourceRead.inspect]
    Read --> Profile[profile_dataframe]
    Profile --> Result[ProfileRun and terminal audit record]
    Audit --> Memory[InMemoryAuditSink]
    Audit --> Delta[Optional DeltaAuditSink]
    Registry --> Store[Optional DeltaRegistryStore]
```

`profile_dataset(spark, configuration, context, *, discovery=None, audit_sink=None,
logger=None, options=None, schema=None)` coordinates the real execution, logs
counts rather than source payloads and emits a failed audit event on failure.
The caller selects enabled datasets from the registry and supplies Spark.

| Public interface | Behavior |
|---|---|
| `get_structured_logger(name, context, *, level="INFO", stream=None)` | Named standard Python logger with a JSON handler; no root logger changes |
| `StructuredLogger.log(level, event, *, details=None, error=None)` | Correlation context, nested key masking, exception class only |
| `JsonFormatter` | Also usable on ordinary Python logging handlers; does not render exception text/tracebacks |
| `AuditExecution(context, dataset_name, sink=None)` | `start()`, `complete(processed_records, rejected_records=0)`, `fail(error)` |
| `AuditRecord.to_dict()` | UTC timestamps, duration, consistent counts, safe metadata and run/batch identity |
| `DatasetRegistry` | `register`, `load_and_register`, `get`, `select`; explicit environment and owned DatasetConfig snapshots |
| `FileDiscovery.discover(path, **options)` | File inventory, format, byte size and UTC modification time |
| `FileDiscovery.discover_dataset(configuration, **options)` | Uses a typed file source without Smart City defaults |
| `read_source(spark, source, *, files=None, schema=None)` | CSV/JSON/Parquet DataFrame plus explicit/inferred/strings schema origin |
| `inspect_schema(dataframe, *, mode="provided")` | Column names, types, nullability, metadata and Spark schema JSON |
| `profile_dataframe(dataframe, *, options=None)` | Bounded aggregate profiling, with configurable expensive operations |
| `DeltaAuditSink(spark, table)` | Explicit `setup()` and append-only `write(record)` |
| `DeltaRegistryStore(spark, table)` | Explicit `setup()`, `save(registry, environment=...)`, bounded latest-snapshot `load(...)` |

Registry ownership and ingestion policy information use `DatasetConfig.metadata`;
execution controls remain in `DatasetConfig.execution`. No competing configuration
model exists. Registry save writes owned, unmasked configuration snapshots so they
can be reconstructed; use unresolved secret references, never literal credentials,
and restrict control-table access. Ordinary diagnostics remain masked.

## Independent Python usage

```python
import io
from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.config import ConfigurationManager
from lakehouse_framework.monitoring import (
    AuditExecution, DatasetRegistry, InMemoryAuditSink, get_structured_logger,
)

configuration = ConfigurationManager().load({
    "name": "warehouse_inventory",
    "source": {"type": "file", "path": "/tmp/inventory.csv", "format": "csv"},
    "destination": {"table": "warehouse_test.raw.inventory"},
    "metadata": {"owner": "warehouse_team", "ingestion_policy": {"mode": "batch"}},
}, environment="test")
registry = DatasetRegistry()
registry.register(configuration)
context = ExecutionContext("warehouse", "validation", environment="test")
stream = io.StringIO()
logger = get_structured_logger("warehouse.validation", context, stream=stream)
logger.log("INFO", "configuration_selected", details={"api_token": "synthetic"})
sink = InMemoryAuditSink()
execution = AuditExecution(context, configuration.name, sink)
execution.start()
execution.complete(0)  # Actual count from this application's validation-only operation.
assert len(sink.records) == 2
```

Imports and these pure contracts require neither Spark nor Databricks. Spark is
imported only when the reader/profiler/Delta read operations are invoked; the
framework never creates or stops a Spark session.

## Discovery, schemas and profiling policies

Discovery uses native filesystem I/O for local paths and runtime-accessible
`/Volumes/...` or `/Workspace/...` paths. It does not access cloud URIs, `dbfs:/`
URIs, HTTP, compressed/archive files or external listing APIs. Use a native Volume
path explicitly. Workspace discovery does not imply executor access: Serverless
Spark demonstrations copy fixtures into a Volume before Spark reads them.

Selection supports a case-sensitive relative `pattern`, recursion, supported
format filters and hidden-file inclusion. `.jsonl` maps to JSON. Hidden and Spark
marker names are excluded by default; symlink roots are rejected and child
symlinks are skipped. File inventories are deterministic and bounded by selected
files, scanned entries and directory depth. This is driver-side batch discovery,
not distributed cloud listing or incremental ingestion. Input files must remain
stable during discovery, reading and profiling.

CSV defaults to string columns unless `inferSchema=true` is configured; an explicit
Spark schema takes precedence. JSON uses JSON Lines by default; `multiLine=true`
is available through reader options. CSV/JSON default to FAILFAST. Reader options
are scalar, case-insensitively unique, and cannot override the selected path.
Parquet uses stored schema unless a schema is explicitly supplied.

`ProfileOptions` defaults: approximate distinct (`RSD=0.05`), min/max and numeric
summary enabled, duplicates disabled, maximum 200 selected columns. Exact distinct
and duplicate detection require explicit choices. One aggregate returns only one
metrics row; duplicates add a second action/shuffle. No complete source dataset is
collected. Persist a caller-owned DataFrame when repeated scans justify caching.

Null percentages are 0 on empty datasets. Distinct counts exclude nulls. Floating
NaN/infinity are counted separately and excluded from numeric summaries; numeric
mean/sample deviation use doubles, while Decimal min/max retain decimal precision
in JSON strings. Non-finite resulting summaries become null. Date/timestamp
min/max use Spark string formatting in the session timezone. Complex columns
receive null metrics only; duplicate checks require atomic selected columns.
Output may contain actual min/max values, so apply the appropriate data access
controls or disable those metrics. Streaming DataFrames are not supported.
When columns are selected explicitly, `column_count` describes that profiled
projection; the separate schema inspection retains the complete source schema.

## Databricks setup and integrated demonstration

1. Install the new wheel in a notebook outside the Git folder using standard
   Serverless Environment dependencies. Use the generated artifact's unique
   Volume path, Apply and restart. No local `pyspark` dependency is needed on
   Databricks; do not add the testing extra to Serverless.
2. Clone `notebooks/demos/foundation_profiling_demo.py` into your Workspace.
   Its first cell strictly verifies version, RECORD bytes and all module origins.
3. Set `project_root` to the absolute Workspace Git-folder path containing this
   branch. Set `volume_root` to a writable directory in an existing Volume, such
   as `/Volumes/smartcity_dev/config/framework_artifacts/milestone_demo`.
4. Leave `persist_controls=false` for the first run. Run all cells. The notebook
   loads the committed project JSON configurations, copies labeled synthetic
   taxi/311 fixtures into a new run-ID directory, selects datasets, discovers
   files, reads them with Spark, inspects schemas, profiles and creates audit events.
5. Expect two four-row profiles, one duplicate per dataset, completed audit records,
   correlation IDs and structured log events. Taxi passenger null count is 1;
   311 borough null count is 1 and resolution null count is 2. No real NYC data
   was ingested. A final actual Spark read verifies the retained synthetic Parquet fixture.
6. For Delta acceptance, manually run `notebooks/setup/framework_control_tables.py`
   after reviewing its table names. It creates managed Delta audit/registry tables
   only in the existing schema, using `CREATE TABLE IF NOT EXISTS`. Incompatible
   existing schemas fail on append rather than being evolved or overwritten.
7. Rerun the integrated demo with `persist_controls=true`. Inspect the two registry
   entries and running/terminal audit events, matching the displayed run ID. Each
   registry save appends snapshots; load selects the latest per environment/name
   and collects at most `max_datasets + 1` rows. Audit append is not an exactly-once
   transaction with source processing; callers must handle retries and duplicates.
8. Retain actual environment/Python/Spark versions, wheel SHA-256, installed origin,
   notebook outputs and table evidence. Databricks/Unity Catalog permissions and
   actual Delta persistence remain pending until this manual run succeeds.

Foundation/configuration notebooks on this development branch expect `0.2.0.dev1`.
Use the original approved commit and `0.1.0` artifact for the owner's separate
Step 1.5 verification. Historical acceptance records remain unchanged.

## Versioning, packaging and verification

`src/lakehouse_framework/__init__.py` remains the single authoritative package
version; setuptools reads dynamic metadata from it. Notebook/verifier expectations
are release assertions. Increment the development suffix for each newly published
milestone artifact (`0.2.0.dev2`, ...); use `0.2.0` only after acceptance. Never
replace a published artifact in place. Preserve the approved 0.1.0 wheels and records.

Pure tests use `[dev]`. Optional Spark integration runs in a separate environment:

```powershell
python -m venv .venv-spark
.\.venv-spark\Scripts\python.exe -m pip install -e ".\packages\lakehouse_framework[dev,spark-test]"
.\.venv-spark\Scripts\python.exe -m pytest -c packages/lakehouse_framework/pyproject.toml tests/test_spark_milestone.py
.\.venv-spark\Scripts\python.exe -m coverage run --rcfile=packages/lakehouse_framework/pyproject.toml --branch -m pytest -c packages/lakehouse_framework/pyproject.toml packages/lakehouse_framework/tests tests/test_spark_milestone.py
.\.venv-spark\Scripts\python.exe -m coverage report --rcfile=packages/lakehouse_framework/pyproject.toml
```

Local Spark needs a compatible Java runtime (this milestone attempts Java 17 with
Spark 4.0.x). Unit tests do not require it. On Windows use a short, writable TEMP
directory for optional PySpark builds if MAX_PATH is encountered. No machine-wide
settings or Hadoop executables are installed by this project. Select a compatible
`JAVA_HOME` explicitly if it points to an older Java than the executable on PATH.
The retained Parquet fixture allows reader testing without a local Hadoop writer.

The existing 90% statement/branch coverage policy is retained and expanded to the
whole framework. Run pure tests and real Spark tests with coverage, combine their
data and report the aggregate; measure common/config independently as well. No
coverage exclusions are added. Actual results are recorded below after execution.

Build one consolidated milestone wheel in a unique ignored `dist/milestone-*`
directory. Run `scripts/verify_wheel.py WHEEL --expected-version 0.2.0.dev1` with
source-aware verification, then retain the manifest with inventory/source hashes,
actual wheel checksum and local verification results. An uncommitted development
artifact is identified by its base commit plus exact source hashes, not falsely
described as a committed release.

## Progress and remaining work

Development is implemented for logging, audit contracts, registry control,
optional Delta adapters, discovery, schema inspection and initial profiling.
Databricks execution, Unity Catalog table persistence and owner acceptance are
pending. Phase 1 and Phase 2 are not marked fully accepted.

### Actual local verification — 29 December 2026

| Check | Observed result |
|---|---|
| Approved baseline before implementation | 1,004 passed; common/config statement and branch coverage 100% |
| New pure-Python component cases | 34 passed within the combined run |
| Combined pure/Spark run | 1,049 passed; one timezone-dependent test-fixture assertion failed |
| Corrected UTC-aware fixture | Focused Spark rerun passed; no framework logic change was needed |
| Complete current test inventory | 1,038 pure cases and 12 real Spark cases verified across the run and focused correction |
| Clean installed-wheel Spark suite after correction | 12 passed, zero failures/skips, in 214.63 seconds |
| Common | 333/333 statements; 136/136 branches — 100% |
| Configuration | 357/357 statements; 94/94 branches — 100% |
| Whole framework | 1,248/1,263 statements (98.81%); 399/408 branches (97.79%); combined 98.56% |
| Coverage policy | Existing 90% threshold passed; no custom exclusions introduced |
| Real local Spark | PySpark 4.0.5, Java 17.0.18, Python 3.12.10 on Windows |
| Integrated installed-wheel notebook | Passed against real Spark with local widget values and temporary filesystem paths |
| Integrated outputs | Two four-row synthetic profiles, one duplicate each, four audit events, Parquet read count 4 |
| Fresh base wheel | 32 intended Python modules; source-aware inventory/byte checks, imports and dependency check passed |
| Runtime claims | No Databricks execution or Delta table persistence performed |

The complete notebook's local execution substituted the UI widget provider and
the Volume-only path guard in memory to permit a temporary native path. Its actual
Spark operations and installed-wheel checks were executed. The tracked notebook
retains its Databricks Volume guard. Local Parquet writing requires Windows Hadoop
helpers unavailable here; a genuine retained synthetic Parquet fixture verified
the reader without installing those helpers. PyArrow 23.0.1 was used only to
generate that fixture in the isolated test environment and is not a project dependency.

The consolidated development wheel is:

```text
packages/lakehouse_framework/dist/milestone-0.2.0.dev1-4378e364/lakehouse_framework-0.2.0.dev1-py3-none-any.whl
```

Size: **38,884 bytes**. SHA-256:

```text
6c5b06de143f71cf33c349ac6decbd2041f44ac8c3f671f3ad8e1c60a29f96c3
```

This is an uncommitted development snapshot on the feature branch, based on
`9cfb5b5`, rather than a falsely identified approved release commit. The retained
artifact manifest records individual source hashes. The accompanying demo ZIP
contains only the notebooks, configuration templates, synthetic fixtures and guide,
so it can be uploaded to Workspace before any Git commit/push is approved.

For immediate manual use, import `smart_city_synthetic_demo.zip` into a personal
Workspace folder (outside a Git folder). Upload the wheel and manifest together to:

```text
/Volumes/smartcity_dev/config/framework_artifacts/wheels/milestone-0.2.0.dev1-4378e364/
```

In the imported demonstration, select standard Serverless and add the wheel's
absolute Volume path in Environment dependencies, Apply and restart Python. Use
the imported bundle root as `project_root`. Keep `persist_controls=false` until
the optional table-setup notebook has actually run. Before the demo, use this cell
to compare the uploaded artifact and every installed module with the manifest:

```python
import hashlib
import importlib.metadata
import json
from pathlib import Path
from zipfile import ZipFile

directory = Path("/Volumes/smartcity_dev/config/framework_artifacts/wheels/milestone-0.2.0.dev1-4378e364")
manifest = json.loads((directory / "artifact_manifest.json").read_text())
wheel = directory / manifest["wheel"]["filename"]
expected_sha = "6c5b06de143f71cf33c349ac6decbd2041f44ac8c3f671f3ad8e1c60a29f96c3"
assert hashlib.sha256(wheel.read_bytes()).hexdigest() == expected_sha
distribution = importlib.metadata.distribution("lakehouse-framework")
assert distribution.version == "0.2.0.dev1"
with ZipFile(wheel) as archive:
    expected = set(manifest["expected_modules"])
    assert len(expected) == 32
    installed = {str(p).replace("\\", "/") for p in distribution.files or () if str(p).endswith(".py")}
    assert installed == expected
    assert {name for name in archive.namelist() if name.endswith(".py")} == expected
    for name in expected:
        content = archive.read(name)
        assert hashlib.sha256(content).hexdigest() == manifest["source_sha256"][name]
        assert Path(distribution.locate_file(name)).read_bytes() == content
print("Uploaded wheel checksum and all 32 installed source modules match.")
```

See the official [Serverless dependency workflow](https://docs.databricks.com/aws/en/compute/serverless/dependencies)
and [Workspace file import behavior](https://docs.databricks.com/aws/en/files/workspace-basics).
The integrated notebook additionally verifies actual import origins and RECORD hashes.

- [x] Remaining Phase 1 development: logging, audit, registry and Delta adapters.
- [x] Initial Phase 2 development: discovery, reading, schema inspection and profiling.
- [x] Independent pure-Python reuse and real local Spark functional checks.
- [x] Integrated synthetic demonstration and source-aware development wheel.
- [ ] Owner's separate Step 1.5 runtime acceptance for the approved 0.1.0 artifact.
- [ ] New milestone standard Serverless and Unity Catalog Volume acceptance.
- [ ] Actual Delta audit/registry setup, persistence and readback acceptance.
- [ ] Full Phase 1/Phase 2 acceptance; subsequent ingestion work remains planned.

Next milestone: configuration-driven file ingestion into Bronze, with explicit
incremental/retry/idempotency behavior and quality/quarantine contracts. Production
Auto Loader, APIs, orchestration and Medallion completion remain later roadmap work.
