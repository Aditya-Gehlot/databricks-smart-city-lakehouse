# Reusable Python framework foundation

Current development extends this foundation at `0.2.0.dev3`; see the
[grouped foundation/profiling milestone](foundation_profiling_milestone.md).
The Step 1.4 contracts and historical acceptance below remain unchanged.

Step 1.3 corrects repository naming and notebook formats. Step 1.4 implements
the common Python foundation at version `0.1.0`. Phase 1 remains in progress.
Owner-reported Databricks artifact and Spark results are recorded in the
[verification record](databricks_verification_record.md). Step 1.4 was closed on
24 December 2026 after the owner confirmed all remaining notebook acceptance checks.
Step 1.5 configuration management is implemented and verified locally and awaits
its own Databricks runtime acceptance; see [configuration_framework.md](configuration_framework.md).

## Architecture and responsibility

The framework is a generic library. It contains no business dataset names,
workspace users, catalog settings, cloud accounts, local machine paths or secrets.
Business configuration and processing will live under `projects/smart_city/`.

```mermaid
flowchart TD
    Project[projects/smart_city: future business pipelines] --> API[common public API]
    Demo[Databricks demonstration notebooks] --> API
    API --> Context[ExecutionContext]
    Context --> Helpers[Helpers]
    Context --> Validators[Validators]
    Helpers --> Validators
    Validators --> Constants[Constants and exceptions]
    Helpers --> Masking[Private diagnostic masking]
    Constants --> Masking
    Wheel[Installable pure-Python wheel] -. packages .-> API
```

There are no third-party runtime dependencies. Importing any package creates no
Spark session, connection, table or pipeline and reads no application configuration.
Importable modules are also usable independently in Databricks notebook components;
this step adds no CLI, job entry point, ingestion engine or persistence layer.
Databricks owns distributed processing, storage, orchestration and analytics.
Step 1.5 adds an optional PyYAML extra for explicit YAML loading. JSON and mapping
configuration remain dependency-free; configuration loading performs local file I/O
only when explicitly called, never during import.

## Final source structure

`.gitkeep` denotes an intentionally empty directory; generated environments,
caches, build output, egg metadata and coverage files are omitted below.

```text
.
|-- .gitignore
|-- README.md
|-- docs/
|   |-- configuration_framework.md
|   |-- framework_foundation.md
|   |-- local_development_setup.md
|   |-- databricks_framework_setup.md
|   `-- databricks_verification_record.md
|-- notebooks/
|   |-- demos/
|   |   |-- git_connection_test.py
|   |   |-- framework_import_test.py
|   |   `-- configuration_framework_test.py
|   |-- execution/.gitkeep
|   |-- exploration/.gitkeep
|   `-- setup/.gitkeep
|-- packages/lakehouse_framework/
|   |-- README.md
|   |-- pyproject.toml
|   |-- scripts/verify_wheel.py
|   |-- src/lakehouse_framework/
|   |   |-- __init__.py
|   |   |-- common/
|   |   |   |-- __init__.py
|   |   |   |-- _diagnostics.py
|   |   |   |-- constants.py
|   |   |   |-- exceptions.py
|   |   |   |-- validators.py
|   |   |   |-- helpers.py
|   |   |   `-- execution_context.py
|   |   |-- config/
|   |   |   |-- __init__.py
|   |   |   |-- _values.py
|   |   |   |-- loader.py
|   |   |   |-- merger.py
|   |   |   |-- models.py
|   |   |   |-- validator.py
|   |   |   |-- environment.py
|   |   |   |-- secret_reference.py
|   |   |   `-- manager.py
|   |   |-- documents/__init__.py
|   |   |-- geospatial/__init__.py
|   |   |-- ingestion/__init__.py
|   |   |-- monitoring/__init__.py
|   |   |-- profiling/__init__.py
|   |   |-- quality/__init__.py
|   |   `-- transformations/__init__.py
|   `-- tests/
|       |-- test_exceptions.py
|       |-- test_constants.py
|       |-- test_validators.py
|       |-- test_helpers.py
|       |-- test_execution_context.py
|       |-- test_package_imports.py
|       |-- test_review_regressions.py
|       |-- test_final_review_regressions.py
|       |-- test_config_loader.py
|       |-- test_config_models.py
|       |-- test_config_manager.py
|       `-- test_wheel_verification.py
|-- projects/smart_city/
|   |-- bronze/.gitkeep
|   |-- silver/.gitkeep
|   |-- gold/.gitkeep
|   |-- configs/ (base, environment and dataset templates; see configuration guide)
|   |-- dashboards/.gitkeep
|   `-- tests/.gitkeep
|-- resources/.gitkeep
`-- tests/.gitkeep
```

## Package and runtime contract

- Distribution: `lakehouse-framework`; import: `lakehouse_framework`.
- Version comes only from `lakehouse_framework.__version__`; setuptools reads it
  through dynamic project metadata. No duplicate version constant is maintained.
- `src` discovery includes only `lakehouse_framework*` packages, with package data
  disabled. The wheel contains source modules and distribution metadata.
- Python `>=3.11` enables standard-library `StrEnum` and `datetime.UTC` and supports
  the intended modern Serverless environments. Python 3.10 is intentionally excluded.
- Editable installation is for local development; a built wheel is preferred for
  Databricks. The optional `dev` extra supplies pytest, pytest-cov, build and Ruff.
- Current local execution is tested on Python 3.12.10; declaring `>=3.11` is not a
  claim that every supported Python minor or Databricks runtime has been tested.
  The project owner's manual run used Python 3.11.10; its supplied evidence and
  subsequent acceptance confirmations are recorded separately.

## Components and independent usage

| Component | Responsibility | Independent reuse |
|---|---|---|
| `exceptions` | Common base and typed failure categories | Catch framework failures in any caller without Spark |
| `constants` | String enum vocabulary | Share status/format/action labels in JSON or configuration |
| `validators` | Pure input and syntax checks | Validate a component's inputs before any I/O |
| `helpers` | IDs, UTC time, naming, JSON and diagnostic masking | Import a single helper for a small script or pipeline |
| `execution_context` | Run identity and safe metadata | Pass execution information between independent components |
| `_diagnostics` | Internal shared masking implementation | Internal only; use the public helper |

Exceptions are `LakehouseFrameworkError`, `ConfigurationError`, `ValidationError`,
`IngestionError`, `TransformationError`, `DataQualityError`, `StorageError` and
`MonitoringError`. All categories inherit directly from the framework base.
Errors retain ordinary Python exception chaining. `error_code`, `component` and
masked `context` are optional; diagnostic context is excluded from exception text.

```python
from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError
from lakehouse_framework.common.validators import validate_file_format

try:
    validate_file_format("unsupported")
except ValidationError as cause:
    raise ConfigurationError(
        "Source format configuration is invalid",
        error_code="SOURCE_FORMAT_INVALID",
        component="source_setup",
        context={"source_type": "file"},
    ) from cause
```

The enum vocabulary includes file formats (`csv`, `json`, `parquet`, `xml`, `text`,
`binary`, `pdf`), execution states, quality actions, write intentions, logical
data layers and `dev`/`test`/`prod` environments. These are framework concepts:
`merge` needs an upsert implementation, `pdf` requires extraction, and `binary`
is not Spark's `binaryFile` reader name. A format validator does not prove an
ingestion engine exists or that Auto Loader accepts that label.

### Validator contracts

Every validator returns the original input on success and raises `ValidationError`
on failure. There is no implicit trimming, lowercasing or type conversion.

| Function | Accepted / rejected behavior |
|---|---|
| `validate_required` | Rejects only `None`; permits false, zero and empty containers |
| `validate_non_empty_string` | Requires a string with non-whitespace content; preserves surrounding whitespace |
| `validate_allowed_value` | Requires membership in a non-string collection using Python equality |
| `validate_required_keys` | Requires a mapping with the requested non-empty string keys; their values may be `None` |
| `validate_file_format` | Accepts lowercase enum values/members; rejects `CSV`, `.csv`, aliases and unsupported formats |
| `validate_positive_integer` | Requires an integer greater than zero; rejects booleans, floats and numeric strings |
| `validate_non_negative_integer` | Same numeric contract, but allows zero |
| `validate_table_identifier` | Requires three dot-separated ASCII names, each `[A-Za-z_][A-Za-z0-9_]*` |
| `validate_source_path` | Checks documented path syntax only, without accessing the source |
| `validate_environment` | Accepts exact `dev`, `test`, `prod` values or enum members |

The table-name subset intentionally excludes quoted names, punctuation, spaces
and Unicode identifiers supported by broader SQL grammars. It checks neither
existence nor permissions. Consumers should quote each validated component when
constructing actual SQL, including names that may be reserved words.

Supported paths include:

```text
/Volumes/catalog/schema/volume/data.csv
dbfs:/Volumes/catalog/schema/volume/data.csv
s3://bucket/path/file.csv
s3a://bucket
gs://bucket/path
abfss://container@account.dfs.core.windows.net/path
wasbs://container@account.blob.core.windows.net/path
file:///tmp/data.csv
/tmp/data.csv
relative/data.csv
../data.csv
C:\data\file.csv
\\server\share\file.csv
```

`abfs` and `wasb` are also recognized as syntax. This does not imply those storage
backends are accessible in a given Databricks environment. Cloud roots are valid.
For `file://`, only empty authority or `localhost` is supported. HTTP, FTP, DBFS
root paths, query strings, fragments, credentials in authorities, wildcard patterns,
controls, surrounding whitespace and drive-relative Windows paths are rejected.
Volume paths require forward slashes. Catalog, schema and volume names are each
1â€“255 characters and cannot contain periods, ASCII spaces, slashes or ASCII
controls (including DEL), following the
[Databricks object naming rules](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-names).
Hyphenated and Unicode object names are allowed. These checks apply only to the
three object segments; nested directories may contain spaces and filenames may
contain multiple periods. Both `/Volumes/` and `dbfs:/Volumes/` forms are supported.
Shared path restrictions below intentionally exclude some otherwise valid UC names;
this is a supported path subset, not the restrictive SQL table identifier grammar.

The no-glob policy reserves every occurrence of `*`, `?`, `[`, `]`, `{`, `}`,
including unmatched characters, ranges, negated classes and brace alternatives.
Backslashes do not escape these characters; literal filenames containing them are
outside the supported subset. URI percent-encodings of these characters are also
rejected after one decoding pass; repeated encoding is not interpreted by this
syntax validator. A downstream consumer must not repeatedly decode a validated path.
Ordinary commas and parentheses remain valid. Windows backslashes remain path
separators, and local percent characters remain literal. This explicit subset avoids
backend-dependent escape interpretation. See
[Hadoop glob syntax](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/fs/FileSystem.html#globStatus-org.apache.hadoop.fs.Path-).
Azure `container@account` authorities represent storage addressing, not user login.
Relative `..` is allowed: this is not a path containment or authorization check.

### Helper contracts

```python
from lakehouse_framework.common import (
    build_table_name,
    generate_run_id,
    normalize_column_names,
    utc_now,
)

run_id = generate_run_id()
columns = normalize_column_names(["Record ID", "HTTPResponseCode"])
table = build_table_name("example_catalog", "example_schema", "example_table")
started = utc_now()
```

- Run IDs and batch IDs are independently generated UUID4 strings.
- `utc_now()` is aware UTC. `format_timestamp()` converts aware timestamps to UTC
  with six fractional digits and `Z`; naive timestamps fail.
- Column normalization handles camelCase/acronyms, strips decomposable accents,
  collapses punctuation to underscores, lowercases and prefixes digit-leading
  names with `col_`. Names without remaining ASCII letters/digits fail. The
  multiple-column function preserves order and rejects every collision, including
  repeated identical inputs. An empty sequence returns an empty list.
- `get_file_extension()` returns the last lowercase suffix without the dot;
  `file.csv.gz` gives `gz` and `.env` gives `""`. It accepts strings and `PurePath`
  objects, including concrete `Path` objects, without filesystem access.
  Explicit pathlib objects retain their flavor: POSIX backslashes are literal
  filename characters, while Windows backslashes separate components. For example,
  `PurePosixPath(r"/tmp/archive.csv\part")` gives `r"csv\part"`.
  Their suffixes are lowercased with leading dots removed; they are not URI-decoded.
  Pathlib has already normalized trailing separators, so a path object constructed
  from `folder.csv/` yields `csv`; its original trailing slash cannot be recovered.
  String inputs instead treat both slash styles as separators, including ambiguous
  relative paths such as `folder\file.csv`, and return `""` when ending in either
  separator. Pass `PurePosixPath` when a backslash must remain literal. Supported
  `://` URI strings decode path escapes; `/Volumes/` and `dbfs:/Volumes/` retain
  their existing path handling. All inputs still undergo source syntax validation.
- `build_table_name()` validates each part and the combined three-part name.
- `to_json_serializable()` supports JSON primitives, finite floats, enums, aware
  datetimes, dates, finite decimals (strings preserving precision), UUIDs, paths,
  string-key mappings, lists and tuples. It rejects cycles, bytes, sets,
  non-string keys, non-finite numbers, naive times and arbitrary objects.
  This function converts values; it does not redact them.
- `mask_sensitive_values()` copies mappings/lists/tuples, recursively unwraps Enum
  payloads (including ordinary string Enums), and masks sensitive-key
  values recursively. Matching ignores key case and punctuation. It covers
  passwords, tokens, secrets, credentials, authorization, API/access/account/private
  keys, connection strings, cookies, signatures and common abbreviations. It may
  over-mask matching business keys. Cycles become `[CIRCULAR]`; other leaves remain.
  Sensitive-key values are replaced before inspecting or serializing their contents,
  including opaque bytes. Inputs are not mutated. Exception diagnostic context uses
  the same traversal and key detection, including nested Enum payloads.

Masking is key-based, not content inspection. Do not put secrets in field labels,
names/IDs, dictionary keys, free text, paths or innocuously named metadata fields.
Exception messages and chained external errors also remain the caller's
responsibility. Never log a raw context's `metadata` or `__dict__`; use `to_dict()`.

### ExecutionContext

```python
import json

from lakehouse_framework.common import ExecutionContext

context = ExecutionContext(
    pipeline_name="example_pipeline",
    component_name="input_validation",
    source_name="example_source",
    environment="dev",
    metadata={"record_count": 2, "connection": {"api_token": "demo-placeholder"}},
)
print(json.dumps(context.to_dict(), indent=2))

retry = ExecutionContext(
    pipeline_name=context.pipeline_name,
    component_name=context.component_name,
    run_id=context.run_id,
    batch_id=context.batch_id,
)
```

Pipeline/component names are required. Environment defaults to `dev`; source name
is optional. Omitted IDs are generated; explicitly supplied non-empty IDs are
preserved without requiring UUID syntax. Explicit `None` IDs are rejected.
Start time defaults to UTC now, and supplied aware times are converted to UTC.
Metadata uses a safe default factory and an owned snapshot at construction. Supported
string-key mappings, including read-only mapping proxies, become plain dictionaries;
Enum members become independently copied values. Lists and tuples retain their
container types, and typed leaves (aware datetimes, dates, finite Decimals, UUIDs,
paths and JSON primitives) remain typed until serialization. Caller mutations to
supported containers or mutable Enum payloads cannot change the snapshot. Multiple
contexts remain independent, including concurrent construction from stable input.
Callers must not mutate input concurrently while its snapshot is being constructed.

Retained `metadata` is unmasked application data and is excluded from context repr.
`to_json_serializable(context.metadata)` converts supported types but does not mask.
`context.to_dict()` returns detached, masked, JSON-compatible diagnostics. Opaque
values directly beneath sensitive keys (including bytes/bytearrays) are accepted
when they obey Python's deepcopy protocol; uncopyable values raise `ValidationError`
without including payload details. Any ordinary `Exception` raised during the
snapshot operation is normalized to the stable message
`metadata contains a value that cannot be independently copied.` Original exception
details are suppressed in normal traceback rendering (`raise ... from None`);
Python still retains the original exception for explicit `__context__` inspection.
`KeyboardInterrupt`, `SystemExit` and `GeneratorExit` propagate unchanged. This
boundary covers only snapshot creation, not preceding validation or other operations.
Custom objects are responsible for correct copy
semantics. Unsupported non-sensitive values fail JSON validation. Existing container
cycles can be retained in context snapshots and become `[CIRCULAR]` in diagnostics;
direct JSON conversion rejects cycles. These guarantees do not detect arbitrary
secrets embedded in unstructured strings or objects under unrelated key names.
The dataclass is mutable for future metadata additions; callers should preserve
validated field contracts after construction. No logging/audit storage is created.

## How the Smart City implementation will consume the foundation

Future code under `projects/smart_city/` will import the installed framework,
validate its own source/configuration values, create a context for each execution,
and pass that context to ingestion, quality and transformation components. That
project will own dataset fields, table/catalog names and business rules. The
framework will receive those values as parameters rather than importing the project.

This dependency direction also allows banking, healthcare or other projects to
reuse the same wheel independently. No Smart City business code is added here.

## Next steps

1. Preserve the completed Step 1.4 verification record, approved artifact identity
   and owner-confirmed runtime evidence for future regression comparisons.
2. Complete manual Databricks acceptance for the locally implemented Step 1.5
   configuration framework and its project-owned examples.
3. Add logging/audit contracts, then source discovery and profiling.
4. Implement ingestion, quality and transformations before business pipelines.
5. Add orchestration, bundles, integration tests and dashboards in later phases.

Persistence, control tables, ingestion engines, PDF/geospatial
processing, Lakeflow Jobs, bundles, CI/CD and production ingestion remain out of scope.
