# Reusable Configuration Management Framework — Step 1.5

Version `0.1.0`. Implemented and tested locally; the new configuration notebook has
not been executed on Databricks. **Step 1.5 acceptance remains pending manual
Databricks verification.** Step 1.4's closed verification record applies to its
earlier wheel, not to this same-version extension.

## Architecture and decisions

```mermaid
flowchart LR
    Application[Notebook or independent application] --> Manager[ConfigurationManager]
    Manager --> Selection[Explicit environment selection]
    Manager --> Loader[ConfigurationLoader]
    Manager --> Merge[merge_configurations]
    Manager --> Validate[validate_configuration]
    Validate --> Models[Typed configuration models]
    Models --> Common[Common validators and diagnostic masking]
    Loader --> YAML[Optional lazy PyYAML import]
```

The `config` package depends only on the common foundation and the standard
library, unless YAML is requested. Loading, merging and validation are independently
usable. The manager has no configuration cache, global environment or project
imports. It reads sources per call and returns an owned validated dataset model.

Dataclasses provide explicit contracts without introducing a mandatory model
framework dependency. Their representations omit values. Instances own nested
configuration data; direct dataset construction also detaches supplied nested models.
Field reassignment is frozen, but owned option/parameter dictionaries remain mutable.
Use runtime overrides and validate again rather than editing validated structures
in place. Concurrent calls are supported for stable inputs; concurrent caller
mutation of those inputs is not supported.

Internal `_values.py` provides one data-copy and structure policy. `loader.py`,
`merger.py`, `validator.py`, `environment.py`, `secret_reference.py`, `models.py` and
`manager.py` have separate, small responsibilities. No common-module changes are
required for this step.

## Installation and formats

From the repository root, using the local development environment:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".\packages\lakehouse_framework[dev]"
```

The base wheel has **no mandatory third-party dependencies**. JSON and in-memory
configuration work without PyYAML or Spark. YAML requires the optional extra:

```powershell
python -m pip install "lakehouse-framework[yaml] @ file:///absolute/path/to/lakehouse_framework-0.1.0-py3-none-any.whl"
```

For a local Windows wheel, use its resolved file URI in that requirement, or install
the wheel and then `PyYAML>=6.0.2,<7` into the same virtual environment. The development
extra includes PyYAML so the entire YAML regression suite runs without skips.
The YAML dependency is imported only when a YAML file is loaded. Missing support
raises an actionable `ConfigurationError` identifying `[yaml]`.

Supported loader inputs are in-memory mappings and native filesystem strings or
pathlib objects pointing to `.json`, `.yaml` or `.yml` files (suffix case-insensitive).
Relative paths use the current working directory. `/Volumes/...` and `/Workspace/...`
are read with ordinary Python file I/O when the runtime exposes them and the caller
has permission. This does not prove accessibility from a local Windows machine.
Cloud, HTTP, `file://` and `dbfs:/` URIs are not loader file paths. Convert a DBFS
Volume reference to its readable `/Volumes/...` filesystem path explicitly.
There are no network requests, implicit downloads or path expansion.

Files are UTF-8 (an initial UTF-8 BOM is accepted). The default byte limit is 1 MiB,
configurable as `ConfigurationLoader(max_bytes=...)`. Normalized data has a maximum
depth of 64 and a 100,000-node traversal budget. The YAML composer also limits
nesting before construction. These limits bound normal configuration use; they
are not a general hostile-code execution sandbox.

### Deliberate JSON/YAML policy

- Exactly one document, with a mapping root and string keys.
- Duplicate mapping keys are rejected at every level, including JSON keys that
  become equal after escape decoding.
- Values are null, booleans, strings, integers, finite floats, string-key mappings
  and lists. In-memory tuples normalize to lists; read-only mappings normalize to
  independently owned dictionaries. Cycles, opaque objects, bytes, sets and
  non-finite numbers are rejected. Shared inputs do not create shared result branches.
- YAML uses a local subclass of PyYAML `SafeLoader`; no global loader is modified.
  Python object tags and unknown tags are rejected. Aliases and YAML merge keys are
  not supported, so they cannot bypass duplicate-key or ownership rules.
- YAML timestamp, binary and set values fall outside the supported JSON-value
  policy and are rejected. Quote dates if they should remain strings. PyYAML's safe
  scalar resolution applies: quote labels such as `on`, `off` and `yes` when strings
  are intended.
- There is no templating, Python expression evaluation, environment-variable
  interpolation, automatic includes or secret resolution.

Python's JSON parser exposes `object_pairs_hook` for duplicate-key handling;
PyYAML's safe loader restricts object construction. This framework adds its stricter
policy above. See the official [JSON documentation](https://docs.python.org/3.11/library/json.html)
and [PyYAML documentation](https://pyyaml.org/wiki/PyYAMLDocumentation).

## Public interfaces

Import from `lakehouse_framework.config`:

| Interface | Contract |
|---|---|
| `ConfigurationLoader(max_bytes=...).load(source)` | Read a local document or own an in-memory mapping; schema validation is separate |
| `merge_configurations(*layers)` | Recursively merge mappings in argument order; return independently owned plain data |
| `select_environment(name, overrides)` | Validate dev/test/prod and select one supplied override source; no file loading |
| `validate_configuration(mapping)` | Require a complete dataset contract and return `DatasetConfig` |
| `ConfigurationManager(loader=None).load(base, *, environment, environment_overrides=None, runtime_overrides=None)` | Coordinate selection, loading, merging and validation |
| `SecretReference(scope, key)` | Validated external address; `from_dict()` accepts the structured wrapper below |
| `SourceConfig`, `DestinationConfig`, `EnvironmentConfig`, `ExecutionConfig`, `DatasetConfig` | Independently constructible typed contracts |

All configuration failures use the existing `ConfigurationError`. Error messages
describe a static category/field label and do not echo input keys, values, paths,
URLs, malformed documents or parser excerpts. I/O/parser exception text is suppressed
in ordinary tracebacks; explicit Python exception introspection is not scrubbed.
Process-control exceptions are not swallowed. No exception hierarchy is added.

## Merge and environment contracts

Precedence is **base < selected environment override < explicit runtime override**.
Two mappings merge recursively. Lists replace wholesale, including empty lists.
Scalars replace earlier values, and explicit null **replaces**, rather than deletes
or falls back to an earlier value. Type changes are allowed by the merger; final
schema validation decides whether the merged value is valid. For example, replacing
a required source path with null fails dataset validation. An omitted optional
section receives its model default; an explicitly null required mapping fails.

The manager requires `environment="dev"`, `"test"` or `"prod"` on every call.
There is no default, ambient environment detection or automatic production fallback.
If `environment_overrides` is provided, it must include the selected environment;
all its names are validated, but only the selected source is loaded. A null selected
override is invalid. If no environment section exists after merging, the manager
inserts the explicitly selected name. An existing conflicting name is rejected,
including a runtime attempt to switch environments. Other projects provide their
own file paths or mappings; no framework catalog/schema defaults exist.

## Dataset contracts

Unknown fields are rejected in all typed sections, preventing silent typos. Additional
project/engine values belong in the documented `options`, `parameters` or `metadata`
mapping, whose values follow the shared JSON policy.

| Section | Required | Optional/defaults |
|---|---|---|
| Dataset | `name` (non-empty string), `source`, `destination`, `environment` | `execution` defaults below; `metadata={}` |
| File source | `type: file`, `path`, `format` | `options={}`, `authentication=null`; no API URL; method remains GET |
| API source | `type: api`, `url` | `method: GET` or `POST`, `options={}`, `authentication=null`; file path/format absent |
| Destination | `table` | `write_mode: append`, `options={}` |
| Environment | `name: dev/test/prod` | `parameters={}` |
| Execution | No required fields | `enabled: true` (actual boolean), `parameters={}` |
| Secret reference | `secret_ref: {scope: non-empty string, key: non-empty string}` | No additional fields |

File formats use existing `FileFormat` labels; this does not implement ingestion
or promise a reader for each label. Source paths use existing syntax validators.
API URLs must use HTTP(S), with a hostname and no embedded credentials, query,
fragment, whitespace or backslashes; use `options.params` for future request
parameters. API method support is a configuration vocabulary, not an HTTP client.
Destination names use the existing conservative three-part table grammar. Write
modes use `append`, `overwrite` or `merge`; merge is an intention, not an implemented
upsert engine. No Unity Catalog existence, storage authorization, source connectivity
or network availability checks occur.

## Independent Python example

```python
import json
from lakehouse_framework.config import ConfigurationManager

configuration = ConfigurationManager().load(
    {
        "name": "warehouse_inventory",
        "source": {"type": "file", "path": "/tmp/inventory.csv", "format": "csv"},
        "destination": {"table": "warehouse_test.raw.inventory"},
        "execution": {"parameters": {"batch_size": 1000}},
    },
    environment="test",
    environment_overrides={"test": {"execution": {"parameters": {"batch_size": 100}}}},
    runtime_overrides={"execution": {"parameters": {"batch_size": 10}}},
)
assert configuration.execution.parameters["batch_size"] == 10
print(json.dumps(configuration.to_diagnostics(), indent=2))
```

## Secret references and diagnostics

```json
{
  "authentication": {
    "secret_ref": {"scope": "example_scope", "key": "example_key"}
  }
}
```

Authentication accepts only this wrapper or null, never a credential string.
References are stored and validated, never retrieved. There is no `dbutils` import
or credential requirement. A future Databricks adapter may resolve references at
the point of use; this step does not implement that adapter.

Model `repr` omits values. `to_dict()` returns owned **unmasked** serializable
configuration for intentional application use; `to_diagnostics()` applies existing
recursive key-based masking, including the `secret_ref` payload. Arbitrary extension
mappings can still contain sensitive values; never put credentials in free text,
URLs, dataset names, labels or unrelated field names. Masking can over-mask business
keys and cannot discover every embedded secret. Do not log raw loaded or merged
mappings; apply `mask_sensitive_values` first, or log validated diagnostics.

## Smart City templates

Examples live only under `projects/smart_city/configs/`:

```text
base.json
environments/dev.json
environments/test.json
environments/prod.json
datasets/nyc_taxi.yaml
datasets/nyc_311.json
README.md
```

From the repository root:

```python
from pathlib import Path
from lakehouse_framework.config import ConfigurationLoader, ConfigurationManager, merge_configurations

root = Path("projects/smart_city/configs")
loader = ConfigurationLoader()
base = merge_configurations(
    loader.load(root / "base.json"),
    loader.load(root / "datasets/nyc_taxi.yaml"),
)
configuration = ConfigurationManager().load(
    base,
    environment="dev",
    environment_overrides={name: root / "environments" / f"{name}.json" for name in ("dev", "test", "prod")},
)
```

All addresses are placeholders. Production execution is disabled. Environment
templates change parameters, not dataset address routing; provide actual per-environment
source and destination overrides explicitly before future ingestion. No files are
downloaded or tables provisioned. Dataset fragments are intentionally incomplete
until composed with base defaults and an explicit environment.

## Databricks installation and manual acceptance

Build a fresh wheel into a distinct ignored output directory and run the existing
verifier from the local guide. Version remains `0.1.0`; the Step 1.4 wheel does not
contain this implementation. Do not overwrite the approved Step 1.4 artifact.
The verifier now compares every intended wheel source file with the installed
distribution and imports all modules, with no fixed count of 16. It also proves
JSON configuration use works without PyYAML and that YAML absence is actionable.

Upload the new wheel into a distinct path in an existing readable Volume. In a
standard Serverless notebook, add its actual path in Environment dependencies,
Apply and restart Python. Reset cached dependencies when replacing same-version
code; a restart alone may retain the environment cache. For YAML, also add
`PyYAML>=6.0.2,<7` or install the wheel using its `[yaml]` extra. Do not install
development tools or PySpark. See [Serverless dependencies](https://docs.databricks.com/aws/en/compute/serverless/dependencies).

Run `notebooks/demos/configuration_framework_test.py`. It requires an installed
distribution, checks provenance and source hashes, exercises JSON loading, validates
dataset models, verifies test-environment/runtime precedence, displays masked
references, catches a controlled configuration failure and demonstrates an unrelated
project. It performs no ingestion or secret retrieval. The local test runs this
Python-only notebook in a fresh base-wheel environment; that is not Databricks
runtime verification. Inspect the installed-source bytes against the uploaded wheel
as well when distinguishing multiple valid `0.1.0` builds.

Before closing Step 1.5, record the new artifact checksum, package/import locations,
environment/Python versions, strict notebook success, batch-size precedence result
of 10, masked secret reference, expected invalid-write-mode failure, unrelated-project
result, and JSON/YAML loading from readable workspace/Volume example files. Confirm
YAML dependency availability separately if YAML is used. No such runtime results
have been claimed for this step.

## Local verification

Run both common and configuration coverage, retaining the existing 90% threshold:

```powershell
.\.venv\Scripts\python.exe -m pytest -c packages/lakehouse_framework/pyproject.toml packages/lakehouse_framework/tests --cov=lakehouse_framework.common --cov=lakehouse_framework.config --cov-config=packages/lakehouse_framework/pyproject.toml --cov-branch --cov-report=term-missing
.\.venv\Scripts\python.exe -m ruff check packages/lakehouse_framework
.\.venv\Scripts\python.exe -m ruff format --check packages/lakehouse_framework
.\.venv\Scripts\python.exe -m ruff check --config packages/lakehouse_framework/pyproject.toml notebooks/demos
```

Target at least 90% line and branch coverage of `config` independently; common
coverage must retain the established foundation result. Final measured results are
recorded below after implementation verification, not inferred from the target.

### Actual local verification — 24 December 2026

Baseline: clean `develop` at `f989d47` (`docs: record Databricks verification and
close Step 1.4`). The baseline suite passed 454 tests with common coverage of
333/333 statements and 136/136 branches. All seven earlier findings and the
owner-confirmed Step 1.4 acceptance record were preserved.

| Check | Actual final result |
|---|---|
| Complete suite | 637 passed; zero failed; zero skipped |
| New configuration tests | 181 cases: loader 67, models 87, manager/merger/integration 27 |
| Additional packaging/notebook tests | Two new cases; existing artifact checks preserved |
| Common coverage | 100% lines (333/333); 100% branches (136/136) |
| Configuration coverage | 100% lines (323/323); 100% branches (88/88) |
| Existing threshold | 90% retained; no coverage exclusions added |
| Ruff lint and formatting | Passed for package, tests, verifier and all three notebooks |
| Python 3.11 grammar | All 40 Python files parsed; actual local runtime was Windows/Python 3.12.10 |
| Editable installation | Updated and verified; development pip check passed |
| Isolated wheel | Passed with setuptools 84.2.1; 24 Python modules plus four metadata files |
| Source correspondence | All 24 wheel modules matched checkout bytes; installed modules matched selected wheel bytes |
| Base fresh environment | verify_wheel.py passed outside repository; JSON models worked without PyYAML; YAML absence reported correctly |
| Optional-extra fresh environment | Wheel installed with [yaml]; unrelated-project YAML loaded and validated; PyYAML 6.0.5; pip check passed |
| Independent use | Platform/YAML import blockers and socket blocker passed for JSON use; fresh installed-wheel imports passed |
| Project templates | Both datasets validated with dev/test/prod overrides |
| Same-version replacement | Existing distinguishable-artifact regression passed |
| Notebook validation | Source formats passed; configuration notebook executed locally against a fresh base wheel, including mixed-import rejection |
| Documentation and Git whitespace | Relative links, code fences, changed/untracked file whitespace and git diff --check passed |
| Databricks Step 1.5 runtime | Pending; not executed or claimed |

New local artifact (uncommitted Step 1.5 implementation, **not** the approved Step 1.4
artifact):

```text
D:\DataEngineering\databricks-smart-city-lakehouse\packages\lakehouse_framework\dist\step15-local-5869b859\lakehouse_framework-0.1.0-py3-none-any.whl
```

Size: 23,588 bytes. SHA-256:

```text
bbcdd221803846396756deedf8d6cf1d8a67119006b39d9f8a1a2af9af0f460e
```

No ingestion, persistence, secret retrieval, orchestration or deployment was
implemented. No production resource was accessed or provisioned. The framework
version and Git HEAD remain unchanged. Step 1.5 is **implemented and verified
locally, pending Databricks runtime acceptance**, and Phase 1 remains open.
