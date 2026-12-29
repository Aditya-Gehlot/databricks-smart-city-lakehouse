# Reusable Configuration Management Framework â€” Step 1.5

The current development branch packages these unchanged configuration contracts
with the `0.2.0.dev3` [foundation/profiling milestone](foundation_profiling_milestone.md).
The `0.1.0` artifact identities and Step 1.5 evidence below remain historical;
Step 1.5 subsequently passed [automated acceptance](step15_automated_verification.md). The pending statements below describe the earlier historical baseline.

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

Configuration validation and handled external-operation failures use the existing
`ConfigurationError`. Their messages describe a static category/field label and do
not echo input keys, values, paths, URLs, malformed documents or parser excerpts.
YAML parsing/construction and caller-owned mapping/iterator operations have narrow
normalization boundaries. An external exception is sanitized even if it is already
a `ConfigurationError`. Mapping iteration, item enumeration, membership tests and
selected-value lookup are protected where used; mapping length is not evaluated.

Internally generated value-policy failures retain their meaningful messages. YAML
callbacks record their own validation-error instances per parse, so duplicate-key,
alias and depth failures can be preserved without trusting external errors by class.
There is no catch around the complete manager pipeline; programming errors outside
the external-operation boundaries propagate. No exception hierarchy is added.

Unsafe original exception text is suppressed in ordinary tracebacks with
`raise ... from None`. Original exceptions can still be inspected explicitly through
Python's exception context; this is not exception-object scrubbing. `KeyboardInterrupt`,
`SystemExit` and `GeneratorExit` propagate unchanged.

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
The verifier defaults to independent inventory and byte comparison against the
current package source project, then compares installed files with the selected
wheel and imports all modules. No module count is hardcoded. The source inventory
follows `pyproject.toml` regular-package discovery: source root, include/exclude
patterns and package initializers. Unexpected or missing Python modules and changed
source bytes are rejected. Unsupported discovery layouts fail explicitly. See the
[local verification guide](local_development_setup.md#verify-in-a-separate-environment-outside-the-repository)
for explicit historical-source selection and the limited `--integrity-only` mode.
Source comparison is exact, including line endings. It also proves base configuration
use works without PyYAML and that YAML absence is actionable.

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

### Actual local verification â€” 24 December 2026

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

### Actual local remediation verification â€” 29 December 2026

Started from clean `develop` at `9d1d1b814d30cf978560919e102ac9c60b2189bf`.
The baseline passed 637 tests with the previously reported common and configuration
coverage. All three P2 findings and the incomplete-wheel issue were independently
reproduced before implementation. The initial 342 boundary regressions produced
98 failures and 244 passes against the baseline; subsequent cases bring the final
boundary regression suite to 359 cases.

| Finding | Local correction and evidence |
|---|---|
| S15-R1 | Ordinary YAML constructor/parser failures are sanitized; all four original inputs tested through loader and manager; trusted callback diagnostics retained |
| S15-R2 | Override iteration, membership and selected-value failures are sanitized; unsupported/missing environment errors retained; no length evaluation |
| S15-R3 | External mapping errors are sanitized even when already `ConfigurationError`; recursive value-policy validation remains outside those operation boundaries |
| Wheel completeness | Independent source inventory and source bytes checked before installation; missing, extra and modified modules rejected; historical sources selectable explicitly |

All three findings are **resolved by local implementation and verification**, pending
focused independent review. This is not release approval or Databricks acceptance.

| Check | Actual remediation result |
|---|---|
| Complete suite | 1,004 passed; zero failed; zero skipped; 144.08 seconds |
| New focused boundaries | 359 passed across YAML, mappings, nested normalization and public entry points |
| Focused wheel regressions | Eight passed; existing eleven packaging/notebook cases also passed in the full suite |
| Common coverage | 100%: 333/333 statements; 136/136 branches |
| Configuration coverage | 100%: 357/357 statements; 94/94 branches |
| Coverage policy | Existing 90% threshold unchanged; no exclusions added |
| Process controls and diagnostics | All three process-control exceptions preserved; synthetic details absent from ordinary rendered errors; original exception context remains explicitly inspectable |
| Ruff lint/format | Passed for package, tests, verifier and all three notebooks |
| Python 3.11 grammar | 41 Python files parsed; actual runtime Windows/Python 3.12.10 |
| Isolated build | Passed with setuptools 84.2.1; version 0.1.0; 24 Python modules plus four metadata files |
| Independent inventory/source | All 24 intended modules and bytes matched the corrected wheel |
| Fresh base installation | Passed outside repository; all installed modules matched; PyYAML absent; missing-extra guidance controlled; pip check passed |
| Fresh YAML-extra installation | PyYAML 6.0.5; unrelated YAML example and eight original loader/manager reproductions passed; all 24 installed modules matched; pip check passed |
| Configuration notebook | Executed locally against the real fresh installed wheel; strict verification, batch size 10, redaction, controlled invalid write mode and unrelated project passed |
| Historical artifact | Preserved approved Step 1.4 wheel passed fresh verification against independent exact Git blob source from 9f5d4e2; all 16 modules matched |
| Previous Step 1.4 findings | Existing regressions passed; common implementation and historical acceptance record byte-identical |
| Artifact preservation | Approved Step 1.4 and original step15-local-5869b859 wheels unchanged |
| Development dependencies | pip check passed |
| Documentation and whitespace | Relative links, fences, trailing whitespace and git diff --check passed |
| Databricks runtime | Not performed; manual acceptance remains pending |

The first focused retry encountered permissions on pytest's shared temporary folder;
using a dedicated temporary directory resolved it without permission changes. The
build succeeded initially, but a verification-harness check assumed LF metadata;
standard metadata parsing replaced that assumption before installation checks passed.
Historical source byte checking also detected export line-ending conversion; exact
binary Git blob source exports matched the preserved wheel without changing it.

Local remediation artifact, **not an independently approved release**:

```text
D:\DataEngineering\databricks-smart-city-lakehouse\packages\lakehouse_framework\dist\step15-remediation-f90cbacc\lakehouse_framework-0.1.0-py3-none-any.whl
```

Size: **24,198 bytes**. SHA-256:

```text
d0fd0cc8b8c2794f60f82198604e0be0bf93610ba79564409521fc6816704c87
```

The ignored `artifact_manifest.json` beside the wheel records the complete intended
module inventory, source hashes, baseline and local verification results. The verifier
uses the independent source project selected with `--expected-source`; this companion
manifest is an audit record, not an additional verifier input format.

Git HEAD remains `9d1d1b8`; seven tracked files were modified and one regression test
file was added. Nothing was staged, committed, pushed or merged. A final approved
wheel must be built from committed source after focused independent review. Step 1.5
and Phase 1 remain open, and Step 1.6 has not started.
