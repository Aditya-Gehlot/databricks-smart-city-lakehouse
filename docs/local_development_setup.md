# Local development in Windows PowerShell

## Current development milestone

For `0.2.0.dev3`, follow the [foundation/profiling milestone guide](foundation_profiling_milestone.md)
for whole-framework coverage, isolated optional Spark tests and the consolidated
wheel. Earlier `0.1.0` build identities and verification results below are historical.

Run these commands from the repository root on the `develop` branch. Python
3.11+ is required; Python 3.12.10 was used for this implementation. No local Spark,
Java, cloud account or Databricks connection is needed for the common modules.

The dated verification records below describe the local checks and runtime-evidence
status at those times. The later project-owner Databricks results and current
Step 1.4 acceptance decision are maintained in
[databricks_verification_record.md](databricks_verification_record.md).

## Create and install

```powershell
git branch --show-current
git status --short
python --version
python -m pip --version
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".\packages\lakehouse_framework[dev]"
.\.venv\Scripts\python.exe -c "import lakehouse_framework; print(lakehouse_framework.__version__)"
```

Expected version: `0.1.0`. Calling the environment's Python directly avoids
PowerShell activation-policy changes. If desired, activate it with
`.\.venv\Scripts\Activate.ps1`; activation is optional. Never install the dev tools
globally. Package installation initially requires access to the configured Python
package index, including setuptools for isolated builds.

The development extra includes pytest, pytest-cov, build, Ruff and the optional
YAML parser PyYAML for configuration tests. Supported
version ranges are in `pyproject.toml`; no runtime dependencies are installed by
the base library. These ranges are not a frozen environment lock. Record actual
versions with the command below when reproducing a verification run.

```powershell
.\.venv\Scripts\python.exe -m pip list
.\.venv\Scripts\python.exe -m pip check
```

## Tests and linting

```powershell
.\.venv\Scripts\python.exe -m pytest -c packages/lakehouse_framework/pyproject.toml packages/lakehouse_framework/tests --cov=lakehouse_framework.common --cov=lakehouse_framework.config --cov-config=packages/lakehouse_framework/pyproject.toml --cov-branch --cov-report=term-missing
.\.venv\Scripts\python.exe -m ruff check packages/lakehouse_framework
.\.venv\Scripts\python.exe -m ruff format --check packages/lakehouse_framework
.\.venv\Scripts\python.exe -m ruff check --config packages/lakehouse_framework/pyproject.toml notebooks/demos
```

The coverage configuration enforces a 90% minimum; the command measures lines and
branches across `common` and `config`,
including the private masking module. Tests include valid/invalid inputs,
mutation isolation, serialization/redaction, replay IDs and fresh-process imports
that block Spark/cloud packages and networking. They do not run Databricks or
mock a successful integration. Notebook lint exemptions are limited to imports
across cells and the runtime-provided `spark`/`display` names.

## Build and inspect the wheel

```powershell
.\.venv\Scripts\python.exe -m build --wheel packages/lakehouse_framework
$frameworkWheel = (Resolve-Path packages/lakehouse_framework/dist/lakehouse_framework-0.1.0-py3-none-any.whl).Path
.\.venv\Scripts\python.exe -m zipfile -l $frameworkWheel
```

The wheel should contain only `lakehouse_framework/` Python modules and
`lakehouse_framework-0.1.0.dist-info/` metadata. Tests, notebooks, configuration,
credentials, virtual environments and build output must not be included.
Source discovery is confined to the package's `src` tree and package data is
disabled. Version metadata comes from `__init__.py`.

## Verify in a separate environment outside the repository

Use the standard-library verification script below for **every** built wheel. It
creates a new temporary virtual environment and working directory on each run;
existing `.venv` and `.venv-wheel` environments are preserved. It installs only the
selected wheel with `--no-index --no-deps`, uses isolated Python (`-I`) outside the
checkout, and checks distribution/module versions, actual import locations, every
installed Python source file against the selected wheel byte-for-byte, helper
execution, redaction and `pip check`. Its own temporary environment is removed on
exit; no user environment is deleted.

Before installation, the default mode also checks the wheel's complete Python
inventory and bytes against this package project. Expected modules are discovered
from its independent `pyproject.toml` and source tree, using the configured single
source root, regular packages (`namespaces = false`) and include/exclude patterns.
Directories without the required package initializers and unrelated source files
are not counted. Unsupported discovery layouts fail rather than silently weakening
the check. No fixed module count or wheel-derived completeness assumption is used.
See [setuptools package discovery](https://setuptools.pypa.io/en/latest/userguide/package_discovery.html)
for the regular-package and include/exclude conventions.

```powershell
$frameworkWheel = (Resolve-Path packages/lakehouse_framework/dist/lakehouse_framework-0.1.0-py3-none-any.whl).Path
.\.venv\Scripts\python.exe -I packages/lakehouse_framework/scripts/verify_wheel.py $frameworkWheel --expected-version 0.1.0 --expected-source packages/lakehouse_framework
if ($LASTEXITCODE -ne 0) { throw 'Wheel verification failed' }
```

Successful output includes `status: passed`, version, imported path and the number
of matching source modules, followed by a successful dependency check. Output includes
`inventory_check: source` and the selected expected project. All intended module names
and bytes must match; source comparison includes line endings. The printed import path
belongs to the disposable environment and no longer
exists after successful cleanup. The script uses `-I` for installation and checks,
so an editable development install or `PYTHONPATH` cannot substitute repository code.
Use an absolute wheel path as shown; do not treat version equality alone as proof.

For a historical artifact, select its corresponding independently retained source
project, including its `pyproject.toml`, using `--expected-source <historical-project>`.
Do not manufacture the expected source by extracting the wheel being checked.
Historical inventories need not match today's inventory; configuration smoke checks
run only when that selected artifact contains the configuration manager. All included
modules still receive installed-source comparison and import checks. Preserve the
approved Step 1.4 wheel and use its matching source when re-verifying it.
Checkout/export line-ending conversion can change source bytes. In the remediation
verification, exact binary Git blob exports of `9f5d4e2` matched all 16 approved
modules; an export with converted line endings correctly failed byte comparison.

An explicit `--integrity-only` call checks installation against the selected wheel
and reports `inventory_check: artifact_only`. It does **not** prove that all intended
modules were packaged or that wheel bytes match approved source. This mode cannot
replace the source-completeness check when preparing an acceptance artifact.
`--integrity-only` and `--expected-source` are mutually exclusive.

Running `python -m venv` on an existing directory does **not** clear its installed
packages. pip can skip a rebuilt `0.1.0` wheel as already installed. If reusing an
environment for another purpose, explicitly use `pip install --force-reinstall
--no-index --no-deps <wheel>`; the verification workflow above always uses a fresh
environment. Never delete an unrelated environment to make verification pass.

The regression suite constructs two distinguishable temporary wheels with the
same name/version. It first demonstrates the old workflow retaining the first
artifact, then runs this verifier against each wheel. Import-time markers prove
that the second workflow executes the second artifact, and byte comparisons reject
a stale installation. These synthetic wheels do not change the project version.

Keep generated wheels, environments and caches local. `.gitignore` excludes them
alongside local credentials, secret environment files and Databricks deployment
state. Safe examples such as `.env.example`, `.env.dev.example`, `config.example.yml`,
and future `databricks.yml`/resource YAML files remain trackable.

## Troubleshooting

| Symptom | Resolution |
|---|---|
| `ModuleNotFoundError: lakehouse_framework` | Use the virtual environment's Python and install the distribution from its package directory |
| Version/changes appear stale | Inspect `lakehouse_framework.__file__`, confirm the intended interpreter, then rebuild/reinstall a wheel if needed |
| `StrEnum` or `datetime.UTC` import fails | Use Python 3.11+ and recreate the environment with that interpreter |
| `No module named pytest/build/ruff` | Install the editable package with `[dev]` into `.venv` |
| PowerShell blocks activation | Use `.venv\Scripts\python.exe` directly as shown above |
| Package-index connection denied | Restore permitted network access or use an approved offline wheel cache; do not report tests/builds as passed until they run |
| Coverage settings not applied from repo root | Pass `--cov-config=packages/lakehouse_framework/pyproject.toml` explicitly |
| `spark`/`display` unavailable locally | Those final demo cells run in Databricks; common utilities run locally |
| Git warns about inaccessible global ignore file | The reviewed warning is sandbox-specific; no global Git or permission change is needed |

Future framework code must keep local imports free from Spark initialization and
business imports. Use package unit tests here; reserve root `tests/` for later
real integration/end-to-end tests.

Step 1.5's independently measured configuration coverage, optional YAML dependency
policy, new demonstration and manual acceptance requirements are recorded in
[configuration_framework.md](configuration_framework.md). The dated records below
remain historical; the Step 1.4 wheel and its runtime evidence are preserved.

## Verification record â€” 22 December 2026

Historical results before the independent review fixes, on Windows/Python 3.12.10:
The current verification results are recorded below after the fixes.

| Check | Actual result |
|---|---|
| Editable install in `.venv` | Passed |
| Unit tests | 254 total; 254 passed; 0 failed; 0 skipped |
| Common-module line coverage | 100%: 299 statements, 0 missed; 90% threshold enforced |
| Ruff lint and format checks | Passed for package/tests and both demo notebooks |
| Dependency checks | `pip check` passed in both virtual environments |
| Isolated setuptools wheel build | Passed; `lakehouse_framework-0.1.0-py3-none-any.whl` |
| Wheel inspection | Exactly 16 Python source modules and 4 distribution metadata files; source bytes match checkout |
| Wheel metadata | Version `0.1.0`, Python `>=3.11`, no base runtime dependencies |
| Clean wheel installation | Passed in `.venv-wheel` with `--no-index --no-deps` |
| Outside-repository smoke test | Passed from a temporary directory with isolated Python mode; imports resolved inside `.venv-wheel` |
| Clean environment isolation | Only pip and the framework installed; no PySpark or pytest |
| Python 3.11 grammar check | Source and notebooks parsed successfully; no Python 3.11 runtime execution claimed |
| Databricks source format | Both notebook headers and cell separators checked |
| Databricks runtime execution | Not executed; manual verification remains required |

Tool versions used: pip 25.0.1, setuptools 84.2.1 (isolated build), pytest 9.2.0,
pytest-cov 7.1.0, coverage 7.18.0, build 1.6.1 and Ruff 0.17.8.
Supporting development dependencies: colorama 0.4.6, iniconfig 2.3.1,
packaging 26.4, pluggy 1.7.0, Pygments 2.21.0 and pyproject_hooks 1.3.3.

The initial restricted-network installation failed with Windows socket error
10013, then succeeded with authorized network access. The generated wheel's
temporary-file permissions were reset to inherit from its output directory before
inspection and clean installation. Neither issue remains a validation blocker.
Git reported a pre-existing inaccessible user-level global ignore file; the
repository ignore rules and working-tree checks were still verified.

## Review-fix verification â€” 22 December 2026

All five review findings were reproduced and corrected without changing version
`0.1.0`. Existing source work was preserved, and all six original test files remain
byte-identical to the independent review snapshot.

| Check | Actual result after fixes |
|---|---|
| Original suite before fixes | 254 passed |
| Initial new metadata/path regressions before fixes | 62 failed, 45 passed |
| Complete suite after fixes | 385 passed, 0 failed, 0 skipped (131 additional cases) |
| Common line coverage | 100%: 331/331 executable statements |
| Common branch coverage | 100%: 134/134 branches, 0 partial branches |
| Coverage threshold | Existing 90% minimum preserved |
| Ruff lint and formatting | Passed for source, all tests, verification script and both notebooks |
| Editable import | Verified in isolated Python from a temporary directory outside the checkout |
| Isolated wheel build | Passed with setuptools 84.2.1 |
| Actual wheel inventory | 16 Python modules plus 4 metadata files; all module bytes match current source |
| Package contract | Version 0.1.0, Python >=3.11, no base runtime dependencies |
| Fresh wheel verification | Documented script passed; all 16 installed modules matched the selected wheel |
| Same-version regression | Old workflow reproduced stale first artifact; fresh workflow executed first then second artifact in separate environments |
| Dependency consistency | `pip check` passed for editable and fresh wheel environments |
| Notebook modes | Locally tested development and strict wheel bootstrap; rejected missing, wrong-version, editable, mixed, shadowed and altered installations |
| Python 3.11 grammar | All 27 Python source/test/script/notebook files parsed successfully |
| Git whitespace | `git diff --check` passed; untracked Python files also passed Ruff |
| Databricks execution | Not performed; Serverless installation, notebook cells and Spark display still require manual execution |

The build's restricted-network attempt failed before succeeding with authorized
network access. Reading the build-created wheel also required execution outside
the sandbox; verification succeeded without changing global or file permissions.
No Databricks connection, production resources, Step 1.5 work, staging, commits,
pushes or merges were performed. The branch remains `develop` at `79c645f`.

## N1/N2 verification â€” 24 December 2026

The final review fixes were developed from a clean `develop` branch at `b335ea9`.
Package version remains `0.1.0`; Phase 1 is still open. The earlier verification
records above describe their historical working trees.

Metadata snapshot creation now converts ordinary copying exceptions into a safe
`ValidationError` without rendering the original exception chain. Process-control
exceptions propagate unchanged, and this handling does not cover earlier validation.
Extension extraction preserves explicit pathlib flavor. String inputs retain the
existing rule that both slash styles separate components; use `PurePosixPath` for
literal POSIX backslashes. See the foundation guide for the complete contracts.

| Check | Actual result |
|---|---|
| Baseline suite | 385 passed, 0 failed, 0 skipped |
| Baseline common coverage | 100% lines: 331/331 statements; 100% branches: 134/134 |
| New regressions before fixes | 12 failed, 57 passed; both findings reproduced |
| Focused regressions after fixes | 69 passed |
| Complete suite after fixes | 454 passed, 0 failed, 0 skipped |
| Final common coverage | 100% lines: 333/333 statements; 100% branches: 136/136; zero partial branches |
| Coverage threshold | Existing 90% minimum preserved; no exclusions added |
| N1 coverage | Six ordinary exception types; direct, nested read-only mapping and list payloads; safe framework diagnostics; all three process-control exceptions; errors outside snapshot boundary |
| N2 coverage | Explicit POSIX/Windows and concrete Path objects; literal backslashes; string separator inference; suffix normalization; URIs; Volume/DBFS paths; invalid inputs; no filesystem access |
| Previous F1â€“F5 regressions | Passed, including same-version wheel replacement and strict notebook modes |
| Ruff lint and format | Passed for package, all tests, script and both notebooks |
| Python 3.11 grammar | All 28 Python files parsed successfully; runtime tests used Windows/Python 3.12.10 |
| Isolated wheel build | Passed with setuptools 84.2.1; version 0.1.0, Python >=3.11 |
| Fresh installation | Existing verify_wheel.py passed in a fresh temporary environment outside the repository |
| Wheel/source correspondence | All 16 installed Python modules matched the wheel; all wheel modules matched current source; four distribution metadata files; no mandatory dependencies |
| Independent imports | Passed outside repository for editable development install and fresh installed wheel |
| Dependency consistency | pip check passed for development and fresh wheel environments |
| Notebook source format | Both notebook headers and cell separators valid; no runtime execution claimed |
| Git whitespace and scope | Passed; only two implementation modules, focused new tests and relevant documentation changed |

The build and wheel-read verification used authorized execution outside the sandbox;
no global permissions or Git settings were changed. Original tests remain unchanged.
Databricks Environment installation, strict wheel mode in Serverless, and both Spark
display examples still require manual workspace execution. Step 1.5 was not started.
Nothing was staged, committed, pushed or merged during these fixes.
