# Databricks development deployment

This component deploys immutable artifacts from an explicitly approved Git commit
and executes independent verification notebooks in Databricks Serverless Jobs.
It uses the existing `smartcity-dev` CLI OAuth profile through the official Python
SDK. Credentials stay with unified authentication and the CLI OS keyring.

The executed Step 1.5 results are recorded in
[the acceptance record](../docs/step15_automated_verification.md) and
[the machine-readable receipt](evidence/step15-2026-12-29.json).

## Architecture

```mermaid
flowchart LR
    A[Approved Git commit] --> B[Extract committed source]
    B --> C[Isolated unit tests]
    C --> D[Fresh wheel build]
    D --> E[Installed wheel and source verification]
    E --> F[Immutable Unity Catalog Volume artifacts]
    F --> G[Independent workspace notebooks]
    G --> H[Unscheduled Serverless Job]
    H --> I[Runtime assertions and task results]
    I --> J[Local JSON evidence and remote checksum recheck]
```

`deploy.py` owns connection checks, source extraction, builds, uploads, workspace
imports, job definitions, execution and evidence retrieval. `notebooks.py`
generates the independent runtime checks. Settings live in
[`smartcity-dev.json`](smartcity-dev.json), and deployment dependencies stay in
[`requirements.txt`](requirements.txt), outside the framework's runtime package.

Targets are restricted to the supplied workspace and
`smartcity_dev.config.framework_artifacts`. Configurations are parsed as templates;
this workflow never ingests from their example source addresses, resolves secret
references or writes to their example target tables. `prod.json` is uploaded and
parsed only to test its disabled flag; no production environment is accessed.

## Run from the repository root

Use Python 3.11 or newer and the installed Databricks CLI. For this Windows checkout:

```powershell
.\.venv\Scripts\python.exe -m pip install -r deployment/requirements.txt
databricks version
databricks auth describe --profile smartcity-dev
.\.venv\Scripts\python.exe -m deployment.deploy probe
.\.venv\Scripts\python.exe -m deployment.deploy prepare
.\.venv\Scripts\python.exe -m deployment.deploy deploy
.\.venv\Scripts\python.exe -m deployment.deploy wait
```

`deploy` checks the connection, validates the selected approved artifact, uploads
missing files, deploys notebooks, creates an unscheduled job and starts it. `wait`
polls, retrieves actual task outputs and verifies completion and remote bytes.
It reports Git synchronization separately from framework runtime acceptance.
The existing `step15.json` state retains the completed run; repeating `deploy`
does not start another run. Changed generated notebook content requires fresh
state because historical notebooks cannot be overwritten.

Use individual commands when diagnosing a deployment:

| Command | Purpose |
| --- | --- |
| `probe` | Authenticate; inspect catalogs, development schemas/volumes, Jobs and Git folder metadata |
| `build` | Extract a committed repository; install its dev package into an isolated venv; run its unit suite; build a new wheel; execute its existing source-aware `verify_wheel.py` |
| `prepare` | Match the selected wheel's complete Python inventory and bytes to raw Git blobs; stage committed configuration files |
| `upload` | Upload the wheel, manifest and configurations; read each remote file back and compare SHA-256 |
| `notebooks` | Deploy independent configuration, strict-wheel foundation/Spark, JSON/YAML acceptance and Git verification notebooks |
| `create-job` | Create one uniquely named, unscheduled Serverless job with explicit dependencies |
| `run` | Start the job once with an idempotency token |
| `collect` | Retrieve the current run state and individual task notebook results/errors |
| `wait` | Poll the submitted run and finish with deployment verification |
| `verify` | Recheck remote artifacts and require successful, complete, non-truncated notebook results |
| `git-status` | Submit a separate read-only Git/Spark diagnostic, or retrieve its existing result when repeated |

All commands accept `--settings PATH` and `--state PATH`. State defaults to
`.databricks/deployments/step15.json`, which Git ignores. OS file locks prevent
two commands from overwriting the same state concurrently. The state file is
the resume handle: preserve it with the deployment's evidence. To repeat a
completed run, use a fresh state path, which creates independent objects.

## Future milestones

1. Finish local implementation and review it into an approved commit. The builder
   intentionally excludes uncommitted changes.
2. Copy the settings file; change the approved commit, package version and
   milestone's configuration inventory. Keep the development target restrictions.
3. Run `build --settings NEW.json --state .databricks/deployments/NEW-build.json`.
   The command prints a fresh artifact directory and creates its manifest. It
   runs the approved source's tests in an isolated environment, preserving the
   local development installation. Windows temporary files use `.databricks/tmp`.
4. Put that printed directory, relative to this repository, in
   `artifact_directory`. Select a new unique `volume_subdirectory`; never replace
   an older same-version wheel. Freeze those settings before creating deployment
   state. Build and deployment use separate state files.
5. Run `deploy --settings NEW.json --state .databricks/deployments/NEW.json`, then
   `wait` with the same arguments. Save the successful task outputs and checksums.

The current notebook generator exercises the Step 1.5 contract. Future milestones
must extend its acceptance assertions for new components and update expected
release versions in their committed demo notebooks. The configured source-aware
verifier and test suite come from each selected commit. The framework package
does not acquire a Databricks SDK dependency.

## Preservation and runtime behavior

- Each upload uses `overwrite=False`. An existing identical file is reused; a
  differing historical file fails deployment and requires a new directory.
- Configurations preserve `base.json`, `datasets/` and `environments/` under the
  artifact's `configs/` directory. All six are exact committed bytes.
- The independent foundation copy changes only its import-mode assignment and
  appends assertions/result collection. The original Git folder stays separate.
- Each job uses one task at a time, zero configured retries, disabled automatic
  optimization retries, explicit environment version `2`, the immutable Volume
  wheel path and `PyYAML==6.0.5`. It supplies no cluster or schedule configuration.
- The runtime checks installed distribution/version, all module origins and
  installed bytes against the approved archive/manifest. A historical wheel with
  the same version cannot silently pass. A new artifact path also changes the
  Serverless dependency set, avoiding stale same-version dependency reuse.
- Git synchronization checks status, branch and normalized origin first. It
  fetches and fast-forwards only a clean expected folder when `origin/develop`
  matches the approved commit. Dirty folders, unexpected branches/origins, remote
  head mismatches and unavailable runtime Git access are reported and preserved.
  It never resets, cleans, stashes, checks out branches, commits or pushes.
- Jobs output retrieval uses task run IDs rather than the multi-task parent run
  ID. Failure or incomplete/truncated evidence cannot be reported as acceptance.
- A client-side wait timeout leaves the remote run intact; use `collect` or
  `wait` again. Job/task timeouts remain configured server-side.

## Declarative Automation Bundles

[`bundle/databricks.yml`](bundle/databricks.yml) is a development-only resource
template with the same serial notebook tasks and Serverless dependencies. It was
validated with CLI v1.33.0 against this workspace; it was not deployed. Validate it
from `deployment/bundle` with an existing independent notebook directory:

```powershell
databricks bundle validate --profile smartcity-dev --target dev --var notebook_root=/Shared/smartcity_dev_verification/20261229T063744Z-dd0daf44
```

Use bundles to manage stable future job and pipeline definitions once the
acceptance contracts settle. Keep committed-source provenance checks, immutable
artifact manifests and runtime evidence in this Python component. Avoid managing
the same job through both bundle state and `create-job`. This template references
already deployed notebooks; it does not yet manage a pipeline or package build.
Its proposed state root is in the current user's workspace folder. No permission
changes or schedules are part of validation or this template.

Databricks Free Edition is serverless-only, subject to fair-use quotas and limited
to five concurrent job tasks per account. This workflow uses serial tasks to stay
below that concurrency limit; quota exhaustion can still prevent execution.
See the official [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations),
[Serverless environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies)
and [bundle documentation](https://docs.databricks.com/aws/en/dev-tools/bundles/).

## Troubleshooting

| Symptom | Action |
| --- | --- |
| OAuth/profile fails | Reauthenticate locally with `databricks auth login --host https://dbc-55a80da0-202b.cloud.databricks.com --profile smartcity-dev`; do not copy tokens into settings or notebooks |
| Volume/Jobs/workspace access denied | Retain the error and ask the workspace owner to review access; the automation does not change permissions |
| Historical artifact collision | Compare the manifest/checksum and select a new unique artifact directory; do not overwrite |
| Wrong version/import origin/module count | Inspect the job's environment dependency path and artifact manifest; use an independent run with the correct immutable wheel |
| YAML dependency missing | Confirm the explicit PyYAML dependency and environment version; inspect the actual failed task output |
| Run pending or quota unavailable | Use `collect`; respect Free Edition quotas and retry after availability returns using new deployment state if the earlier run terminated |
| Git synchronization pending | Review and preserve workspace notebook edits before pulling develop; approved artifacts can still be verified independently |
| State lock busy | Wait for the other command to finish, or use a different deployment state for independent work |

Run the automation's offline contract checks with
`python -m pytest deployment/tests -q`. They cover target restrictions, historical
artifact collisions, read-back corruption, serial unscheduled jobs, incomplete
runtime evidence, Git change preservation and credential-free origin diagnostics.

## Integrated Bronze milestone

[`bronze-dev.json`](bronze-dev.json) adds `source_mode=snapshot` for authorized
uncommitted development and `verification_kind=bronze` for the integrated notebook.
The original committed-source mode and historical Step 1.5 settings remain valid.
See [the milestone contracts and workflow](../docs/bronze_milestone.md).

`snapshot` captures only selected repository source/input roots, skipping ignored
files, records every captured checksum and refuses to replace an existing snapshot.
It checks that working files did not change during capture. Subsequent build,
configuration and notebook reads validate those snapshot bytes. The build manifest
distinguishes `base_commit` from an approved release and anchors the snapshot
manifest by SHA-256. It does not claim uncommitted work is an approved commit.

`additional_files` declares fixture uploads and their destination-relative paths.
They follow the same non-overwrite and remote read-back checks as the wheel and
configurations. `verification_kind=bronze` deploys one independent end-to-end
notebook; it does not repeat the historical Step 1.5 job or access the dirty Git
folder. New state creates unique acceptance table names. The notebook verifies
CSV/JSON/Parquet ingestion, Delta controls and profiling, genuine and synthetic
data separately, repeat append, create-only writes and controlled failures.

For this already captured milestone, resume with:

```powershell
.\.venv\Scripts\python.exe -m deployment.deploy collect --settings .databricks/precommit-originals/deployment/bronze-dev.json --state .databricks/deployments/bronze-v3.json
.\.venv\Scripts\python.exe -m deployment.deploy verify --settings .databricks/precommit-originals/deployment/bronze-dev.json --state .databricks/deployments/bronze-v3.json
```

For new source contents, use a new development version and new snapshot/artifact
directories. After review and approval, use normal committed-source mode for a
release build. No git staging, commit, push, reset or merge is part of snapshots.

Published evidence redacts workspace user paths; original receipts remain in the ignored local archive. The `{workspace_user}` Git folder setting is resolved with Spark current_user at runtime. Existing interactive Git notebook edits are exported under `.databricks/workspace-preserved` and remain untouched.

## Incremental acceptance milestone

`incremental-dev.json` selects the consolidated `0.2.0.dev4` snapshot and
`verification_kind=incremental`. Its independent notebook passed actual Serverless
acceptance, including Delta controls, repeat skip, changed/new input, intentional
replay, quarantine, retry/recovery and injected post-write control failures. All
new fixtures are synthetic. A deliberately partial write is retained and blocked
for investigation. No workspace Git edits or historical artifacts were overwritten.

Resume result collection with the existing commands:

```powershell
.\.venv\Scripts\python.exe -m deployment.deploy collect --settings deployment/incremental-dev.json --state .databricks/deployments/incremental.json
.\.venv\Scripts\python.exe -m deployment.deploy verify --settings deployment/incremental-dev.json --state .databricks/deployments/incremental.json
```

For future changes, increment the development version, choose new snapshot/artifact
directories and a fresh state, then run snapshot/build/deploy/wait. The published
settings document this immutable historical run. After cloning, its ignored local
state/snapshot/build outputs must be supplied or a fresh deployment prepared.
See [the contracts](../docs/incremental_ingestion.md) and
[verified runtime record](../docs/incremental_runtime_verification.md).


## Quality and Silver acceptance

`quality-silver-dev.json` pins the final dev6 committed framework source;
`quality-silver-dev5.json` preserves the preceding successful two-task deployment.
`verification_kind=quality_silver` deploys an independent acceptance notebook.
No dirty workspace Git folder is updated. The Git branch field in these receipts
references the preserved baseline; independent deployment does not synchronize it.
The implementation branch is `feature/data-quality-silver-pipeline`.

All source modules and uploaded files are verified, not just the package version.
`build` extracts the pinned commit, runs its tests, builds in a fresh directory,
and verifies a fresh installed wheel. Preserve that exact wheel and manifest in
the configured unique artifact directory before `prepare`. Do not rebuild a
same-version artifact or overwrite a historical directory. New source changes
require a new development version, artifact directory and deployment state.

```powershell
python -m deployment.deploy build --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy prepare --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy upload --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy notebooks --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy create-job --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy run --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy collect --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
python -m deployment.deploy verify --settings deployment/quality-silver-dev.json --state .databricks/deployments/quality-silver-dev6.json
```

These are immutable historical settings, not instructions to rebuild their used
versions. To resume this deployment, start at collect/verify with its saved state.
For a new deployment, first create new settings/version/state paths.

The final quality task also verifies three incremental Bronze sources. The full
incremental recovery regression ran in the preceding successful dev5 deployment;
only package version, destination guards and Silver validation changed in dev6.
The unchanged ingestion implementation is additionally covered by the final
framework and real local Spark suites. This avoids repeating the same full
Serverless recovery workload while preserving actual regression evidence.

`deployment.coverage_report` combines measured local branch arcs and actual
strict-wheel Databricks execution arcs. It rejects unsuccessful runtime evidence,
wheel/source mismatches and foreign module paths, and enforces the unchanged
framework coverage minimum of 90%. Interim data collection may disable the
threshold while integration traces are pending; the final combined report must pass.
Coverage is a development dependency, not a framework runtime dependency.

See [the runtime record](../docs/quality_silver_runtime_verification.md) for actual
job IDs, checksums, row counts, states, limitations and the coverage invocation.

## Advanced genuine-source analytics deployment

`advanced-analytics-dev.json` pins the dev8 framework source commit, all acquisition
checksums and a unique immutable artifact directory. Its `verification_kind` is
`advanced_analytics`; independent advanced and quality-regression notebooks execute
serially in an unscheduled Serverless job. No dirty Git folder is reset or updated.

Acquire inputs from the repository root with the optional PyArrow environment:

```powershell
.\.venv-spark-milestone\Scripts\python.exe projects/smart_city/acquire_advanced_sources.py --output .databricks/advanced-data/NEW-ACQUISITION-ID
```

Use a fresh directory. The supplied settings refer to the recorded acquisition;
a new acquisition requires pinning its manifest/artifact SHA-256 values in a fresh
settings/state pair. `local_artifacts` accepts only files resolved beneath ignored
`.databricks/advanced-data`, with full SHA-256 and a 64 MiB per-file deployment cap.
These data inputs are explicitly separate from committed Python code provenance.
Tampering, path escapes and duplicate artifact destinations fail before upload.
Committed configuration/fixture/project code still comes from `approved_commit`.

```powershell
$advancedSettings = 'deployment/advanced-analytics-dev.json'
$advancedState = '.databricks/deployments/advanced-dev8.json'
.\.venv\Scripts\python.exe -m deployment.deploy build --settings $advancedSettings --state $advancedState
.\.venv\Scripts\python.exe -m deployment.deploy upload --settings $advancedSettings --state $advancedState
.\.venv\Scripts\python.exe -m deployment.deploy notebooks --settings $advancedSettings --state $advancedState
.\.venv\Scripts\python.exe -m deployment.deploy create-job --settings $advancedSettings --state $advancedState
.\.venv\Scripts\python.exe -m deployment.deploy run --settings $advancedSettings --state $advancedState
.\.venv\Scripts\python.exe -m deployment.deploy collect --settings $advancedSettings --state $advancedState
.\.venv\Scripts\python.exe -m deployment.deploy verify --settings $advancedSettings --state $advancedState
```

Build uses a fresh environment and committed extraction, runs the complete
committed unit suite, creates one consolidated wheel, independently verifies its
complete module inventory and exact Git source bytes, then tests a fresh base-only
installation. A second build into the same immutable artifact path is rejected;
reuse a successfully verified artifact or increment the version after packaged
changes. `collect` retrieves actual task results; call it after termination, then
`verify` requires successful untruncated structured results and rechecks every
remote artifact checksum. Local unit/Spark branch traces combine with actual strict
wheel runtime arcs through `deployment.coverage_report`; the original 90% policy
is retained.

Gold refresh is intentionally allowed only for ownership-marked tables within this
new development namespace. It is atomic per table, not across the model set. All
historical accepted tables, artifacts and edited workspace notebooks are preserved.
See [architecture and KPI dictionary](../docs/smart_city_gold_model.md) and the
advanced runtime report for the actual job/run, tables, counts and artifact receipt.
