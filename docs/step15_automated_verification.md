# Step 1.5 automated Databricks acceptance — 29 December 2026

Step 1.5 framework runtime verification passed on the supplied Databricks
workspace. Git-folder synchronization remains pending because existing workspace
notebook edits were preserved. These are separate outcomes.

The verification used approved commit
`9cfb5b51da0e3548b9d31ff7c233eefd4e6d46f2`, package version `0.1.0`.
The newer local `0.2.0.dev1` development source and its wheel were not deployed.

Evidence: [machine-readable receipt](../deployment/evidence/step15-2026-12-29.json).
Automation: [deployment guide](../deployment/README.md).

## Connection and capabilities observed

| Check | Actual result |
| --- | --- |
| CLI | Databricks CLI v1.33.0 |
| Python SDK | Official `databricks-sdk==0.180.0` |
| Authentication | Existing `smartcity-dev` profile; `databricks-cli` OAuth authentication; OS keyring token storage |
| Workspace | `https://dbc-55a80da0-202b.cloud.databricks.com` |
| Current-user API | Authenticated and active |
| Catalog listing | `metastore`, `samples`, `smartcity_dev`, `system`, `workspace` |
| Development schemas | `audit`, `bronze`, `checkpoints`, `config`, `default`, `gold`, `information_schema`, `landing`, `quarantine`, `silver` |
| Artifact Volume | Existing managed `smartcity_dev.config.framework_artifacts` |
| Files API | Directory listing, upload of missing files, download and SHA-256 comparison succeeded |
| Workspace API | Directory creation and independent Python notebook imports succeeded |
| Jobs API | List, create, run, get-run and per-task get-run-output succeeded |
| One-time Jobs | Additional read-only Git inspection submitted and completed successfully |
| Serverless | Explicit environment version `2`; Python `3.11.10`; framework wheel and `PyYAML==6.0.5` installed successfully |
| Git folders | Modern Git CLI folder found through workspace metadata and inspected from Serverless |
| Bundles | Development-only template validated successfully; not deployed |

The Repos API returned an empty list even though the modern Git CLI folder
exists. Workspace directory metadata identified it correctly. No permission
changes, schedules, classic compute or production deployment were attempted.
No authentication token or secret was copied into deployment settings, notebooks
or evidence.

## Approved artifacts

Local approved wheel:

```text
D:\DataEngineering\databricks-smart-city-lakehouse\packages\lakehouse_framework\dist\approved-step15-9cfb5b5-a8af3caa\lakehouse_framework-0.1.0-py3-none-any.whl
```

Size: **24,194 bytes**. SHA-256:

```text
477a95a7c90286cbb43960537581b9c92a09838d9cbc69c3eca29adbd088b654
```

Remote artifact directory:

```text
/Volumes/smartcity_dev/config/framework_artifacts/wheels/approved-step15-9cfb5b5-a8af3caa/
```

Eight files were verified by remote read-back and SHA-256 comparison:

```text
lakehouse_framework-0.1.0-py3-none-any.whl
artifact_manifest.json
configs/base.json
configs/datasets/nyc_311.json
configs/datasets/nyc_taxi.yaml
configs/environments/dev.json
configs/environments/test.json
configs/environments/prod.json
```

The complete inventory and exact bytes of all **24** packaged Python modules
matched raw Git blobs from the approved commit. Configurations were also extracted
from that commit, preserving their relative paths. Existing identical remote
files were reused; differing files could not be overwritten. Remote checksums
were checked again after execution. Historical artifact manifests remain intact;
their original pending-runtime statements are build-time history. This separate
receipt records the subsequent actual execution.

## Actual Serverless execution

Job ID: **280924898984056**. Run ID: **215065130559131**.

[Open the completed verification run](https://dbc-55a80da0-202b.cloud.databricks.com/?o=7474654410532212#job/280924898984056/run/215065130559131).

The parent run terminated with `result_state=SUCCESS`. Every task returned
non-truncated structured notebook output with `status=passed`:

| Task | Task run ID | Verified behavior |
| --- | --- | --- |
| `configuration` | `1059167682088386` | Committed configuration demo: strict installed distribution, precedence, unresolved/redacted secret references, expected validation error and independent-project example |
| `foundation` | `890398792155308` | Committed foundation demo in strict wheel mode, distinct run/batch IDs, normalized column names, redacted token metadata, controlled validation error and actual two-row Spark DataFrame |
| `acceptance` | `943210950123227` | Remote checksums, installed version/origins, all 24 installed modules matching archive/manifest, JSON and YAML templates and environment/runtime overrides |
| `git_connection` | `373915391551303` | Committed Git-connection smoke notebook, actual five-row Spark range and Git-folder inspection; synchronization safely skipped for dirty state |

Representative actual acceptance result:

```json
{
  "status": "passed",
  "check": "acceptance",
  "approved_commit": "9cfb5b51da0e3548b9d31ff7c233eefd4e6d46f2",
  "version": "0.1.0",
  "python": "3.11.10",
  "yaml_version": "6.0.5",
  "module_count": 24,
  "wheel_sha256": "477a95a7c90286cbb43960537581b9c92a09838d9cbc69c3eca29adbd088b654",
  "verified_files": 8
}
```

The actual imported package location was:

```text
/local_disk0/.ephemeral_nfs/envs/pythonEnv-121c7971-c5a8-4802-8ef4-8c7f4c7bf5b7/lib/python3.11/site-packages/lakehouse_framework/__init__.py
```

Both `nyc_311.json` and `nyc_taxi.yaml` produced the expected batch sizes:
development `100`, test `10`, runtime override `7`; the production template stayed
disabled. These checks parsed templates only. They did not read example data,
resolve credentials or write tables.

Independent verification notebooks remain at:

```text
/Shared/smartcity_dev_verification/20261229T063744Z-dd0daf44/
```

The job has no schedule, no notification destinations and no permission changes.
Tasks execute serially with explicit Serverless dependencies. No Databricks
runtime assertion failed in this execution.

## Git synchronization and remaining manual activity

The additional read-only inspection run **411807092685237** also succeeded.
It confirmed:

- Folder: `/Workspace/Users/[workspace-user]/databricks-smart-city-lakehouse`.
- Branch: `develop`; checked-out HEAD is the approved commit.
- Origin: `github.com/Aditya-Gehlot/databricks-smart-city-lakehouse`.
- Uncommitted changes exist in `notebooks/demos/configuration_framework_test.py`
  and `notebooks/demos/git_connection_test.py`.

The initial integration task compared origin URL strings literally and reported a
mismatch. The read-only diagnostic normalized the optional `.git` suffix and
confirmed the expected repository. The original task output is retained intact
in the receipt; the subsequent inspection records this clarification.

Synchronization status is `blocked_existing_changes_preserved`. No fetch, merge,
reset, clean, stash, commit or push was performed against this dirty folder.
Review and preserve the two notebook edits before a future pull. The approved
commit is already checked out, and all framework verification ran independently,
so no additional manual wheel upload or notebook verification is needed for
Step 1.5 acceptance.

## Local automation validation

- **27** deployment contract tests passed.
- Ruff lint and formatting checks passed.
- The fresh committed-source build ran **1,004** approved package tests successfully
  in its own isolated development environment.
- That new wheel passed the existing `verify_wheel.py` workflow, including a fresh
  base-only installation, source-aware comparison of 24 modules, configuration
  smoke checks and `pip check`.
- The local deployment environment also passed `pip check`.
- The future development bundle passed `databricks bundle validate` with no warnings.

The separate builder validation wheel is at:

```text
D:\DataEngineering\databricks-smart-city-lakehouse\.databricks\deployments\20261229T064150Z-f16d3728\fresh-build-89a6704e\lakehouse_framework-0.1.0-py3-none-any.whl
```

Its SHA-256 is
`ea2ff77c7e6d4f3d071208aaaa65bcc8e1e4cf2b878eb865c86eb00027590f2c`.
It validates the reusable builder and was not substituted for the approved wheel
in the Databricks run. Separate builds can have different archive checksums while
their source inventories and module bytes match.

The builder initially encountered Windows shared-temp access restrictions and
then detected mixed local `0.2.0.dev1` distribution metadata while testing `0.1.0`
source. Repository-local temporary files and a dedicated build/test virtual
environment corrected both issues without changing framework source.

## Acceptance checklist

- [x] CLI, OAuth profile and workspace connectivity verified.
- [x] Development catalog, schemas, Volume and supported workspace APIs inspected.
- [x] Approved commit, wheel checksum and complete module inventory verified.
- [x] Eight artifacts remotely read back and checksummed; history preserved.
- [x] Independent notebooks and an unscheduled Serverless job created.
- [x] Configuration, strict-wheel foundation, JSON/YAML and Spark checks passed.
- [x] Actual task results and import locations collected and saved.
- [x] Reusable build, deploy, execute, collect and verify commands exercised.
- [x] Future bundle template validated without deployment.
- [ ] Review and preserve existing workspace Git edits before synchronization.

Recommended next milestone: independently review the current local foundation,
discovery and profiling implementation, then extend these runtime contracts to
verify its Delta registry/audit adapters in `smartcity_dev` before starting
production ingestion work. This deployment did not begin that next milestone.
