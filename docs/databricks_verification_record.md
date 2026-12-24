# Step 1.4 Databricks verification record

## Objective and evidence ownership

Verify the approved reusable framework wheel on Databricks Free Edition Serverless,
record its artifact identity and both Spark demonstrations, and assess Step 1.4
acceptance. Package version remains `0.1.0`; Step 1.5 has not started.

The project owner supplied the Databricks environment details and execution results
below for **24 December 2026**. These are owner-reported results from actual web
workspace execution, not an independent Databricks run by the documentation agent.
No screenshots, exported cell results or complete runtime logs were supplied.

**Current milestone status: Step 1.4 completed on 24 December 2026.** The local
review, supplied artifact and Spark results, and the project owner's subsequent
confirmation satisfy all acceptance checks below. Phase 1 remains in progress.

## Repository baseline

| Item | Verified value |
|---|---|
| Branch | `develop` |
| Approved implementation commit | `9f5d4e2dcb77dde843911679d8fa705326b18dc5` |
| Commit subject | `fix: sanitize metadata copy failures and preserve pathlib semantics` |
| Local HEAD at start of documentation work | Approved commit |
| Working tree at start | Clean |
| GitHub `refs/heads/develop` | Approved commit, confirmed by read-only remote query on 24 December 2026 |

The live remote branch was queried directly; this does not imply that a local
remote-tracking reference was refreshed. This record and related documentation
changes will be subsequent to the approved implementation commit.

## Local verification evidence

The final independent local review reported **APPROVED FOR DATABRICKS VERIFICATION**.
The following are recorded review/preparation results, not newly executed tests in
this documentation task. See [local development records](local_development_setup.md)
for the historical verification details.

| Check | Recorded result |
|---|---|
| Unit tests | 454 passed; zero failed; zero skipped |
| Findings F1–F5 and N1–N2 | All seven resolved |
| Common-module line coverage | 100%: 333/333 executable statements |
| Common-module branch coverage | 100%: 136/136 branches |
| Ruff lint and formatting | Passed |
| Isolated wheel build | Passed |
| Fresh wheel installation and verifier | Passed |
| Packaged source | All 16 Python modules matched approved committed source bytes |
| Mandatory third-party runtime dependencies | None |

## Manual Databricks environment

All entries in this section were supplied by the project owner.

| Setting | Actual reported value |
|---|---|
| Execution date | 24 December 2026 |
| Platform | Databricks Free Edition |
| Compute | Serverless |
| Base environment | Standard v2 |
| Python runtime | 3.11.10 |
| Memory | Standard 16 GB |
| Accelerator | None |
| Git branch | `develop` |
| Framework source commit | `9f5d4e2` |
| Catalog | `smartcity_dev` |
| Schema | `config` |
| Volume | `framework_artifacts` |

## Approved artifact identity

| Item | Value |
|---|---|
| Distribution | `lakehouse-framework` |
| Package version | `0.1.0` |
| Filename | `lakehouse_framework-0.1.0-py3-none-any.whl` |
| Wheel size during local preparation | 15,176 bytes |
| Installed import location reported by owner | Serverless environment, under `site-packages/lakehouse_framework/__init__.py` |

The full environment-specific absolute import path was not supplied; the record
intentionally preserves only the location detail actually reported.

The actual Volume path is this single continuous path:

```text
/Volumes/smartcity_dev/config/framework_artifacts/wheels/approved-9f5d4e2-ab42a470/lakehouse_framework-0.1.0-py3-none-any.whl
```

Approved SHA-256:

```text
129bb40b6a5b4cea6e894af91b270bc245ebb71d217a95682c7a4b81148fc6e5
```

The owner reported a matching uploaded-wheel checksum and a comparison of all 16
installed modules with the approved wheel. Together with the local committed-source
comparison, this identifies the approved artifact rather than relying on version
equality alone. The uploaded file's size was not separately reported as measured in
Databricks.

## Supplied execution evidence

### Artifact verification

The project owner supplied this output:

```text
Python version: 3.11.10
Package version: 0.1.0
Wheel checksum verification: PASSED
All 16 installed modules match the approved wheel.
FRAMEWORK ARTIFACT VERIFICATION: PASSED
```

### Framework demonstration

The owner reported that `notebooks/demos/framework_import_test.py` displayed:

| record_id | display_name |
|---|---|
| 1 | Alpha |
| 2 | Beta |

This records the reported two-row Spark demonstration. The remaining notebook
acceptance outputs were subsequently confirmed by the project owner below.

### Basic execution demonstration

The owner reported that `notebooks/demos/git_connection_test.py` printed the project
identification messages and displayed Spark range values **1 through 5**.

Both Spark demonstrations therefore have owner-reported successful runtime results.
The basic notebook demonstrates Python and Spark execution; it is not an independent
GitHub connectivity test.

### Owner confirmation of remaining notebook checks

On 24 December 2026, the project owner answered **"All listed checks passed"** to
the explicit confirmation question covering:

- The strict wheel success message, without source fallback.
- Distinct run/batch IDs and UTC execution-context time.
- CSV format and example three-part table-name validation outputs.
- Normalized column names (`record_id`, `display_name`).
- Nested `api_token` shown as `[REDACTED]` in diagnostic JSON.
- The controlled unsupported-format `ValidationError`.

These results are recorded as owner-confirmed passes. Separate raw cell outputs
were not supplied for these checks, so no additional execution transcript is
invented. This confirmation supplements the artifact output and Spark results
already supplied; it is not an independent rerun by the documentation agent.

## Installation troubleshooting observed

The installed dependency was initially not visible because the **Installed**
dependencies view was filtered to **Default**. Switching that filter to **Notebook**
displayed the installed dependency. A missing entry in the Default view alone did
not indicate installation failure in this run.

## Step 1.4 acceptance checklist

The runtime checks below follow the existing
[manual verification guide](databricks_framework_setup.md#what-to-verify-manually).

- [x] Approved source commit and local/remote branch synchronization recorded.
- [x] Local review approved; seven findings resolved; tests, coverage and packaging passed.
- [x] Owner reported supported Serverless environment and Python 3.11.10.
- [x] Owner reported framework version `0.1.0` and an installed-environment import.
- [x] Owner reported uploaded-wheel SHA-256 verification passed.
- [x] Owner reported all 16 installed modules matched the approved wheel.
- [x] Owner reported both Spark demonstrations passed.
- [x] Owner confirmed strict wheel mode ran and printed its success message without source fallback.
- [x] Owner confirmed distinct run and batch IDs and UTC execution-context time.
- [x] Owner confirmed CSV format and example three-part table-name validation outputs.
- [x] Owner confirmed normalized column-name output (`record_id`, `display_name`).
- [x] Owner confirmed nested `api_token` was `[REDACTED]` in diagnostic JSON.
- [x] Owner confirmed unsupported-format validation raised and was caught as `ValidationError`.

All mandatory acceptance checks are satisfied using the recorded local review,
supplied runtime evidence and explicit owner confirmation. No outstanding Step 1.4
closure requirement remains. Raw outputs for the six later-confirmed checks and
the full absolute import path are not retained; those are evidence-detail limitations,
not unfulfilled acceptance checks under this owner-confirmation workflow.

## Known limitations

- Evidence is project-owner testimony and supplied text, not independent workspace
  access, captured screenshots or a complete execution log.
- This run covers the reported Free Edition Standard v2/Python 3.11.10 environment,
  not every supported Databricks environment or Python version.
- Key-based masking does not detect secrets in arbitrary text; retained metadata is
  unmasked. Explicit exception-context introspection remains possible as documented.
- Path checks validate syntax, not existence, permissions or containment.
- Demonstration notebook source contains no permanent-table creation. No production
  pipeline, ingestion engine, logging persistence or configuration framework was
  verified by these demonstrations.
- A checksum establishes artifact identity; package version alone does not identify
  a same-version rebuild.

## Milestone decision and next-step boundary

**Step 1.4: completed and formally closed on 24 December 2026**, based on approved
implementation commit `9f5d4e2`, the local review, supplied manual Databricks evidence
and explicit owner confirmation of all remaining notebook checks.

Phase 0 and Steps 1.1–1.3 remain completed, using the project owner's supplied
milestone status. Phase 1 remains in progress. Step 1.5, **Configuration Management
Framework**, is not started; Phases 2–13 remain planned.

With Step 1.4 closed, a separately authorized Step 1.5 may define generic configuration
models, supported loading interfaces, validation, environment selection, safe
diagnostics and focused tests. Smart City values belong under
`projects/smart_city/configs/`, not in reusable framework defaults. Agree the loading
format and precedence before implementation. Ingestion, logging persistence,
pipelines, audit tables and deployment automation remain outside that step's scope.
