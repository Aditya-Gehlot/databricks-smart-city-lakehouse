# Incremental ingestion runtime verification ? 29 December 2026

Actual execution and artifact verification passed. All inputs for this milestone
are synthetic. The earlier dev3 public NYC sample remains separately labeled and
unchanged. This record does not claim production readiness or exactly-once ingestion.

## Baseline, execution and artifact

- Baseline branch: `feature/foundation-discovery-profiling`.
- Pushed clean baseline: `0b9f48be015188e00a3a06a349d89fc84d04a828`.
- New branch: `feature/incremental-ingestion-recovery`.
- Job: `226606687727516`; run: `450270178703465`.
- [Successful Serverless run](https://dbc-55a80da0-202b.cloud.databricks.com/?o=7474654410532212#job/226606687727516/run/450270178703465).
- Parent and task state: SUCCESS, with untruncated structured notebook evidence.
- Actual runtime: Python `3.11.10`, Spark `4.2.0`, Serverless environment 2.
- Package: `0.2.0.dev4`; `39` source-verified installed modules.
- Local wheel: `packages/lakehouse_framework/dist/incremental-0.2.0.dev4-f58a20f5/lakehouse_framework-0.2.0.dev4-py3-none-any.whl`.
- Wheel bytes: `57802`.
- SHA-256: `4dbd3d893d148992ece44df38c8a3b5d58ed2d07001de9a958852205b8b116e4`.
- Immutable snapshot SHA-256: `1117bb539b0acedaf2321567831d0b0bc68d4781766dfa0930c73f1b2809b83f`.
- Remote directory: `/Volumes/smartcity_dev/config/framework_artifacts/wheels/incremental-0.2.0.dev4-f58a20f5`.
- `8` uploads passed checksum read-back before execution and again after it.
- Wheel/module origins, installed bytes, complete module inventory and configuration loading passed.
- Source is a checksummed development snapshot based on the baseline above;
  the manifest does not label that baseline as the new artifact's approved commit.

The final framework source commit is `5b8703ed0805f2f8a1a8b369244ebc8876cedb57`.
All 39 module paths and source contents correspond to Git: 35
are byte-identical and the remaining 4 differ only by Git CRLF-to-LF
normalization. The receipt records both hashes per module. The deployed wheel
and its snapshot retain their original byte hashes; no same-version rebuild occurred.

The unique wheel contains all components together. Historical 0.1.0/dev2/dev3
artifacts are preserved. No schedules, permissions, production objects or unrelated
tables were changed. SDK read-back confirmed all 16 tables are Delta; the job is
Serverless, unscheduled and limited to one concurrent run.

## Actual scenarios and counts

| Scenario | Source records for eligible input | New Bronze | Rejected | Skipped files | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| First new JSON file | 4 | 4 | 0 | 0 | SUCCEEDED |
| Same unchanged file | 0 selected | 0 | 0 | 1 | SKIPPED, total stays 4 |
| Same content at a new path | 4 | 4 | 0 | 1 | New path identity, total 8 |
| Changed original under reject policy | No write | 0 | 0 | ? | Controlled failure, total stays 8 |
| Explicit process_new_version | 4 | 4 | 0 | 1 | SUCCEEDED, total 12 |
| Authorized selected-file replay | 4 | 4 | 0 | 0 | New linked attempt/run/batch, total 16 |
| Mixed JSON Lines quarantine | 4 | 2 | 2 | 0 | PARTIAL_SUCCESS; 2 safe quarantine records |
| Strict malformed file | 2 fixture lines | 0 | No row quarantine | 0 | FAILED before write; no false success |
| Explicit retry with quarantine policy | 2 | 1 | 1 | 0 | New attempt links failed attempt, retry_count 1 |
| Actual write then tracker outage | 4 | 4 once | 0 | 0 | Last durable state WRITE_INTENT; retry blocked |
| Authorized post-write recovery | Original attempt | 0 additional | 0 | ? | Counts matched, original control state completed |
| Repeat after recovery | 0 selected | 0 | 0 | 1 | SKIPPED; total stays 4 |
| Terminal audit outage and repair | 4 | 4 once | 0 | 0 | Success withheld until correlated repair audit |
| Deliberate short physical write | Expected 4 | Actual 3 | 0 | 0 | MISMATCH, RECONCILIATION_REQUIRED retained |
| Simulated pre-write interruption | No prior data write | 4 on later retry | 0 | 0 | Explicit recovery closes FAILED, retry linked |
| Empty JSON input | 0 | 0 | 0 | 0 | Balanced reconciliation and successful control completion |
| Existing CSV append regression | 4 | 4 | 0 | ? | Original append contract passes |
| Existing Parquet append regression | 4 | 4 | 0 | ? | Original append contract passes |

The strict malformed-file count describes the fixture, not a fabricated successful
parser metric: that first execution failed without a processed-record success.
Pre-write interruption, tracker/audit outages and the partial write are explicitly
injected acceptance scenarios. Their subsequent Spark/Delta operations and reported
physical counts are actual runtime results.

Intentional replay and accepted changed versions append full files. Same-content
files at different paths are distinct identities. This is file-level repeat
suppression for unchanged successful paths, not business-row deduplication.

## Created Delta tables

All names are unique to this acceptance deployment. No table was dropped or replaced.

| Role | Fully qualified table | Actual rows |
| --- | --- | ---: |
| `audit` | `smartcity_dev.config.acceptance_incremental_20261229t091935z_6f387586_audit` | 44 |
| `registry` | `smartcity_dev.config.acceptance_incremental_20261229t091935z_6f387586_registry` | 11 |
| `profiles` | `smartcity_dev.config.acceptance_incremental_20261229t091935z_6f387586_profiles` | 11 |
| `tracker` | `smartcity_dev.config.acceptance_incremental_20261229t091935z_6f387586_tracker` | 73 |
| `reconciliation` | `smartcity_dev.config.acceptance_incremental_20261229t091935z_6f387586_reconciliation` | 21 |
| `quarantine` | `smartcity_dev.quarantine.acceptance_incremental_20261229t091935z_6f387586_records` | 3 |
| `main` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_main` | 16 |
| `mixed` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_mixed` | 2 |
| `retry` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_retry` | 1 |
| `late` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_late` | 4 |
| `audit_failure` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_audit_failure` | 4 |
| `mismatch` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_mismatch` | 3 |
| `empty` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_empty` | 0 |
| `csv` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_csv` | 4 |
| `parquet` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_parquet` | 4 |
| `interrupted` | `smartcity_dev.bronze.acceptance_incremental_20261229t091935z_6f387586_interrupted` | 4 |

The main and mixed Bronze tables have the explicit business schema
`request_id BIGINT, borough STRING, complaint_type STRING`, plus eight ingestion
metadata fields including `_lh_attempt_id`. The actual full schemas are retained
in the receipt. Quarantine contains 11 safe metadata/reason/remediation fields,
with no unrestricted raw payload field. CSV/Parquet regression schemas are also
recorded in the notebook output.

## Reconciliation, audits and unresolved test data

Actual reconciliation records: 21, comprising 19 MATCHED and 2 MISMATCH. Both
mismatches refer to the intentionally short four-versus-three write and its
explicit recovery inspection. No missing row was guessed or blindly appended.

Actual audit events: 44. There are 22 historical start events and 22 terminal
events: 12 success, 2 partial_success and 8 failed. The `running` rows are retained
start history, not 22 open executions. Tracker history contains 73 events; registry
contains 11 snapshots (10 final registered datasets); profiling contains 11 snapshots.

The retained fault attempt is `2f926bbe-4bf4-4dcf-b821-e70c6e63f086`.
It correctly remains RECONCILIATION_REQUIRED with expected 4 and actual 3 rows.
That isolated synthetic table requires investigation before any replay or repair;
it is an expected acceptance outcome, not an unresolved defect in the delivered
pipeline. Automatic row-level repair and deletion are intentionally not performed.

## Implementation and quality

New framework modules and the integration extension are:
- `packages/lakehouse_framework/src/lakehouse_framework/ingestion/tracking.py`
- `packages/lakehouse_framework/src/lakehouse_framework/ingestion/reconciliation.py`
- `packages/lakehouse_framework/src/lakehouse_framework/ingestion/quarantine.py`
- `packages/lakehouse_framework/src/lakehouse_framework/ingestion/delta.py`
- `packages/lakehouse_framework/src/lakehouse_framework/ingestion/incremental.py`
- `packages/lakehouse_framework/src/lakehouse_framework/ingestion/batch.py`

Other delivery files include `test_incremental_ingestion.py`,
`tests/test_spark_incremental.py`, the independent acceptance notebook,
`deployment/incremental-dev.json`, the synthetic dataset template and three
synthetic fixtures. Deployment code only adds the new notebook kind and its tests;
the approved build/upload/Jobs/result collection workflow is reused.

- Fresh isolated framework suite: **1,101 passed**.
- Deployment contracts: **32 passed**.
- Real local Spark regressions and new parsing/projection tests: **20 passed**.
- Ruff, formatting, pip dependency checks and Git whitespace checks passed.
- Base wheel verification runs in a fresh environment without Spark/SDK dependencies.
- New failure-window tests cover parser failure, uncertain writer outcome,
  tracker failure after a real orchestration write boundary, mismatch,
  source mutation guards, audit failure and original-attempt validation before skip.
- Actual Serverless notebook assertions, all eight remote artifact checks and
  all 39 installed module checks passed.

The consolidated review corrected original-attempt validation before skip,
sequence ordering for history, source-mutation recovery guards and policy
validation. Previously accepted foundations were not repeatedly reimplemented.

## Guarantees, project roadmap and remaining work

See [the API and failure-window contracts](incremental_ingestion.md). Operators
must serialize all writers for a dataset/destination and stop old writers before
authorized recovery. `max_concurrent_runs=1` applies to this job, not every other
job. Data/control commits remain separate. Reconciliation is count-level only.

Phase 1 and the requested Phase 2 scope remain delivered and Databricks-verified.
Phase 3 has an initial repeat-aware batch engine, tracking, replay/recovery and
count reconciliation. Phase 4 has a working incremental synthetic Bronze pipeline.
Both broader phases remain partial. Initial JSON Lines quarantine is verified;
Phase 5 quality rules and controlled remediation remain planned/partial. CSV and
Parquet row quarantine, REST, streaming, Auto Loader, schema evolution, distributed
writer coordination and automatic row-level recovery remain future work.

No blocking issue prevents the scoped pipeline delivery. Remaining manual activity
is reviewing the preserved interactive workspace Git notebook edits before any
Git-folder synchronization. Automated deployment remains independent. The isolated
mismatch test output is retained for investigation; no destructive cleanup is needed.
Recommended next milestone: focused data-quality contracts and controlled
quarantine remediation with representative source-specific rules.

## Workspace Git preservation

The final read-only Serverless diagnostic passed. The workspace folder remains on
`develop` at `9cfb5b51da0e3548b9d31ff7c233eefd4e6d46f2`, with the same two edited
notebooks: `configuration_framework_test.py` and `git_connection_test.py`. Both
current export hashes exactly match their preserved pre-implementation copies.
No fetch, merge, checkout, reset or force update was performed in that folder.
[Read-only diagnostic run](https://dbc-55a80da0-202b.cloud.databricks.com/?o=7474654410532212#job/405647146436233/run/148033981200683).

GitHub feature-branch delivery is separate from this intentionally pending workspace
Git-folder synchronization. Review the preserved environment metadata/historical
version edits before choosing a workspace branch and reconciling them. Independent
Serverless notebooks and Jobs already work without that manual action.

Documentation and roadmap updates were written after runtime execution. They do
not rebuild or replace the immutable wheel or alter its captured source manifest.

## Evidence and Git delivery

[Sanitized machine-readable receipt](../deployment/evidence/incremental-2026-12-29.json)
contains actual notebook results, source manifest, checksums, table metadata and
workspace preservation checks. Original deployment state/logs remain ignored.

Completed baseline work was pushed as six logical commits. New work is committed
as separate versioning, reusable control contracts, integrated state-machine/tests,
Serverless acceptance/deployment and delivery-documentation changes. Final commit
hashes and remote tracking verification are reported in the delivery response.
The documentation commit's hash can also be resolved with
`git log -1 --format=%H -- docs/incremental_runtime_verification.md`.


| Branch | Commit | Logical change |
| --- | --- | --- |
| `feature/foundation-discovery-profiling` | `70b11187b80f7d585f4affb78ab3289fe991f52f` | feat: automate Databricks deployment and runtime verification |
| `feature/foundation-discovery-profiling` | `79fbad3aa08cc244fea90545bb5ba2b479d4d873` | docs: record Step 1.5 automated Databricks acceptance |
| `feature/foundation-discovery-profiling` | `b4d7c6a6ed954a4502d181f5051f61f0a646ba1f` | feat: integrate audit, registry, discovery and Spark profiling foundations |
| `feature/foundation-discovery-profiling` | `7806d911d8ab586bcfc387eb657c9d4b42d30103` | feat: add configuration-driven batch file ingestion |
| `feature/foundation-discovery-profiling` | `4ac12ee5eedcd1dd4d569256b6cb24f76617b8c5` | feat: implement Smart City Bronze Delta pipeline |
| `feature/foundation-discovery-profiling` | `0b9f48be015188e00a3a06a349d89fc84d04a828` | docs: record Bronze runtime verification and project roadmap |
| `feature/incremental-ingestion-recovery` | `a6e465b351ce3e28b1a557f3c774be43184f28db` | build: introduce framework development version 0.2.0.dev4 |
| `feature/incremental-ingestion-recovery` | `7d9a753be086e964b45507ef64363c9db76e9c60` | feat: add file tracking, reconciliation and quarantine contracts |
| `feature/incremental-ingestion-recovery` | `b759c73a5c4e751b27ed383ceef93c34bedff282` | feat: integrate incremental ingestion with replay and recovery |
| `feature/incremental-ingestion-recovery` | `5b8703ed0805f2f8a1a8b369244ebc8876cedb57` | test: deploy incremental ingestion acceptance on Serverless |

The final documentation commit is separate; its hash and the verified remote push status are supplied in the delivery response. Foundation/profiling shared imports, tests and dev3 packaging were grouped to preserve their dependencies. The new write-intent/recovery state machine and shared failure-window tests are similarly committed together.
