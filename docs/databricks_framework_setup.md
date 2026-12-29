# Databricks framework verification

The current `0.2.0.dev3` development milestone uses the
[foundation/profiling setup and acceptance guide](foundation_profiling_milestone.md).
The earlier Step 1.4 artifact and owner evidence referenced below remain historical;
use its approved commit for the separate 0.1.0 verification notebooks.

These are repeatable manual verification instructions. The project owner reported
actual Databricks Serverless artifact verification and successful execution of both
Spark demonstrations on 24 December 2026. See the
[verification record](databricks_verification_record.md) for the supplied evidence,
environment, exact artifact identity and completed Step 1.4 acceptance checklist.
The documentation agent did not independently execute Databricks; local tests alone
do not imply workspace execution or permissions.

## Compatibility and prerequisites

Use Databricks Free Edition with standard Serverless compute and a Python 3.11+
environment. The framework uses standard-library Python only and produces a
`py3-none-any` wheel without native extensions or mandatory PySpark dependencies.
It needs no paid feature, cluster init script, persistent table or Databricks API call.

The documented Serverless environment 2 uses Python 3.11.10; environments 3â€“6
use Python 3.12.3. Environment 1 uses Python 3.10 and is outside this package's
supported range. Confirm the selected workspace environment before running.
See [Databricks environment versions](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/).

Local execution was verified on Python 3.12.10. The owner-reported runtime run used
Standard v2/Python 3.11.10. Its evidence supports that specific environment; it does
not establish verification across all Serverless versions. Detailed results and
the owner's subsequent confirmation of all acceptance outputs are maintained in
the verification record.

## Preferred: install the built wheel

1. Follow the local guide to build and inspect
   `packages/lakehouse_framework/dist/lakehouse_framework-0.1.0-py3-none-any.whl`.
2. Upload the wheel to an existing Workspace folder or Unity Catalog Volume where
   you have access. Do not commit the wheel to Git.
3. Open `notebooks/demos/framework_import_test.py` as a Databricks notebook and
   attach standard Serverless compute.
4. In the Environment side pane, choose a supported base environment. Under
   Dependencies, add the wheel's actual absolute Workspace or Volume path; Apply
   installs the dependency and restarts the Python process. Use the base wheel,
   without `[dev]`. Do not install PySpark separately.
5. Set `IMPORT_MODE = "wheel"` in the notebook's first Python cell. Leave
   `EXPECTED_VERSION = "0.1.0"`. Run all cells and confirm the strict verification
   success message and displayed installed-package path.

Strict mode requires installed distribution metadata and the expected module and
distribution versions. It rejects editable installs, source imports outside the
distribution, mixed cached imports and files that differ from wheel RECORD checksums.
Missing/invalid installations fail with corrective instructions; source fallback is
disabled. These checks establish installed-wheel provenance, but cannot prove a
same-version wheel is the latest local build. Use the local fresh-environment verifier
to compare the selected artifact byte-for-byte, then upload that exact wheel and
refresh the Databricks environment. Restart Python before changing import modes.

The Environment dependency workflow supports wheels stored in Workspace files
and Volumes. See [Configure the serverless environment](https://docs.databricks.com/aws/en/compute/serverless/dependencies).
For example, a Volume dependency has the shape below; replace the placeholders
with an existing location. This task does not create that Volume or its catalog.

```text
/Volumes/<catalog>/<schema>/<volume>/wheels/lakehouse_framework-0.1.0-py3-none-any.whl
```

For future scheduled components, install the same wheel in the task environment
and import the common utilities. Job definitions and bundle deployment are later work.

## Development from a Git folder

After the changes are available in your Databricks Git folder, open
`notebooks/demos/framework_import_test.py` there. No commit or push is performed
by this implementation task; synchronize through your normal review process.
For immediate manual testing, you can upload the built wheel and source-format
notebook directly instead.

With `IMPORT_MODE = "development"` (the default), the demo searches `Path.cwd()` and
its parents for `packages/lakehouse_framework/src/lakehouse_framework/__init__.py`.
It adds that source directory to `sys.path` only in this notebook's Python process.
It uses no hardcoded username, workspace path or local Windows directory.
This mode does not distribute code to Spark workers and is not a deployment method.

Development mode explicitly prefers checkout source, even if a wheel is installed.
It fails if a different copy is already cached; restart Python to clear those imports.
For wheel testing, select strict wheel mode after installing the artifact.
The notebook prints `lakehouse_framework.__file__` so the active source is visible.

Current working directory behavior is documented in
[Databricks working directory guidance](https://docs.databricks.com/aws/en/files/cwd-dbr-14).
If your environment's CWD is outside the Git folder, use the installed-wheel path;
the demo fails clearly when it cannot find a source checkout.

## What to verify manually

Run the following cells and record actual observations:

| Check | Expected result |
|---|---|
| Framework import | Version `0.1.0` and the intended import location |
| Strict wheel mode | Verification message, expected distribution and source checksums; no source fallback |
| ID generation | Distinct UUID run and batch IDs |
| ExecutionContext | Pipeline/component/source labels and UTC start time |
| File-format validation | `csv` accepted |
| Table identifier | Example three-part name accepted without accessing any object |
| Column normalization | `Record ID`, `DisplayName` become `record_id`, `display_name` |
| Diagnostic JSON | Nested `api_token` displays `[REDACTED]` |
| Controlled validation failure | Unsupported format raises and is caught as `ValidationError` |
| Existing Spark session | Two-row DataFrame displays records `(1, Alpha)` and `(2, Beta)` |
| Basic execution notebook | `git_connection_test.py` displays integers 1 through 5 |

The last two checks need a real Databricks session. A Python message does not prove
GitHub connectivity. Both notebooks preserve the existing `spark` session and
create only temporary in-memory DataFrames; no permanent tables or catalog objects
are created or modified.

You can inspect the actual Python version in a separate cell:

```python
import sys
print(sys.version)
```

## Troubleshooting

- **Installed dependency not visible:** in the Installed dependencies view, check
  whether the filter is set to Default. Select Notebook to inspect notebook-scoped
  dependencies. This resolved the visibility issue in the owner's recorded run;
  absence from the Default view alone did not indicate a failed installation.
- **Import fails:** check the wheel dependency installation logs, selected Python
  version and `lakehouse_framework.__file__`. Apply the dependency before running imports.
- **Wrong source/version:** confirm `IMPORT_MODE` is set to the intended mode.
  Restart Python after changing dependencies or source selection. Rebuilt wheels
  with the same version can be cached; refresh the notebook environment when testing
  this `0.1.0` development build. Future released changes should increment the version.
- **No source checkout found:** run development mode from the Git folder, or install
  the wheel and select wheel mode.
- **Wheel location is unreadable:** use an existing Workspace/Volume location you
  can read and an actual absolute path, not a placeholder.
- **`spark` unavailable:** run the demo in a Databricks Python notebook attached to
  Serverless. Do not create a local Spark session to bypass this verification.
- **Validation rejects a legitimate quoted SQL name:** the foundation intentionally
  supports a conservative simple-name subset; broader SQL grammar is future work.

Record the environment version, Python version, imported file path and actual cell
results when the manual verification is complete. Update the acceptance checklist
in the verification record only for supplied or confirmed results. The owner
confirmed all remaining strict-wheel and diagnostic/helper checks on 24 December
2026, completing Step 1.4 acceptance. Preserve that evidence when repeating this guide.
Do not mark all of Phase 1 done: configuration, logging and other foundation work
still remain. Step 1.5 has not started.
