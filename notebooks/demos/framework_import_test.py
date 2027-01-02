# Databricks notebook source
# MAGIC %md
# MAGIC # Framework foundation verification
# MAGIC Run on Databricks Serverless with Python 3.11+. This notebook creates no tables.
# MAGIC **Preferred:** build the wheel locally, upload it to an existing Workspace
# MAGIC folder or Volume, add its path in the notebook Environment dependencies,
# MAGIC then Apply. Install the base wheel without development extras or PySpark.
# MAGIC See `docs/databricks_framework_setup.md` for the full walkthrough.
# MAGIC Set `IMPORT_MODE = "wheel"` below to verify an installed distribution strictly.
# MAGIC The default `"development"` mode loads source from this Git folder explicitly.
# MAGIC Restart Python before changing modes to clear previously imported modules.
# MAGIC Development imports are only for this Python process, not distributed workers.

# COMMAND ----------

import base64
import hashlib
import importlib.metadata
import json
import sys
from pathlib import Path

# Change to wheel after installing the wheel and restarting Python.
IMPORT_MODE = "development"
EXPECTED_VERSION = "0.2.0.dev8"

if IMPORT_MODE not in {"development", "wheel"}:
    raise ValueError('IMPORT_MODE must be "development" or "wheel".')

if IMPORT_MODE == "development":
    working_directory = Path.cwd()
    for candidate in (working_directory, *working_directory.parents):
        source_directory = candidate / "packages" / "lakehouse_framework" / "src"
        if (source_directory / "lakehouse_framework" / "__init__.py").is_file():
            sys.path.insert(0, str(source_directory))
            print("Development import: using framework source from the Git folder.")
            break
    else:
        raise ModuleNotFoundError(
            "Install the framework wheel or run this notebook inside the repository Git folder."
        )
    import lakehouse_framework

    if (
        Path(lakehouse_framework.__file__).resolve()
        != (source_directory / "lakehouse_framework" / "__init__.py").resolve()
    ):
        raise RuntimeError(
            "Another framework copy is already imported. Restart Python and rerun."
        )
else:
    try:
        distribution = importlib.metadata.distribution("lakehouse-framework")
    except importlib.metadata.PackageNotFoundError:
        raise RuntimeError(
            "Wheel mode requires lakehouse-framework. Add the wheel in Environment dependencies, "
            "Apply, restart Python, and rerun. Source fallback is disabled."
        ) from None
    direct_url = json.loads(distribution.read_text("direct_url.json") or "{}")
    if direct_url.get("dir_info", {}).get("editable"):
        raise RuntimeError(
            "Wheel mode rejects editable installs. Install the built wheel and restart."
        )
    import lakehouse_framework

    if (
        distribution.version != EXPECTED_VERSION
        or lakehouse_framework.__version__ != EXPECTED_VERSION
    ):
        raise RuntimeError(
            "Unexpected framework version. Install the expected wheel and restart."
        )
    source_records = [
        entry
        for entry in distribution.files or ()
        if str(entry).startswith("lakehouse_framework/") and str(entry).endswith(".py")
    ]
    if not source_records:
        raise RuntimeError(
            "Distribution source records are missing. Reinstall the wheel and restart."
        )
    for entry in source_records:
        installed_path = Path(distribution.locate_file(entry)).resolve()
        if not entry.hash or entry.hash.mode != "sha256":
            raise RuntimeError(
                "Wheel source checksums are missing. Rebuild and reinstall the wheel."
            )
        digest = base64.urlsafe_b64encode(
            hashlib.sha256(installed_path.read_bytes()).digest()
        )
        if digest.rstrip(b"=").decode("ascii") != entry.hash.value:
            raise RuntimeError(
                "Installed source differs from wheel records. Reinstall and restart."
            )
    expected_origin = Path(
        distribution.locate_file("lakehouse_framework/__init__.py")
    ).resolve()
    if Path(lakehouse_framework.__file__).resolve() != expected_origin:
        raise RuntimeError(
            "Imported source is outside the wheel distribution. Restart Python."
        )
    for module_name, module in tuple(sys.modules.items()):
        if (
            module_name.startswith("lakehouse_framework.")
            and getattr(module, "__file__", None)
            and (
                not Path(module.__file__)
                .resolve()
                .is_relative_to(expected_origin.parent)
            )
        ):
            raise RuntimeError(
                "Mixed framework imports detected. Restart Python and rerun."
            )
    print("Strict installed wheel verification passed. No source fallback was used.")

# COMMAND ----------

import lakehouse_framework
from lakehouse_framework.common import (
    ExecutionContext,
    generate_batch_id,
    generate_run_id,
    normalize_column_names,
)
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.validators import (
    validate_file_format,
    validate_table_identifier,
)

print("Framework version:", lakehouse_framework.__version__)
print("Imported from:", lakehouse_framework.__file__)
run_id = generate_run_id()
batch_id = generate_batch_id()
print("Run ID:", run_id)
print("Batch ID:", batch_id)

# COMMAND ----------

# MAGIC %md
# MAGIC These names are examples for syntax validation only. No catalog, schema,
# MAGIC table or source is accessed. Metadata below contains a fake token to show masking.

# COMMAND ----------

context = ExecutionContext(
    pipeline_name="foundation_demo",
    component_name="input_validation",
    source_name="sample_records",
    environment="dev",
    run_id=run_id,
    batch_id=batch_id,
    metadata={"record_count": 2, "connection": {"api_token": "demo-only-placeholder"}},
)
print("Format:", validate_file_format("csv"))
print(
    "Table name:",
    validate_table_identifier("example_catalog.example_schema.example_table"),
)
columns = normalize_column_names(["Record ID", "DisplayName"])
print("Normalized columns:", columns)
print(json.dumps(context.to_dict(), indent=2))

# COMMAND ----------

# Catch only the expected validation error; unexpected errors should stop the notebook.
try:
    validate_file_format("unsupported_format")
except ValidationError as error:
    print("Expected validation failure:", error)
else:
    raise AssertionError("Unsupported file format should have failed validation.")

# COMMAND ----------

# MAGIC %md
# MAGIC The final cell uses Databricks' existing `spark` and `display` objects.
# MAGIC Successful display confirms this small Spark example ran in your session.
# MAGIC Local unit tests do not validate this cell.

# COMMAND ----------

sample_df = spark.createDataFrame(  # noqa: F821 -- Databricks provides spark.
    [(1, "Alpha"), (2, "Beta")], schema=columns
)
display(sample_df)  # noqa: F821 -- Databricks provides display.
