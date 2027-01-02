# Databricks notebook source
# MAGIC %md
# MAGIC # Configuration framework verification â€” Step 1.5
# MAGIC Install the newly built framework wheel in the standard Serverless Environment
# MAGIC pane, Apply, and restart Python. Version remains 0.2.0.dev8; reset cached dependencies
# MAGIC when replacing an older same-version wheel. This notebook uses strict installed
# MAGIC distribution verification, with no repository-source fallback.
# MAGIC JSON/in-memory examples need only the base wheel. YAML examples additionally
# MAGIC require the `PyYAML>=6.0.2,<7` dependency or the wheel's `[yaml]` extra.
# MAGIC Source/table/secret names below are templates and are never accessed or resolved.
# MAGIC This notebook creates no permanent tables and performs no network requests.
# MAGIC Its Databricks execution remains a manual verification requirement.

# COMMAND ----------

import base64
import hashlib
import importlib.metadata
import json
import sys
from pathlib import Path

try:
    distribution = importlib.metadata.distribution("lakehouse-framework")
except importlib.metadata.PackageNotFoundError:
    raise RuntimeError(
        "Install the Step 1.5 framework wheel in Environment dependencies and Apply."
    ) from None

if (
    json.loads(distribution.read_text("direct_url.json") or "{}")
    .get("dir_info", {})
    .get("editable")
):
    raise RuntimeError(
        "Install a built wheel; editable development installs are not verified here."
    )

import lakehouse_framework
import lakehouse_framework.config

if (
    distribution.version != "0.2.0.dev8"
    or lakehouse_framework.__version__ != "0.2.0.dev8"
):
    raise RuntimeError(
        "Expected framework version 0.2.0.dev8. Install the intended wheel and restart."
    )
for module in (lakehouse_framework, lakehouse_framework.config):
    relative = module.__name__.replace(".", "/") + "/__init__.py"
    if (
        Path(module.__file__).resolve()
        != Path(distribution.locate_file(relative)).resolve()
    ):
        raise RuntimeError(
            "Source imports detected. Restart Python and use the installed wheel."
        )
records = [
    entry
    for entry in distribution.files or ()
    if str(entry).startswith("lakehouse_framework/") and str(entry).endswith(".py")
]
if not records:
    raise RuntimeError("Missing wheel source records. Reinstall the intended artifact.")
for entry in records:
    if not entry.hash or entry.hash.mode != "sha256":
        raise RuntimeError("Wheel source checksums are missing. Rebuild and reinstall.")
    content = Path(distribution.locate_file(entry)).read_bytes()
    actual = (
        base64.urlsafe_b64encode(hashlib.sha256(content).digest()).rstrip(b"=").decode()
    )
    if actual != entry.hash.value:
        raise RuntimeError(
            "Installed source differs from wheel records. Reset dependencies."
        )

package_directory = Path(lakehouse_framework.__file__).resolve().parent
for module_name, module in tuple(sys.modules.items()):
    if (
        module_name.startswith("lakehouse_framework.")
        and getattr(module, "__file__", None)
        and not Path(module.__file__).resolve().is_relative_to(package_directory)
    ):
        raise RuntimeError(
            "Mixed framework imports detected. Restart Python and rerun."
        )

from lakehouse_framework.config import (
    ConfigurationLoader,
    ConfigurationManager,
    SecretReference,
)

print("Strict installed configuration framework verification passed.")
print("Framework version:", lakehouse_framework.__version__)
print("Imported from:", lakehouse_framework.config.__file__)

# COMMAND ----------

import tempfile

base = {
    "name": "configuration_demo",
    "source": {
        "type": "api",
        "url": "https://api.example.invalid/records",
        "authentication": SecretReference("example_scope", "example_key").to_dict(),
        "options": {"params": {"limit": 100}},
    },
    "destination": {"table": "example_catalog.bronze.config_demo"},
    "execution": {"parameters": {"batch_size": 1000}},
}
loader = ConfigurationLoader()
with tempfile.TemporaryDirectory(prefix="configuration-demo-") as directory:
    path = Path(directory) / "base.json"
    path.write_text(json.dumps(base), encoding="utf-8")
    loaded = loader.load(path)

configuration = ConfigurationManager().load(
    loaded,
    environment="test",
    environment_overrides={"test": {"execution": {"parameters": {"batch_size": 100}}}},
    runtime_overrides={"execution": {"parameters": {"batch_size": 10}}},
)
assert configuration.environment.name == "test"
assert configuration.execution.parameters["batch_size"] == 10
assert configuration.source.authentication.scope == "example_scope"
assert (
    configuration.to_diagnostics()["source"]["authentication"]["secret_ref"]
    == "[REDACTED]"
)
print(json.dumps(configuration.to_diagnostics(), indent=2))
print(
    "Environment and runtime precedence verified; secret references remain unresolved."
)

# COMMAND ----------

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import validate_configuration

invalid = configuration.to_dict()
invalid["destination"]["write_mode"] = "unsupported"
try:
    validate_configuration(invalid)
except ConfigurationError as error:
    print("Expected configuration validation failure:", error)
else:
    raise AssertionError("Invalid write mode should fail configuration validation.")

# COMMAND ----------

# Independent use with another project: no Smart City imports or settings.
other_project = ConfigurationManager().load(
    {
        "name": "warehouse_inventory",
        "source": {"type": "file", "path": "/tmp/inventory.csv", "format": "csv"},
        "destination": {"table": "warehouse_test.raw.inventory"},
    },
    environment="test",
)
assert other_project.name == "warehouse_inventory"
print("Independent configuration-engine usage passed.")
