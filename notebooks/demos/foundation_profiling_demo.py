# Databricks notebook source
# MAGIC %md
# MAGIC # Foundation and profiling milestone — synthetic Smart City examples
# MAGIC Install the 0.2.0.dev3 wheel using standard Serverless Environment dependencies.
# MAGIC This notebook runs actual Spark operations. It copies tiny synthetic fixtures
# MAGIC into a unique run directory in an existing Unity Catalog Volume. No real NYC
# MAGIC data is downloaded, no Bronze data is written, and secrets remain unresolved.
# MAGIC Select an accessible project root and Volume root with the widgets below.
# MAGIC Delta control persistence is optional and requires the separate setup notebook.
# MAGIC Actual Databricks verification remains pending.

# COMMAND ----------

import base64
import hashlib
import importlib
import importlib.metadata
import json
from pathlib import Path

import lakehouse_framework

EXPECTED_VERSION = "0.2.0.dev3"
distribution = importlib.metadata.distribution("lakehouse-framework")
assert distribution.version == lakehouse_framework.__version__ == EXPECTED_VERSION
assert (
    not json.loads(distribution.read_text("direct_url.json") or "{}")
    .get("dir_info", {})
    .get("editable")
), "Install a built wheel in the notebook environment."
records = [entry for entry in distribution.files or () if str(entry).endswith(".py")]
assert records, "Install the built milestone wheel and restart Python."
for entry in records:
    path = Path(distribution.locate_file(entry)).resolve()
    assert entry.hash and entry.hash.mode == "sha256"
    digest = base64.urlsafe_b64encode(hashlib.sha256(path.read_bytes()).digest()).rstrip(b"=")
    assert digest.decode() == entry.hash.value
    module_name = str(entry).removesuffix(".py").replace("/", ".").removesuffix(".__init__")
    assert Path(importlib.import_module(module_name).__file__).resolve() == path
print("Strict installed milestone wheel verified:", distribution.version)
print("Imported from:", lakehouse_framework.__file__)

# COMMAND ----------

dbutils.widgets.text("project_root", "")  # noqa: F821
dbutils.widgets.text(  # noqa: F821
    "volume_root", "/Volumes/smartcity_dev/config/framework_artifacts/milestone_demo"
)
dbutils.widgets.dropdown("persist_controls", "false", ["false", "true"])  # noqa: F821

configured_root = dbutils.widgets.get("project_root")  # noqa: F821
if configured_root:
    project_root = Path(configured_root)
else:
    project_root = next(
        (
            path
            for path in (Path.cwd(), *Path.cwd().parents)
            if (path / "projects/smart_city/fixtures/nyc_taxi_synthetic.csv").is_file()
        ),
        None,
    )
assert project_root is not None, "Set project_root to the absolute pulled Git-folder path."
volume_root = Path(dbutils.widgets.get("volume_root"))  # noqa: F821
assert str(volume_root).startswith("/Volumes/"), "Use a writable Unity Catalog Volume path."
persist_controls = dbutils.widgets.get("persist_controls") == "true"  # noqa: F821

# COMMAND ----------

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.config import ConfigurationLoader, merge_configurations
from lakehouse_framework.monitoring import DatasetRegistry, InMemoryAuditSink
from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore
from lakehouse_framework.profiling import ProfileOptions, profile_dataset

context = ExecutionContext("smart_city_synthetic_profile", "source_profiling", environment="test")
input_directory = volume_root / context.run_id
input_directory.mkdir(parents=True, exist_ok=False)
loader = ConfigurationLoader()
registry = DatasetRegistry()
for dataset, filename in (
    ("nyc_taxi", "nyc_taxi_synthetic.csv"),
    ("nyc_311", "nyc_311_synthetic.json"),
):
    target = input_directory / filename
    target.write_bytes((project_root / "projects/smart_city/fixtures" / filename).read_bytes())
    combined = merge_configurations(
        loader.load(project_root / "projects/smart_city/configs/base.json"),
        loader.load(
            project_root / f"projects/smart_city/configs/datasets/{dataset}_synthetic.json"
        ),
    )
    registry.load_and_register(
        combined,
        environment="test",
        environment_overrides={
            "test": project_root / "projects/smart_city/configs/environments/test.json"
        },
        runtime_overrides={"source": {"path": str(target)}},
    )

audit_sink = (
    DeltaAuditSink(spark, "smartcity_dev.config.execution_audit")  # noqa: F821
    if persist_controls
    else InMemoryAuditSink()
)
if persist_controls:
    store = DeltaRegistryStore(spark, "smartcity_dev.config.dataset_registry")  # noqa: F821
    store.save(registry, environment="test")
    assert len(store.load(environment="test").select(environment="test")) >= 2

# COMMAND ----------

results = []
for configuration in registry.select(environment="test"):
    dataset_context = ExecutionContext(
        context.pipeline_name,
        "source_profiling",
        environment="test",
        source_name=configuration.name,
        run_id=context.run_id,
        metadata={"synthetic": True, "project": "smart_city"},
    )
    result = profile_dataset(
        spark,  # noqa: F821 -- Databricks provides the existing session.
        configuration,
        dataset_context,
        audit_sink=audit_sink,  # noqa: F821
        options=ProfileOptions(distinct="exact", duplicates=True),
    )
    assert result.profile.record_count == 4
    assert result.profile.duplicate_records == 1
    assert result.audit.status == "success" and result.audit.processed_records == 4
    results.append(result)
    print(json.dumps(result.to_dict(), indent=2))

assert len(results) == 2
print("Actual Spark profiling completed for both synthetic four-row datasets.")
if not persist_controls:
    assert [record.status for record in audit_sink.records] == [
        "running",
        "success",
        "running",
        "success",
    ]
    print("Four in-memory audit lifecycle records verified.")

# COMMAND ----------

# Copy the genuine synthetic Parquet fixture, then read and inspect it with Spark.
from lakehouse_framework.config import SourceConfig
from lakehouse_framework.profiling import read_source

parquet_path = input_directory / "nyc_taxi_synthetic.parquet"
parquet_path.write_bytes(
    (project_root / "projects/smart_city/fixtures/nyc_taxi_synthetic.parquet").read_bytes()
)
parquet = read_source(spark, SourceConfig("file", str(parquet_path), "parquet"))  # noqa: F821
assert parquet.dataframe.count() == 4
print("Parquet source inspection:", parquet.inspect().to_dict())
