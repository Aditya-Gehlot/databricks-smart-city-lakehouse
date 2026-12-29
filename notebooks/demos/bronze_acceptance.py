# Databricks notebook source
# MAGIC %md
# MAGIC # Integrated development acceptance: Smart City Bronze
# MAGIC Three synthetic fixtures and one genuine four-record NYC Open Data sample.
# MAGIC Creates uniquely named acceptance tables only; never drops or overwrites data.

# COMMAND ----------

import hashlib
import importlib
import importlib.metadata
import json
import platform
import re
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

spark = cast("SparkSession", globals()["spark"])

payload = json.loads("__DEPLOYMENT_JSON__")
settings = payload["settings"]
artifacts = payload["artifacts"]
assert settings["catalog"] == "smartcity_dev"
assert settings["package_version"] == "0.2.0.dev3"
for item in artifacts.values():
    assert (
        hashlib.sha256(Path(item["remote"]).read_bytes()).hexdigest() == item["sha256"]
    )
manifest = json.loads(Path(artifacts["artifact_manifest.json"]["remote"]).read_text())
distribution = importlib.metadata.distribution("lakehouse-framework")
assert distribution.version == settings["package_version"]
assert (
    not json.loads(distribution.read_text("direct_url.json") or "{}")
    .get("dir_info", {})
    .get("editable")
)
installed = {
    str(f)
    for f in distribution.files
    if str(f).startswith("lakehouse_framework/") and str(f).endswith(".py")
}
assert installed == set(manifest["expected_modules"])
wheel = next(
    item["remote"] for name, item in artifacts.items() if name.endswith(".whl")
)
with zipfile.ZipFile(wheel) as archive:
    assert {
        n
        for n in archive.namelist()
        if n.startswith("lakehouse_framework/") and n.endswith(".py")
    } == installed
    for name in installed:
        content = archive.read(name)
        assert hashlib.sha256(content).hexdigest() == manifest["source_sha256"][name]
        location = Path(distribution.locate_file(name)).resolve()
        assert location.read_bytes() == content
        module_name = name[:-3].replace("/", ".").removesuffix(".__init__")
        assert Path(importlib.import_module(module_name).__file__).resolve() == location

# COMMAND ----------

from pyspark.sql import functions as F

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    DataQualityError,
    IngestionError,
)
from lakehouse_framework.config import (
    ConfigurationLoader,
    ConfigurationManager,
    merge_configurations,
)
from lakehouse_framework.ingestion import BatchFileIngestion
from lakehouse_framework.ingestion.batch import METADATA_COLUMNS
from lakehouse_framework.monitoring import DatasetRegistry
from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore
from lakehouse_framework.profiling import ProfileOptions, profile_dataframe, read_source
from lakehouse_framework.profiling.delta import DeltaProfileStore

suffix = re.sub("[^a-z0-9_]", "_", payload["deployment_id"].lower())
prefix = "acceptance_batch_" + suffix
tables = {
    "audit": "smartcity_dev.config." + prefix + "_audit",
    "registry": "smartcity_dev.config." + prefix + "_registry",
    "profiles": "smartcity_dev.config." + prefix + "_profiles",
}
for dataset in (
    "nyc_taxi_csv",
    "nyc_311_json",
    "nyc_taxi_parquet",
    "nyc_311_public",
    "taxi_create_only",
):
    tables[dataset] = "smartcity_dev.bronze." + prefix + "_" + dataset
assert all(name.startswith("smartcity_dev.") for name in tables.values())
assert not any(spark.catalog.tableExists(name) for name in tables.values())
audit_sink = DeltaAuditSink(spark, tables["audit"])
registry_store = DeltaRegistryStore(spark, tables["registry"])
profile_store = DeltaProfileStore(spark, tables["profiles"])
for adapter in (audit_sink, registry_store, profile_store):
    adapter.setup()
    adapter.setup()  # Repeatable CREATE TABLE IF NOT EXISTS, preserving the schema/data.

loader = ConfigurationLoader()
manager = ConfigurationManager()
registry = DatasetRegistry()
fixture_names = {
    "nyc_taxi_csv": "nyc_taxi_synthetic.csv",
    "nyc_311_json": "nyc_311_synthetic.json",
    "nyc_taxi_parquet": "nyc_taxi_synthetic.parquet",
    "nyc_311_public": "public/nyc_311_public_sample.json",
}
base = loader.load(artifacts["configs/base.json"]["remote"])
for dataset, fixture in fixture_names.items():
    fragment = loader.load(
        artifacts[
            "configs/datasets/"
            + (
                "nyc_311_bronze_public.json"
                if dataset == "nyc_311_public"
                else dataset + "_bronze_synthetic.json"
            )
        ]["remote"]
    )
    configuration = manager.load(
        merge_configurations(base, fragment),
        environment="dev",
        environment_overrides={
            "dev": artifacts["configs/environments/dev.json"]["remote"]
        },
        runtime_overrides={
            "source": {"path": artifacts["fixtures/" + fixture]["remote"]},
            "destination": {"table": tables[dataset]},
        },
    )
    registry.register(configuration)
registry_store.save(registry, environment="dev")
persisted = registry_store.load(environment="dev")
assert len(persisted.select(environment="dev")) == 4
assert {c.name for c in persisted.select(environment="dev")} == set(fixture_names)
registry = persisted
engine = BatchFileIngestion(spark, audit_sink=audit_sink, profile_store=profile_store)

# COMMAND ----------

runs = []
for iteration in (1, 2):
    for dataset in fixture_names:
        context = ExecutionContext(
            "smart_city_bronze_acceptance",
            "batch_file_ingestion",
            environment="dev",
            metadata={
                "data_classification": "genuine_public_data"
                if dataset == "nyc_311_public"
                else "synthetic",
                "iteration": iteration,
                "api_token": "synthetic-placeholder",
            },
        )
        result = engine.run(registry, dataset, context)
        assert result.profile.record_count == 4
        assert result.profile.duplicate_records == (
            0 if dataset == "nyc_311_public" else 1
        )
        assert result.audit.status == "success"
        assert (
            len(result.inventory.files) == 1 and result.inventory.total_size_bytes > 0
        )
        assert result.inventory.files[0].modified_at.tzinfo is not None
        frame = spark.table(tables[dataset])
        assert frame.count() == iteration * 4
        assert set(METADATA_COLUMNS).issubset(frame.columns)
        assert len(frame.columns) == result.profile.column_count + len(METADATA_COLUMNS)
        assert frame.filter(F.col("_lh_run_id") == context.run_id).count() == 4
        assert (
            frame.filter(
                F.col("_lh_source_file").isNull()
                | F.col("_lh_ingested_at").isNull()
                | F.col("_lh_source_modified_at").isNull()
                | (F.col("_lh_source_size") <= 0)
            ).count()
            == 0
        )
        assert frame.select("_lh_batch_id").distinct().count() == iteration
        columns = {c.name: c for c in result.profile.columns}
        if dataset.startswith("nyc_taxi"):
            assert columns["passenger_count"].null_count == 1
            assert columns["passenger_count"].null_percentage == 25.0
            assert columns["fare_amount"].minimum == 8.0
            assert columns["fare_amount"].maximum == 21.5
            assert abs(columns["fare_amount"].mean - 15.75) < 1e-9
        elif dataset == "nyc_311_json":
            assert result.schema.mode == "explicit"
            assert columns["borough"].null_count == 1
            assert columns["resolution_hours"].null_count == 2
            assert columns["resolution_hours"].null_percentage == 50.0
        runs.append(
            {
                "iteration": iteration,
                "run_id": context.run_id,
                "batch_id": context.batch_id,
                "destination_rows": frame.count(),
                **result.to_dict(),
            }
        )

# COMMAND ----------

# Verify the second supported write intention, including safe repeat failure.
create_configuration = registry.get("nyc_taxi_csv", environment="dev").to_dict()
create_configuration["name"] = "taxi_create_only"
create_configuration["destination"].update(
    table=tables["taxi_create_only"], write_mode="errorifexists"
)
registry.register(manager.load(create_configuration, environment="dev"))
create_context = ExecutionContext(
    "smart_city_synthetic_bronze", "create_only", environment="dev"
)
created = engine.run(registry, "taxi_create_only", create_context)
assert (
    created.written_records == 4
    and spark.table(tables["taxi_create_only"]).count() == 4
)

failure_contexts = []


def expect_failure(name, configuration, expected_errors):
    registry.register(manager.load(configuration, environment="dev"), replace=True)
    context = ExecutionContext(
        "smart_city_synthetic_bronze", "controlled_failure", environment="dev"
    )
    try:
        engine.run(registry, name, context)
    except expected_errors as error:
        failure_contexts.append(
            {"run_id": context.run_id, "failure_type": type(error).__name__}
        )
    else:
        raise AssertionError("Controlled failure was not raised")


expect_failure("taxi_create_only", create_configuration, ConfigurationError)
assert spark.table(tables["taxi_create_only"]).count() == 4
blocked = registry.get("nyc_taxi_csv", environment="dev").to_dict()
blocked["name"] = "blocked_overwrite"
blocked["destination"]["write_mode"] = "overwrite"
expect_failure("blocked_overwrite", blocked, ConfigurationError)
assert spark.table(tables["nyc_taxi_csv"]).count() == 8
malformed = registry.get("nyc_311_json", environment="dev").to_dict()
malformed["name"] = "malformed_json"
malformed["source"]["path"] = artifacts["fixtures/acceptance/malformed.json"]["remote"]
expect_failure("malformed_json", malformed, (IngestionError, DataQualityError))
assert spark.table(tables["nyc_311_json"]).count() == 8

# COMMAND ----------

# Empty and null-only profiles exercise actual Spark expressions without collecting data.
empty = profile_dataframe(
    spark.createDataFrame([], "id LONG, value DOUBLE"),
    options=ProfileOptions(distinct="exact", duplicates=True),
)
assert empty.record_count == 0 and empty.duplicate_records == 0
assert all(c.null_percentage == 0 for c in empty.columns)
nulls = profile_dataframe(
    spark.createDataFrame([(None,), (None,)], "value DOUBLE"),
    options=ProfileOptions(distinct="exact"),
)
assert nulls.columns[0].null_count == 2 and nulls.columns[0].null_percentage == 100.0
assert nulls.columns[0].mean is None and nulls.columns[0].distinct_count == 0
# Separate explicit-schema CSV check; the ingestion CSV example above infers its schema.
explicit_csv = read_source(
    spark,
    registry.get("nyc_taxi_csv", environment="dev").source,
    schema="trip_id LONG, passenger_count LONG, trip_distance DOUBLE, fare_amount DOUBLE",
)
assert explicit_csv.inspect().mode == "explicit" and explicit_csv.dataframe.count() == 4

audit_frame = spark.table(tables["audit"])
assert audit_frame.count() == 24
assert audit_frame.filter("status = 'running'").count() == 12
assert audit_frame.filter("status = 'success'").count() == 9
assert audit_frame.filter("status = 'failed'").count() == 3
assert (
    audit_frame.filter(
        "status = 'success' AND "
        "(processed_records != 4 OR successful_records != 4 OR rejected_records != 0)"
    ).count()
    == 0
)
assert (
    audit_frame.filter("status = 'running' AND completed_at IS NOT NULL").count() == 0
)
assert (
    audit_frame.filter(
        "status != 'running' AND (completed_at IS NULL OR duration_seconds < 0)"
    ).count()
    == 0
)
assert audit_frame.filter("status = 'failed' AND failure_type IS NULL").count() == 0
for failure in failure_contexts:
    assert (
        audit_frame.filter(
            (F.col("run_id") == failure["run_id"]) & (F.col("status") == "failed")
        ).count()
        == 1
    )
for run in runs:
    matching = audit_frame.filter(F.col("run_id") == run["run_id"])
    assert matching.count() == 2
    assert matching.filter(F.col("batch_id") == run["batch_id"]).count() == 2
    assert all(
        json.loads(row.metadata_json)["api_token"] == "[REDACTED]"
        for row in matching.select("metadata_json").limit(2).collect()
    )
profiles = spark.table(tables["profiles"])
assert profiles.count() == 10
assert profiles.filter("record_count = 4 AND column_count = 4").count() == 10
assert spark.table(tables["registry"]).count() == 4

summary = {
    "status": "passed",
    "check": "bronze_integration",
    "data_classification": "mixed: labeled synthetic fixtures and genuine NYC Open Data sample",
    "public_data_provenance": json.loads(
        Path(
            artifacts["fixtures/public/nyc_311_public_sample.provenance.json"]["remote"]
        ).read_text()
    ),
    "version": distribution.version,
    "python": platform.python_version(),
    "spark": spark.version,
    "module_count": len(installed),
    "module_origin": str(distribution.locate_file("lakehouse_framework/__init__.py")),
    "wheel_sha256": hashlib.sha256(Path(wheel).read_bytes()).hexdigest(),
    "remote_files_verified": len(artifacts),
    "tables": tables,
    "runs": runs,
    "failure_cases": failure_contexts,
    "source_rows_per_dataset_per_run": 4,
    "destination_counts": {
        name: spark.table(table).count() for name, table in tables.items()
    },
    "audit_status_counts": {
        row.status: row["count"]
        for row in audit_frame.groupBy("status").count().collect()
    },
    "empty_profile": empty.to_dict(),
    "null_only_profile": nulls.to_dict(),
    "repeat_behavior": "append replays selected files and retains duplicates: 4 then 8 rows",
    "exactly_once": False,
}
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))  # noqa: F821 -- Databricks provides dbutils.
