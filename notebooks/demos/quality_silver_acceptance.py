# Databricks notebook source
# MAGIC %md
# MAGIC # Integrated development acceptance: quality and Silver
# MAGIC Uses labeled synthetic fixtures and the verified genuine NYC 311 public sample.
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
dbutils = globals()["dbutils"]

payload = json.loads("__DEPLOYMENT_JSON__")
settings = payload["settings"]
artifacts = payload["artifacts"]
assert settings["catalog"] == "smartcity_dev"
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
import coverage

runtime_coverage = coverage.Coverage(
    data_file=None,
    source=[str(distribution.locate_file("lakehouse_framework"))],
    branch=True,
)
runtime_coverage.start()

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


from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    DataQualityError,
    StorageError,
    ValidationError,
)
from lakehouse_framework.config import ConfigurationManager, validate_configuration
from lakehouse_framework.ingestion import BatchFileIngestion
from lakehouse_framework.ingestion.delta import (
    DeltaFileTracker,
    DeltaQuarantineStore,
    DeltaReconciliationStore,
)
from lakehouse_framework.ingestion.remediation import ManagedQuarantineStore
from lakehouse_framework.monitoring import DatasetRegistry
from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore
from lakehouse_framework.monitoring.operations import DeltaOperationStore
from lakehouse_framework.profiling.delta import DeltaProfileStore
from lakehouse_framework.quality import QualityConfig, QualityEngine, QualityRule
from lakehouse_framework.quality.persistence import DeltaQualityStore
from lakehouse_framework.transformations import (
    TransformationConfig,
    TransformationEngine,
)
from lakehouse_framework.transformations.silver import SilverPipeline
from pyspark.sql import functions as F

suffix = re.sub("[^a-z0-9_]", "_", payload["deployment_id"].lower())
prefix = "acceptance_quality_" + suffix
tables = {
    name: "smartcity_dev.config." + prefix + "_" + name
    for name in (
        "audit",
        "registry",
        "profiles",
        "tracker",
        "reconciliation",
        "quality",
        "rules",
        "operations",
    )
}
tables.update(
    {
        name: "smartcity_dev.quarantine." + prefix + "_" + name
        for name in ("records", "events", "bronze_rejects")
    }
)
for name in (
    "taxi",
    "311_synthetic",
    "311_public",
    "multiple",
    "fail",
    "blocked",
    "replay_failure",
    "metrics_failure",
    "quarantine_failure",
    "lineage_failure",
):
    for layer in ("bronze", "silver"):
        tables[layer + "_" + name] = (
            "smartcity_dev." + layer + "." + prefix + "_" + name
        )

audit = DeltaAuditSink(spark, tables["audit"])
registry_store = DeltaRegistryStore(spark, tables["registry"])
profiles = DeltaProfileStore(spark, tables["profiles"])
tracker = DeltaFileTracker(spark, tables["tracker"])
reconciliation = DeltaReconciliationStore(spark, tables["reconciliation"])
bronze_quarantine = DeltaQuarantineStore(spark, tables["bronze_rejects"])
quality_store = DeltaQualityStore(spark, tables["quality"], tables["rules"])
quarantine = ManagedQuarantineStore(spark, tables["records"], tables["events"])
operations = DeltaOperationStore(spark, tables["operations"])
for adapter in (
    audit,
    registry_store,
    profiles,
    tracker,
    reconciliation,
    bronze_quarantine,
    quality_store,
    quarantine,
    operations,
):
    adapter.setup()
pipeline = SilverPipeline(
    spark,
    quality_store=quality_store,
    quarantine_store=quarantine,
    operation_store=operations,
    audit_sink=audit,
)
manager, registry, results = ConfigurationManager(), DatasetRegistry(), {}


def context(component="silver"):
    return ExecutionContext(
        "smart_city_quality_acceptance", component, environment="dev"
    )


def summary(result):
    return {
        "operation_id": result.operation_id,
        "total": result.total_records,
        "accepted": result.accepted_records,
        "rejected": result.rejected_records,
        "duplicates": result.duplicate_records,
        "selected": result.selected_records,
        "destination": result.destination_records,
        "metrics": result.quality.metrics.to_dict(),
        "rules": [vars(r) for r in result.quality.rule_results],
    }


configs = {}
for name, filename, config_name, fmt, schema in (
    (
        "taxi",
        "nyc_taxi_synthetic.csv",
        "nyc_taxi",
        "csv",
        "trip_id BIGINT, passenger_count INT, trip_distance DOUBLE, fare_amount DOUBLE",
    ),
    (
        "311_synthetic",
        "nyc_311_synthetic.json",
        "nyc_311_synthetic",
        "json",
        "request_id BIGINT, borough STRING, complaint_type STRING, resolution_hours DOUBLE",
    ),
    (
        "311_public",
        "public/nyc_311_public_sample.json",
        "nyc_311_public",
        "json",
        "unique_key STRING, agency STRING, complaint_type STRING, borough STRING",
    ),
):
    source = artifacts["fixtures/" + filename]["remote"]
    bronze_cfg = manager.load(
        {
            "name": name + "_bronze",
            "source": {
                "type": "file",
                "path": source,
                "format": fmt,
                "options": {"header": True} if fmt == "csv" else {},
            },
            "destination": {"table": tables["bronze_" + name]},
            "execution": {"parameters": {"strategy": "incremental"}},
        },
        environment="dev",
    )
    registry.register(bronze_cfg)
    ingestor = BatchFileIngestion(
        spark,
        audit_sink=audit,
        tracker=tracker,
        reconciliation_store=reconciliation,
        quarantine_store=bronze_quarantine,
        profile_store=profiles,
    )
    first = ingestor.run(registry, bronze_cfg.name, context("bronze"), schema=schema)
    again = ingestor.run(registry, bronze_cfg.name, context("bronze"), schema=schema)
    assert (
        first.accepted_records == 4
        and again.skipped_files == 1
        and again.accepted_records == 0
    )
    cfg = manager.load(
        artifacts["configs/datasets/" + config_name + "_silver.json"]["remote"],
        environment="dev",
        runtime_overrides={
            "source": {"table": tables["bronze_" + name]},
            "destination": {"table": tables["silver_" + name]},
        },
    )
    configs[name] = cfg
    registry.register(cfg)
    initial = pipeline.run(cfg, context())
    repeat = pipeline.run(cfg, context())
    expected = 4 if name == "311_public" else 2
    assert initial.destination_records == repeat.destination_records == expected
    assert initial.rejected_records == (0 if name == "311_public" else 1)
    results[name] = {
        "classification": cfg.metadata["classification"],
        "bronze": first.to_dict(),
        "bronze_repeat": again.to_dict(),
        "first": summary(initial),
        "repeat": summary(repeat),
    }

registry_store.save(registry, environment="dev")
assert len(registry_store.load(environment="dev").select(environment="dev")) == 6
assert spark.table(tables["records"]).count() == 2

# New and changed synthetic Bronze records: preserve business identity and later-source-wins.
taxi_bronze = spark.table(tables["bronze_taxi"])
changed = (
    taxi_bronze.filter("trip_id=1").limit(1).withColumn("fare_amount", F.lit(15.0))
)
changed = changed.withColumn("_lh_ingested_at", F.lit(context().start_time))
new = changed.withColumn("trip_id", F.lit(4).cast("bigint"))
changed.unionByName(new).write.format("delta").mode("append").saveAsTable(
    tables["bronze_taxi"]
)
updated = pipeline.run(configs["taxi"], context())
assert updated.destination_records == 3
assert (
    spark.table(tables["silver_taxi"]).filter("trip_id=1").first().fare_amount == 15.0
)
assert pipeline.run(configs["taxi"], context()).destination_records == 3
results["incremental_update"] = summary(updated)

# Multiple failures still produce one rejection evidence identity.
bad = changed.withColumn("trip_id", F.lit(99).cast("bigint")).withColumn(
    "passenger_count", F.lit(None).cast("int")
)
bad = bad.withColumn("fare_amount", F.lit(-5.0)).withColumn(
    "trip_distance", F.lit(-2.0)
)
cfg_raw = configs["taxi"].to_dict()
cfg_raw["name"] = "multiple_failures"
cfg_raw["destination"]["table"] = tables["silver_multiple"]
multiple_cfg = validate_configuration(cfg_raw)
multi = pipeline.run(multiple_cfg, context(), dataframe=bad)
assert (multi.total_records, multi.rejected_records, multi.destination_records) == (
    1,
    1,
    0,
)
rejection = (
    spark.table(tables["records"]).filter("dataset_name='multiple_failures'").first()
)
assert len(rejection.failed_rules) == 3 and rejection.occurrence_count == 1
results["multiple_failures"] = summary(multi)

# Controlled correction: invalid attempt retained, valid revalidation, one replay, repeat suppression.
invalid = {
    "trip_id": 99,
    "passenger_count": 1,
    "trip_distance": 2.0,
    "fare_amount": -1.0,
}
try:
    quarantine.correct(
        rejection.rejection_id,
        invalid,
        multiple_cfg.quality,
        context("correction"),
        audit,
    )
    raise AssertionError("Invalid correction was accepted")
except DataQualityError:
    pass
assert quarantine.latest(rejection.rejection_id)["state"] == "PENDING"
corrected = {**invalid, "fare_amount": 12.0}
quarantine.correct(
    rejection.rejection_id,
    corrected,
    multiple_cfg.quality,
    context("correction"),
    audit,
)
resolved = quarantine.replay(
    rejection.rejection_id,
    authorized=True,
    pipeline=pipeline,
    configuration=multiple_cfg,
    context=context("replay"),
)
repeat_replay = quarantine.replay(
    rejection.rejection_id,
    authorized=True,
    pipeline=pipeline,
    configuration=multiple_cfg,
    context=context("replay"),
)
assert (
    resolved["status"] == "resolved" and repeat_replay["status"] == "already_resolved"
)
assert spark.table(tables["silver_multiple"]).count() == 1
assert "payload_json" not in quarantine.retrieve([rejection.rejection_id])[0]
results["remediation"] = {
    "rejection_id": rejection.rejection_id,
    "invalid": "rejected",
    "first": resolved,
    "repeat": repeat_replay,
    "latest_state": quarantine.latest(rejection.rejection_id)["state"],
}

# WARN continues, FAIL writes metrics/audit and closes without any Silver write.
warn = QualityConfig(
    (
        QualityRule(
            "warn", "range", "fare_amount", action="WARN", parameters={"minimum": 100}
        ),
    )
)
warn_result = QualityEngine().evaluate(changed, warn, context(), "inventory_reuse")
assert (
    warn_result.metrics.warning_records == 1 and warn_result.valid_records.count() == 1
)
cfg_raw["name"] = "fail_action"
cfg_raw["destination"]["table"] = tables["silver_fail"]
cfg_raw["quality"] = {
    "rules": [
        {
            "name": "stop",
            "type": "not_null",
            "column": "passenger_count",
            "action": "FAIL",
        }
    ]
}
fail_cfg = validate_configuration(cfg_raw)
try:
    pipeline.run(fail_cfg, context(), dataframe=bad)
    raise AssertionError("FAIL permitted Silver writes")
except DataQualityError:
    pass
assert not spark.catalog.tableExists(tables["silver_fail"])
results["actions"] = {"warn": warn_result.metrics.to_dict(), "fail": "no_silver_table"}

raw = configs["taxi"].to_dict()
raw["name"] = "incomplete_lineage"
raw["destination"]["table"] = tables["silver_lineage_failure"]
try:
    pipeline.run(
        validate_configuration(raw),
        context(),
        dataframe=changed.withColumn("_lh_source_file", F.lit(None).cast("string")),
    )
    raise AssertionError("Incomplete ingestion lineage was accepted")
except ConfigurationError:
    pass
assert not spark.catalog.tableExists(tables["silver_lineage_failure"])
results["lineage_preflight"] = {"status": "rejected", "silver_exists": False}


# Fault after a real Silver commit, before audit completion: journal blocks retries.
class FailAfterSilver(DeltaOperationStore):
    def record(
        self, operation_id, dataset, destination, ctx, sequence, phase, evidence=None
    ):
        if phase == "SILVER":
            raise StorageError("Controlled post-Silver checkpoint outage")
        return super().record(
            operation_id, dataset, destination, ctx, sequence, phase, evidence
        )


cfg_raw = configs["taxi"].to_dict()
cfg_raw["name"] = "controlled_block"
cfg_raw["destination"]["table"] = tables["silver_blocked"]
blocked_cfg = validate_configuration(cfg_raw)
faulty = SilverPipeline(
    spark,
    quality_store=quality_store,
    quarantine_store=quarantine,
    operation_store=FailAfterSilver(spark, tables["operations"]),
    audit_sink=audit,
)
for implementation in (faulty, pipeline):
    try:
        implementation.run(blocked_cfg, context(), dataframe=changed)
        raise AssertionError("Uncertain write was retried")
    except StorageError:
        pass
assert spark.table(tables["silver_blocked"]).count() == 1
try:
    operations.assert_available("renamed_dataset", tables["silver_blocked"])
    raise AssertionError("Renaming a dataset bypassed destination reconciliation")
except StorageError:
    pass
try:
    operations.assert_new(updated.operation_id)
    raise AssertionError("Operation identity reuse was accepted")
except ValidationError:
    pass
results["failure_blocking"] = {
    "destination_rows": 1,
    "retry": "blocked",
    "recovery": "Explicit operator reconciliation required; no automatic clearance API.",
}


# Each multi-table boundary is explicit: retain durable evidence and stop retries.
class FailAfterMetrics(DeltaQualityStore):
    def save(self, value):
        super().save(value)
        raise StorageError("Controlled metrics checkpoint outage")


class FailAfterQuarantine(ManagedQuarantineStore):
    def capture(self, *args, **kwargs):
        super().capture(*args, **kwargs)
        raise StorageError("Controlled quarantine checkpoint outage")


for scenario, qstore, rejected_store in (
    (
        "metrics_failure",
        FailAfterMetrics(spark, tables["quality"], tables["rules"]),
        quarantine,
    ),
    (
        "quarantine_failure",
        quality_store,
        FailAfterQuarantine(spark, tables["records"], tables["events"]),
    ),
):
    raw = configs["taxi"].to_dict()
    raw["name"] = scenario
    raw["destination"]["table"] = tables["silver_" + scenario]
    cfg = validate_configuration(raw)
    failing_pipeline = SilverPipeline(
        spark,
        quality_store=qstore,
        quarantine_store=rejected_store,
        operation_store=operations,
        audit_sink=audit,
    )
    for implementation in (failing_pipeline, pipeline):
        try:
            implementation.run(cfg, context(), dataframe=bad)
            raise AssertionError("Persistence failure was not blocked")
        except StorageError:
            pass
    assert not spark.catalog.tableExists(tables["silver_" + scenario])
    results[scenario] = {"retry": "blocked", "silver_exists": False}

# Uncertain status update after a successful, audited replay must not replay again.
raw = multiple_cfg.to_dict()
raw["name"] = "replay_failure"
raw["destination"]["table"] = tables["silver_replay_failure"]
replay_cfg = validate_configuration(raw)
pipeline.run(replay_cfg, context(), dataframe=bad)
failed_rejection = (
    spark.table(tables["records"]).filter("dataset_name='replay_failure'").first()
)
quarantine.correct(
    failed_rejection.rejection_id,
    corrected,
    replay_cfg.quality,
    context("correction"),
    audit,
)


class FailReplayAcknowledgement:
    def run(self, *args, **kwargs):
        pipeline.run(*args, **kwargs)
        raise StorageError("Controlled replay acknowledgement outage")


for implementation in (FailReplayAcknowledgement(), pipeline):
    try:
        quarantine.replay(
            failed_rejection.rejection_id,
            authorized=True,
            pipeline=implementation,
            configuration=replay_cfg,
            context=context("replay"),
        )
        raise AssertionError("Uncertain replay was repeated")
    except StorageError:
        pass
assert (
    quarantine.latest(failed_rejection.rejection_id)["state"]
    == "RECONCILIATION_REQUIRED"
)
assert spark.table(tables["silver_replay_failure"]).count() == 1
results["replay_failure"] = {
    "rejection_id": failed_rejection.rejection_id,
    "state": "RECONCILIATION_REQUIRED",
    "silver_rows": 1,
    "repeat": "blocked",
}

# Native rules and null/empty handling on an unrelated inventory dataset.
inventory = spark.sql("""SELECT * FROM VALUES
 (1, 'g', 10.0, 'abc', 'AB', 'A', '1', '2026-01-02', '2026-01-02 01:02:03', 1, 2),
 (2, 'g', -1.0, 'longer', 'bad', 'Z', 'bad', 'invalid', 'invalid', 3, 2),
 (2, 'g', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2)
 AS t(id,grp,score,label,code,category,numeric_text,day,time,low,high)""")
cases = [
    ("not_null", "label", {}, 1),
    ("type", "numeric_text", {"data_type": "int"}, 1),
    ("range", "score", {"minimum": 0}, 1),
    ("length", "label", {"maximum": 4}, 1),
    ("regex", "code", {"pattern": "^[A-Z]{2}$"}, 1),
    ("allowed_values", "category", {"values": ["A"]}, 1),
    ("date", "day", {}, 1),
    ("timestamp", "time", {}, 1),
    ("unique", "id", {}, 2),
    ("compare", "low", {"other_column": "high", "operator": "le"}, 1),
    (
        "reference",
        "category",
        {"reference_dataset": "categories", "reference_column": "category"},
        1,
    ),
]
rule_evidence = {}
for kind, col, parameters, failed in cases:
    cfg = QualityConfig((QualityRule(kind, kind, col, parameters=parameters),))
    evaluated = QualityEngine().evaluate(
        inventory,
        cfg,
        context(),
        "independent_inventory",
        references={"categories": spark.sql("SELECT 'A' AS category")},
    )
    assert evaluated.metrics.failed_records == failed
    empty = QualityEngine().evaluate(
        inventory.limit(0),
        cfg,
        context(),
        "independent_inventory",
        references={"categories": spark.sql("SELECT 'A' AS category")},
    )
    assert empty.metrics.total_records == 0 and empty.metrics.pass_percentage == 100
    rule_evidence[kind] = {"total": 3, "failed": failed, "empty_pass_percentage": 100}
composite = QualityEngine().evaluate(
    inventory,
    QualityConfig(
        (QualityRule("composite", "composite_unique", columns=("id", "grp")),)
    ),
    context(),
    "independent_inventory",
)
assert composite.metrics.failed_records == 2
rule_evidence["composite_unique"] = {"total": 3, "failed": 2}
results["independent_rules"] = rule_evidence

transforms = TransformationConfig.from_dict(
    {
        "operations": [
            {"name": "normalize", "type": "normalize_columns"},
            {"name": "trim", "type": "trim", "column": "label"},
            {"name": "lower", "type": "case", "column": "label", "case": "lower"},
            {"name": "cast", "type": "cast", "column": "record_id", "data_type": "int"},
            {"name": "day", "type": "date", "column": "day", "format": "yyyy-MM-dd"},
            {
                "name": "null",
                "type": "null_values",
                "column": "token",
                "values": ["NA"],
            },
        ]
    }
)
converted = TransformationEngine().standardize(
    spark.sql("""SELECT * FROM VALUES
 ('1',' A ','2026-01-02','NA','original'), ('bad',' B ','invalid','x','original')
 AS t(`Record ID`,label,day,token,_lh_run_id)"""),
    transforms,
)
conversion_result = QualityEngine().evaluate(
    converted, QualityConfig(), context(), "inventory_conversions"
)
assert conversion_result.metrics.quarantined_records == 1
valid = conversion_result.valid_records.first()
assert (
    valid.record_id == 1
    and valid.label == "a"
    and valid.token is None
    and valid._lh_run_id == "original"
)
assert len(conversion_result.rejected_records.first()._dq_failures) == 2
results["transformations"] = conversion_result.metrics.to_dict()

# COMMAND ----------

table_counts = {
    key: spark.table(value).count()
    for key, value in tables.items()
    if spark.catalog.tableExists(value)
}
audit_statuses = {
    r.status: r["count"]
    for r in spark.table(tables["audit"]).groupBy("status").count().collect()
}
assert (
    audit_statuses.get("failed", 0) >= 3
    and audit_statuses.get("partial_success", 0) >= 1
)
operations_latest = spark.sql(f"""SELECT phase, count(*) AS records FROM (
 SELECT phase, row_number() OVER (PARTITION BY operation_id ORDER BY sequence DESC) AS rn
 FROM {tables["operations"]}) WHERE rn=1 GROUP BY phase""")
operation_states = {r.phase: r.records for r in operations_latest.collect()}
assert operation_states.get("RECONCILIATION_REQUIRED") == 3
history = {
    name: [
        r.operation
        for r in spark.sql("DESCRIBE HISTORY " + table).select("operation").collect()
    ]
    for name, table in tables.items()
    if name.startswith("silver_") and spark.catalog.tableExists(table)
}
assert "MERGE" in history["silver_taxi"]
runtime_coverage.stop()
coverage_data = runtime_coverage.get_data()
coverage_evidence = {}
for filename in coverage_data.measured_files():
    normalized = filename.replace("\\", "/")
    if "/lakehouse_framework/" in normalized:
        module = (
            "lakehouse_framework/" + normalized.split("/lakehouse_framework/", 1)[1]
        )
        coverage_evidence[module] = {
            "lines": coverage_data.lines(filename),
            "arcs": coverage_data.arcs(filename),
        }
result = {
    "status": "passed",
    "check": "quality_silver_integration",
    "version": distribution.version,
    "module_count": len(installed),
    "wheel_sha256": hashlib.sha256(Path(wheel).read_bytes()).hexdigest(),
    "verified_artifacts": len(artifacts),
    "python": platform.python_version(),
    "spark": spark.version,
    "tables": tables,
    "table_counts": table_counts,
    "scenarios": results,
    "audit_statuses": audit_statuses,
    "operation_states": operation_states,
    "delta_history": history,
    "schemas": {
        n: json.loads(spark.table(tables[n]).schema.json())
        for n in ("bronze_taxi", "silver_taxi", "records", "quality", "rules")
    },
    "coverage": coverage_evidence,
}
print(
    json.dumps(
        {
            k: v
            for k, v in result.items()
            if k not in {"coverage", "scenarios", "schemas"}
        },
        indent=2,
    )
)
dbutils.notebook.exit(json.dumps(result))
