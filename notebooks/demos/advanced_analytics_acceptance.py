# Databricks notebook source
# MAGIC %md
# MAGIC # Genuine NYC samples to owned development Gold models
# MAGIC Synthetic inventory/SCD/recovery scenarios use independent tables only.

# COMMAND ----------

import hashlib
import importlib
import importlib.metadata
import importlib.util
import json
import platform
import re
import time
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

spark = cast("SparkSession", globals()["spark"])
dbutils = globals()["dbutils"]
payload = json.loads("__DEPLOYMENT_JSON__")
settings, artifacts = payload["settings"], payload["artifacts"]
started = time.monotonic()
assert settings["catalog"] == "smartcity_dev"
spark.conf.set("spark.sql.session.timeZone", "UTC")
for item in artifacts.values():
    assert (
        hashlib.sha256(Path(item["remote"]).read_bytes()).hexdigest() == item["sha256"]
    )
manifest = json.loads(Path(artifacts["artifact_manifest.json"]["remote"]).read_text())
provenance = json.loads(Path(artifacts["source_manifest.json"]["remote"]).read_text())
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
        module = importlib.import_module(
            name[:-3].replace("/", ".").removesuffix(".__init__")
        )
        assert Path(module.__file__).resolve() == location

# COMMAND ----------

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    IngestionError,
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
from lakehouse_framework.ingestion.rest import RestAcquisition
from lakehouse_framework.modeling.persistence import GoldWriter
from lakehouse_framework.modeling.scd import SCDConfig, SCDEngine, validate_history
from lakehouse_framework.monitoring import DatasetRegistry
from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore
from lakehouse_framework.monitoring.operations import DeltaOperationStore
from lakehouse_framework.monitoring.reconciliation import DeltaOperationReconciler
from lakehouse_framework.profiling.delta import DeltaProfileStore
from lakehouse_framework.quality.persistence import DeltaQualityStore
from lakehouse_framework.transformations.incremental import (
    DeltaSilverCheckpoints,
    IncrementalSilver,
)
from lakehouse_framework.transformations.silver import SilverPipeline
from pyspark.sql import functions as F

suffix = re.sub("[^a-z0-9_]", "_", payload["deployment_id"].lower())
prefix = "acceptance_advanced_" + suffix
tables = {
    n: f"smartcity_dev.config.{prefix}_{n}"
    for n in (
        "audit",
        "registry",
        "profiles",
        "tracker",
        "reconciliation",
        "quality",
        "rules",
        "operations",
        "checkpoints",
    )
}
tables.update(
    {
        n: f"smartcity_dev.quarantine.{prefix}_{n}"
        for n in ("records", "events", "bronze_rejects")
    }
)
for n in ("taxi", "service_requests", "taxi_zones", "inventory"):
    tables["bronze_" + n] = f"smartcity_dev.bronze.{prefix}_{n}"
    tables["silver_" + n] = f"smartcity_dev.silver.{prefix}_{n}"
for n in (
    "safe_recovery",
    "uncertain",
    "scd1",
    "scd2",
    "scd1_watermark",
    "scd2_watermark",
):
    tables[n] = f"smartcity_dev.silver.{prefix}_{n}"
spark.sql("CREATE SCHEMA IF NOT EXISTS smartcity_dev.gold")
audit = DeltaAuditSink(spark, tables["audit"])
registry_store = DeltaRegistryStore(spark, tables["registry"])
profiles = DeltaProfileStore(spark, tables["profiles"])
tracker = DeltaFileTracker(spark, tables["tracker"])
reconciliation = DeltaReconciliationStore(spark, tables["reconciliation"])
bronze_rejects = DeltaQuarantineStore(spark, tables["bronze_rejects"])
quarantine = ManagedQuarantineStore(spark, tables["records"], tables["events"])
quality = DeltaQualityStore(spark, tables["quality"], tables["rules"])
operations = DeltaOperationStore(spark, tables["operations"])
checkpoints = DeltaSilverCheckpoints(spark, tables["checkpoints"])
for adapter in (
    audit,
    registry_store,
    profiles,
    tracker,
    reconciliation,
    bronze_rejects,
    quarantine,
    quality,
    operations,
    checkpoints,
):
    adapter.setup()
pipeline = SilverPipeline(
    spark,
    quality_store=quality,
    quarantine_store=quarantine,
    operation_store=operations,
    audit_sink=audit,
)
incremental = IncrementalSilver(pipeline, tracker=tracker, checkpoints=checkpoints)
ingestion = BatchFileIngestion(
    spark,
    audit_sink=audit,
    tracker=tracker,
    reconciliation_store=reconciliation,
    quarantine_store=bronze_rejects,
    profile_store=profiles,
)
manager, registry, results = ConfigurationManager(), DatasetRegistry(), {}


def context(component):
    return ExecutionContext(
        "advanced_analytics_acceptance", component, environment="dev"
    )


def small_rows(frame, limit=30):
    return [r.asDict(recursive=True) for r in frame.limit(limit).collect()]


# Genuine samples acquired by the authorized local deployment environment.
for name, fmt, landing_name, schema in (
    ("taxi", "parquet", "landing/taxi/taxi_sample.parquet", None),
    (
        "service_requests",
        "json",
        "landing/service_requests/page-0000.json",
        "unique_key STRING, created_date STRING, closed_date STRING, agency STRING, complaint_type STRING, borough STRING, status STRING",
    ),
    (
        "taxi_zones",
        "csv",
        "landing/taxi_zones/taxi_zone_lookup.csv",
        "LocationID INT, Borough STRING, Zone STRING, service_zone STRING",
    ),
):
    path = artifacts[landing_name]["remote"]
    if name == "service_requests":
        path = str(Path(path).parent)
    bronze = manager.load(
        {
            "name": name + "_genuine_bronze",
            "source": {
                "type": "file",
                "path": path,
                "format": fmt,
                "options": {"header": True} if fmt == "csv" else {},
            },
            "destination": {"table": tables["bronze_" + name]},
            "execution": {"parameters": {"strategy": "incremental"}},
        },
        environment="dev",
    )
    registry.register(bronze)
    first = ingestion.run(registry, bronze.name, context("bronze"), schema=schema)
    repeat = ingestion.run(registry, bronze.name, context("bronze"), schema=schema)
    expected = provenance["sources"][name]["record_count"]
    assert first.accepted_records == expected and first.rejected_records == 0
    assert repeat.accepted_records == 0 and repeat.skipped_files == (
        5 if name == "service_requests" else 1
    )
    assert spark.table(tables["bronze_" + name]).count() == expected
    cfg = manager.load(
        artifacts[f"configs/datasets/advanced_{name}_silver.json"]["remote"],
        environment="dev",
        runtime_overrides={
            "source": {"table": tables["bronze_" + name]},
            "destination": {"table": tables["silver_" + name]},
        },
    )
    registry.register(cfg)
    silver_first = incremental.run(
        cfg, context("incremental_silver"), bronze_dataset=bronze.name
    )
    silver_repeat = incremental.run(
        cfg, context("incremental_silver"), bronze_dataset=bronze.name
    )
    assert silver_first["consumed_attempts"] == (5 if name == "service_requests" else 1)
    assert silver_repeat["consumed_attempts"] == 0
    results[name] = {
        "source": expected,
        "bronze": first.accepted_records,
        "bronze_repeat_skipped_files": repeat.skipped_files,
        "silver": spark.table(cfg.destination.table).count(),
        "incremental": silver_first,
        "repeat": silver_repeat,
        "schema": json.loads(spark.table(tables["bronze_" + name]).schema.json()),
    }
registry_store.save(registry, environment="dev")
assert len(registry_store.load(environment="dev").select(environment="dev")) == 6
results["quality_metrics"] = small_rows(
    spark.table(tables["quality"]).select(
        "evaluation_id",
        "dataset_name",
        "total_records",
        "accepted_records",
        "quarantined_records",
        "status",
    )
)
assert sum(r["total_records"] for r in results["quality_metrics"]) == 25265
assert (
    sum(
        r["accepted_records"] + r["quarantined_records"]
        for r in results["quality_metrics"]
    )
    == 25265
)

# COMMAND ----------

# Isolated synthetic inventory proves checkpoint recovery and overlapping batches.
inventory_cfg = manager.load(
    {
        "name": "inventory_controlled_bronze",
        "source": {
            "type": "file",
            "format": "json",
            "path": str(
                Path(artifacts["fixtures/advanced/stage1.json"]["remote"]).parent
            ),
        },
        "destination": {"table": tables["bronze_inventory"]},
        "execution": {
            "parameters": {
                "strategy": "incremental",
                "discovery": {"pattern": "stage1.json"},
            }
        },
    },
    environment="dev",
)
registry.register(inventory_cfg)
silver_inventory = manager.load(
    {
        "name": "inventory_controlled_silver",
        "source": {"type": "table", "table": tables["bronze_inventory"]},
        "destination": {"table": tables["silver_inventory"], "write_mode": "merge"},
        "quality": {
            "rules": [{"name": "id_required", "type": "not_null", "column": "id"}]
        },
        "transformations": {"keys": ["id"], "order_by": ["event_at"], "operations": []},
        "execution": {
            "parameters": {
                "silver": {
                    "policy_version": 1,
                    "payload_columns": ["id", "value", "event_at"],
                }
            }
        },
    },
    environment="dev",
)
ingestion.run(
    registry,
    inventory_cfg.name,
    context("controlled_bronze"),
    schema="id STRING, value INT, event_at STRING",
)
initial = incremental.run(
    silver_inventory, context("controlled_silver"), bronze_dataset=inventory_cfg.name
)
unchanged_identity = (
    spark.table(tables["silver_inventory"]).filter("id = '2'").first()._sl_operation_id
)


class LoseCheckpoint(DeltaSilverCheckpoints):
    def record(self, values, ctx, sequence, status):
        if status == "COMPLETE":
            raise StorageError(
                "Controlled lost checkpoint after durable Silver completion."
            )
        return super().record(values, ctx, sequence, status)


for stage in (2, 3):
    values = inventory_cfg.to_dict()
    values["execution"]["parameters"]["discovery"]["pattern"] = f"stage{stage}.json"
    registry.register(validate_configuration(values), replace=True)
    ingestion.run(
        registry,
        inventory_cfg.name,
        context("controlled_bronze"),
        schema="id STRING, value INT, event_at STRING",
    )
    if stage == 2:
        try:
            IncrementalSilver(
                pipeline,
                tracker=tracker,
                checkpoints=LoseCheckpoint(spark, tables["checkpoints"]),
            ).run(
                silver_inventory,
                context("controlled_checkpoint_failure"),
                bronze_dataset=inventory_cfg.name,
            )
        except StorageError:
            pass
        else:
            raise AssertionError("Expected isolated checkpoint failure.")
    outcome = incremental.run(
        silver_inventory,
        context("controlled_restart"),
        bronze_dataset=inventory_cfg.name,
    )
    if stage == 2:
        assert outcome["attempts"][0]["checkpoint_recovered"]
    results[f"inventory_stage{stage}"] = outcome
rows = {r.id: r for r in spark.table(tables["silver_inventory"]).collect()}
assert len(rows) == 3 and rows["1"].value == 11 and rows["3"].event_at == "2024-01-01"
assert rows["2"]._sl_operation_id == unchanged_identity
assert (
    incremental.run(
        silver_inventory,
        context("controlled_repeat"),
        bronze_dataset=inventory_cfg.name,
    )["consumed_attempts"]
    == 0
)

# COMMAND ----------


# Explicit recovery is only permitted after durable successful audit evidence.
class InterruptJournal(DeltaOperationStore):
    phase_to_interrupt = "COMPLETE"

    def record(
        self, operation_id, dataset, destination, ctx, sequence, phase, evidence=None
    ):
        if phase == self.phase_to_interrupt:
            raise StorageError("Controlled journal interruption.")
        return super().record(
            operation_id, dataset, destination, ctx, sequence, phase, evidence
        )


inspector = DeltaOperationReconciler(
    spark,
    operations,
    quality_table=tables["quality"],
    audit_table=tables["audit"],
    quarantine_event_table=tables["events"],
    audit_sink=audit,
)
for name, phase in (("safe_recovery", "COMPLETE"), ("uncertain", "SILVER")):
    values = silver_inventory.to_dict()
    values["name"], values["destination"]["table"] = name, tables[name]
    cfg = validate_configuration(values)
    broken_journal = InterruptJournal(spark, tables["operations"])
    broken_journal.phase_to_interrupt = phase
    broken = SilverPipeline(
        spark,
        quality_store=quality,
        quarantine_store=quarantine,
        operation_store=broken_journal,
        audit_sink=audit,
    )
    operation = "reconcile_" + name + "_" + suffix
    frame = (
        spark.table(tables["bronze_inventory"])
        .filter("id='1'")
        .orderBy(F.col("_lh_ingested_at").desc())
        .limit(1)
    )
    try:
        broken.run(cfg, context(name), dataframe=frame, operation_id=operation)
    except StorageError:
        pass
    else:
        raise AssertionError("Expected isolated operation interruption.")
    before = spark.table(tables[name]).count()
    report = inspector.inspect(operation)
    if name == "safe_recovery":
        assert report.automated_recovery_safe
        recovered = inspector.recover(
            operation, authorized=True, context=context("authorized_recovery")
        )
        assert recovered.phase == "COMPLETE"
        results[name] = {"before": report.to_dict(), "after": recovered.to_dict()}
    else:
        assert not report.automated_recovery_safe
        try:
            inspector.recover(
                operation, authorized=True, context=context("blocked_recovery")
            )
        except StorageError:
            pass
        else:
            raise AssertionError("Uncertain operation must remain blocked.")
        results[name] = report.to_dict()
    assert spark.table(tables[name]).count() == before == 1
assert inspector.incomplete()["total"] == 1
results["unresolved_replays"] = inspector.unresolved_replays()

# COMMAND ----------

# Controlled SCD fixtures are not NYC business observations.
scd_cfg = SCDConfig(["sku"], ["description"], "observed_at")
scd = SCDEngine(spark)
first = spark.sql("""SELECT sku, description, CAST(day AS TIMESTAMP) AS observed_at FROM VALUES
    (1,'old','2025-01-01'),(2,NULL,'2025-01-01') AS t(sku,description,day)""")
changes = spark.sql("""SELECT sku, description, CAST(day AS TIMESTAMP) AS observed_at FROM VALUES
    (1,'old','2025-02-01'),(1,'new','2025-03-01'),(1,'latest','2025-04-01'),
    (2,NULL,'2025-02-01'),(3,'added','2025-02-01') AS t(sku,description,day)""")
scd.type1(first, tables["scd1"], scd_cfg)
one = scd.type1(changes, tables["scd1"], scd_cfg)
assert one.count() == 3 and one.filter("sku=1").first().description == "latest"
scd.type1(changes, tables["scd1"], scd_cfg)
assert spark.table(tables["scd1"]).count() == 3
scd.type2(first, tables["scd2"], scd_cfg)
history = scd.type2(changes, tables["scd2"], scd_cfg)
assert history.count() == 5 and history.filter("is_current").count() == 3
scd.type2(changes, tables["scd2"], scd_cfg)
assert spark.table(tables["scd2"]).count() == 5
validate_history(spark.table(tables["scd2"]), scd_cfg.keys)
try:
    scd.type2(
        first.withColumn("description", F.lit("conflicting_retroactive")),
        tables["scd2"],
        scd_cfg,
    )
except ValidationError:
    pass
else:
    raise AssertionError("Retroactive history change must be rejected.")
results["scd"] = {
    "type1": small_rows(spark.table(tables["scd1"])),
    "type2": small_rows(spark.table(tables["scd2"]).orderBy("sku", "effective_start")),
}

# An unchanged later observation still establishes a temporal rejection boundary.
observed_initial = first.filter("sku=1")
observed_later = observed_initial.withColumn(
    "observed_at", F.to_timestamp(F.lit("2025-05-01"))
)
late_conflict = observed_initial.withColumn(
    "observed_at", F.to_timestamp(F.lit("2025-04-01"))
).withColumn("description", F.lit("late_conflict"))
scd.type1(observed_initial, tables["scd1_watermark"], scd_cfg)
scd.type1(observed_later, tables["scd1_watermark"], scd_cfg)
type1_guarded = scd.type1(late_conflict, tables["scd1_watermark"], scd_cfg).first()
assert type1_guarded.description == "old" and type1_guarded.observed_at.month == 5
scd.type2(observed_initial, tables["scd2_watermark"], scd_cfg)
scd.type2(observed_later, tables["scd2_watermark"], scd_cfg)
try:
    scd.type2(late_conflict, tables["scd2_watermark"], scd_cfg)
except ValidationError:
    pass
else:
    raise AssertionError(
        "Later unchanged observations must reject conflicting retroactive events."
    )
observed_history = spark.table(tables["scd2_watermark"])
assert (
    observed_history.count() == 1
    and observed_history.first()._scd_observed_through.month == 5
)
results["scd"]["observation_watermark"] = {
    "type1": type1_guarded.asDict(),
    "type2": observed_history.first().asDict(),
    "late_conflict_blocked": True,
}

# COMMAND ----------

spec = importlib.util.spec_from_file_location(
    "smart_city_gold", artifacts["project/gold/models.py"]["remote"]
)
gold_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gold_module)
writer = GoldWriter(
    spark, table_prefix=f"smartcity_dev.gold.{prefix}_", owner=suffix, audit_sink=audit
)
inputs = [
    spark.table(tables["silver_" + n])
    for n in ("taxi", "service_requests", "taxi_zones")
]
gold_first = gold_module.refresh_models(writer, *inputs, context("gold_refresh"))


def fingerprints(models):
    output = {}
    for name, item in models.items():
        frame = spark.table(item["table"])
        hashed = F.xxhash64(*[F.col(n) for n in sorted(frame.columns)]).cast(
            "decimal(38,0)"
        )
        output[name] = (
            frame.agg(F.count("*").alias("rows"), F.sum(hashed).alias("sum_hash"))
            .first()
            .asDict()
        )
    return output


before_refresh = fingerprints(gold_first)
gold_repeat = gold_module.refresh_models(writer, *inputs, context("gold_repeat"))
assert gold_first == gold_repeat and len(gold_first) == 12
assert fingerprints(gold_repeat) == before_refresh
tables.update({name: value["table"] for name, value in gold_first.items()})
assert gold_first["fact_taxi_trip"]["records"] == results["taxi"]["silver"]
assert (
    gold_first["fact_311_service_request"]["records"]
    == results["service_requests"]["silver"]
)
assert gold_first["dim_taxi_zone"]["records"] == 265
taxi_direct = (
    inputs[0]
    .agg(
        F.count("*").alias("trips"),
        F.sum("fare_amount").alias("fare"),
        F.avg("fare_amount").alias("average_fare"),
        F.avg("trip_distance").alias("average_distance"),
    )
    .first()
)
taxi_gold = (
    spark.table(tables["mobility_daily"])
    .agg(F.sum("trip_count").alias("trips"), F.sum("total_fare_revenue").alias("fare"))
    .first()
)
assert (
    taxi_direct.trips == taxi_gold.trips
    and abs(taxi_direct.fare - taxi_gold.fare) < 0.00001
)
for name in ("mobility_hourly", "mobility_daily"):
    assert (
        spark.table(tables[name]).agg(F.sum("trip_count")).first()[0]
        == taxi_direct.trips
    )
for role in ("pickup", "dropoff"):
    assert (
        spark.table(tables["mobility_zone_summary"])
        .filter(F.col("location_role") == role)
        .agg(F.sum("trip_count"))
        .first()[0]
        == taxi_direct.trips
    )
request_direct = (
    inputs[1]
    .agg(
        F.count("*").alias("requests"),
        F.sum(F.when(F.upper("status") == "CLOSED", 1).otherwise(0)).alias("closed"),
    )
    .first()
)
request_gold = (
    spark.table(tables["service_requests_by_agency"])
    .agg(
        F.sum("request_count").alias("requests"),
        F.sum("closed_requests").alias("closed"),
    )
    .first()
)
assert request_direct == request_gold
facts = spark.table(tables["fact_311_service_request"])
resolution = facts.agg(
    F.avg("resolution_hours").alias("average_resolution_hours"),
    F.sum("eligible_closed_requests").alias("eligible_closed_requests"),
).first()
duration_sql = f"""SELECT AVG(timestampdiff(MICROSECOND,
    to_utc_timestamp(pickup_at, 'America/New_York'),
    to_utc_timestamp(dropoff_at, 'America/New_York')) / 60000000D) AS average_minutes
    FROM {tables["silver_taxi"]}"""
duration_direct = spark.sql(duration_sql).first().average_minutes
weighted = (
    spark.table(tables["mobility_daily"])
    .agg(
        (
            F.sum(F.col("average_fare") * F.col("trip_count")) / F.sum("trip_count")
        ).alias("fare"),
        (
            F.sum(F.col("average_trip_distance") * F.col("trip_count"))
            / F.sum("trip_count")
        ).alias("distance"),
        (
            F.sum(F.col("average_trip_duration_minutes") * F.col("trip_count"))
            / F.sum("trip_count")
        ).alias("minutes"),
    )
    .first()
)
assert abs(weighted.fare - taxi_direct.average_fare) < 0.00001
assert abs(weighted.distance - taxi_direct.average_distance) < 0.00001
assert abs(weighted.minutes - duration_direct) < 0.00001
resolution_sql = f"""SELECT COUNT(*) AS eligible, AVG(timestampdiff(MICROSECOND,
    to_utc_timestamp(created_at, 'America/New_York'),
    to_utc_timestamp(closed_at, 'America/New_York')) / 3600000000D) AS average_hours
    FROM {tables["silver_service_requests"]}
    WHERE UPPER(status) = 'CLOSED' AND closed_at IS NOT NULL AND closed_at >= created_at"""
resolution_direct = spark.sql(resolution_sql).first()
assert resolution_direct.eligible == resolution.eligible_closed_requests
assert (
    abs(resolution_direct.average_hours - resolution.average_resolution_hours) < 0.00001
)
for name in (
    "service_requests_daily",
    "service_requests_by_agency",
    "service_request_resolution_summary",
):
    totals = (
        spark.table(tables[name])
        .agg(
            F.sum("request_count").alias("requests"),
            F.sum("closed_requests").alias("closed"),
            F.sum("open_requests").alias("open"),
            F.sum("eligible_closed_requests").alias("eligible"),
            (
                F.sum(
                    F.col("average_resolution_hours")
                    * F.col("eligible_closed_requests")
                )
                / F.sum("eligible_closed_requests")
            ).alias("resolution"),
        )
        .first()
    )
    assert (
        totals.requests == request_direct.requests
        and totals.closed == request_direct.closed
    )
    assert (
        totals.open + totals.closed == totals.requests
        and totals.eligible == resolution_direct.eligible
    )
    assert abs(totals.resolution - resolution_direct.average_hours) < 0.00001
    assert (
        not spark.table(tables[name])
        .filter(
            F.abs(
                F.col("closure_rate_percentage")
                - F.col("closed_requests") / F.col("request_count") * 100
            )
            > 0.00001
        )
        .limit(1)
        .count()
    )
zone_matches = (
    spark.table(tables["fact_taxi_trip"])
    .agg(
        F.sum(F.when(~F.col("pickup_zone_matched"), 1).otherwise(0)).alias(
            "unmatched_pickups"
        ),
        F.sum(F.when(~F.col("dropoff_zone_matched"), 1).otherwise(0)).alias(
            "unmatched_dropoffs"
        ),
    )
    .first()
)
results["gold"] = {
    "models": gold_first,
    "repeat_identical_counts": True,
    "independent_silver_taxi_totals": taxi_direct.asDict(),
    "independent_silver_service_totals": request_direct.asDict(),
    "closure_rate_percentage": request_direct.closed / request_direct.requests * 100,
    "resolution": resolution.asDict(),
    "independent_duration_minutes": duration_direct,
    "independent_resolution": resolution_direct.asDict(),
    "independent_sql": {"duration": duration_sql, "resolution": resolution_sql},
    "repeat_fingerprints": {
        k: {n: str(v) for n, v in row.items()} for k, row in before_refresh.items()
    },
    "reference_matches": zone_matches.asDict(),
    "representative_queries": {
        name: small_rows(
            spark.table(tables[name]).orderBy(*gold_first[name]["grain"]), 12
        )
        for name in (
            "mobility_daily",
            "mobility_hourly",
            "service_requests_by_agency",
            "service_request_resolution_summary",
        )
    },
}

# Try a bounded native Serverless GET independently; local-upload fallback is explicit.
source_contract = json.loads(
    Path(artifacts["configs/advanced_sources.json"]["remote"]).read_text()
)["service_requests"]
source_contract["source"]["options"].update(
    {
        "max_records": 2,
        "page_size": 2,
        "max_pages": 1,
        "timeout_seconds": 10,
        "max_attempts": 1,
    }
)
try:
    native = RestAcquisition().acquire(
        validate_configuration(source_contract),
        context("serverless_rest_probe"),
        str(Path(artifacts["source_manifest.json"]["remote"]).parent / "runtime_rest"),
        audit_sink=audit,
    )
    results["serverless_rest"] = {
        "status": "passed",
        "records": native.record_count,
        "primary_business_acquisition": "local_upload",
        "native_probe_only": True,
    }
except IngestionError:
    results["serverless_rest"] = {
        "status": "unavailable",
        "primary_business_acquisition": "local_upload",
        "fallback": "checksum_verified_authorized_local_acquisition",
    }

# COMMAND ----------

counts = {
    name: spark.table(table).count()
    for name, table in tables.items()
    if spark.catalog.tableExists(table)
}
audit_statuses = {
    r.status: r["count"]
    for r in spark.table(tables["audit"]).groupBy("status").count().collect()
}
assert audit_statuses.get("success", 0) > 0 and audit_statuses.get("failed", 0) > 0
runtime_coverage.stop()
data, coverage_evidence = runtime_coverage.get_data(), {}
for filename in data.measured_files():
    normalized = filename.replace("\\", "/")
    if "/lakehouse_framework/" in normalized:
        module = (
            "lakehouse_framework/" + normalized.split("/lakehouse_framework/", 1)[1]
        )
        coverage_evidence[module] = {
            "lines": data.lines(filename),
            "arcs": data.arcs(filename),
        }
result = {
    "status": "passed",
    "check": "advanced_analytics_integration",
    "version": distribution.version,
    "module_count": len(installed),
    "wheel_sha256": hashlib.sha256(Path(wheel).read_bytes()).hexdigest(),
    "verified_artifacts": len(artifacts),
    "python": platform.python_version(),
    "spark": spark.version,
    "duration_seconds": time.monotonic() - started,
    "tables": tables,
    "table_counts": counts,
    "scenarios": results,
    "source_provenance": provenance["sources"],
    "audit_statuses": audit_statuses,
    "schemas": {
        n: json.loads(spark.table(table).schema.json())
        for n, table in tables.items()
        if spark.catalog.tableExists(table)
    },
    "coverage": coverage_evidence,
}
print(
    json.dumps(
        {
            k: v
            for k, v in result.items()
            if k not in {"coverage", "schemas", "scenarios", "source_provenance"}
        },
        default=str,
    )
)
dbutils.notebook.exit(json.dumps(result, default=str))
