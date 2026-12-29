# Databricks notebook source
# MAGIC %md
# MAGIC # Integrated development acceptance: incremental Smart City Bronze
# MAGIC All inputs in this notebook are clearly labeled synthetic.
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
assert settings["package_version"] == "0.2.0.dev4"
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

import shutil

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import IngestionError, StorageError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.config import ConfigurationLoader, ConfigurationManager
from lakehouse_framework.ingestion import BatchFileIngestion, FileDiscovery
from lakehouse_framework.ingestion.delta import (
    DeltaFileTracker,
    DeltaQuarantineStore,
    DeltaReconciliationStore,
)
from lakehouse_framework.ingestion.incremental import IncrementalFileIngestion
from lakehouse_framework.ingestion.tracking import (
    FileAttempt,
    ReplayRequest,
    identify_file,
)
from lakehouse_framework.monitoring import DatasetRegistry
from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore
from lakehouse_framework.profiling.delta import DeltaProfileStore
from pyspark.sql import functions as F

suffix = re.sub("[^a-z0-9_]", "_", payload["deployment_id"].lower())
prefix = "acceptance_incremental_" + suffix
tables = {
    name: "smartcity_dev.config." + prefix + "_" + name
    for name in ("audit", "registry", "profiles", "tracker", "reconciliation")
}
tables["quarantine"] = "smartcity_dev.quarantine." + prefix + "_records"
for name in (
    "main",
    "mixed",
    "retry",
    "late",
    "audit_failure",
    "mismatch",
    "empty",
    "csv",
    "parquet",
    "interrupted",
):
    tables[name] = "smartcity_dev.bronze." + prefix + "_" + name
assert not any(spark.catalog.tableExists(name) for name in tables.values())
assert all(name.startswith("smartcity_dev.") for name in tables.values())
audit = DeltaAuditSink(spark, tables["audit"])
registry_store = DeltaRegistryStore(spark, tables["registry"])
profiles = DeltaProfileStore(spark, tables["profiles"])
tracker = DeltaFileTracker(spark, tables["tracker"])
reconciliation = DeltaReconciliationStore(spark, tables["reconciliation"])
quarantine = DeltaQuarantineStore(spark, tables["quarantine"])
for adapter in (audit, registry_store, profiles, tracker, reconciliation, quarantine):
    adapter.setup()
    adapter.setup()

volume = f"/Volumes/{settings['catalog']}/{settings['schema']}/{settings['volume']}"
inputs = Path(volume) / "acceptance_inputs" / payload["deployment_id"]
inputs.mkdir(parents=True, exist_ok=False)
landing = inputs / "landing"
landing.mkdir()


def artifact(name):
    return Path(artifacts["fixtures/" + name]["remote"])


first = landing / "first.json"
shutil.copyfile(artifact("acceptance/incremental_four.json"), first)
registry = DatasetRegistry()
manager = ConfigurationManager()
template = ConfigurationLoader().load(
    artifacts["configs/datasets/nyc_311_incremental_synthetic.json"]["remote"]
)


def register(name, path, **policy):
    config = manager.load(
        template,
        environment="dev",
        runtime_overrides={
            "name": name,
            "source": {"path": str(path)},
            "destination": {"table": tables[name]},
            "execution": {"parameters": {"incremental": policy}},
        },
    )
    registry.register(config, replace=True)
    return config


def context():
    return ExecutionContext(
        "smart_city_incremental_acceptance", "batch", environment="dev"
    )


def batch(**overrides):
    return BatchFileIngestion(
        spark,
        tracker=overrides.get("tracker", tracker),
        reconciliation_store=reconciliation,
        quarantine_store=quarantine,
        audit_sink=overrides.get("audit_sink", audit),
        profile_store=profiles,
    )


def recovery_engine():
    return IncrementalFileIngestion(
        spark,
        tracker=tracker,
        reconciliation_store=reconciliation,
        quarantine_store=quarantine,
        audit_sink=audit,
    )


def count(name):
    return (
        spark.table(tables[name]).count()
        if spark.catalog.tableExists(tables[name])
        else 0
    )


def expect_failure(call):
    try:
        call()
    except IngestionError as error:
        return {"type": type(error).__name__, "code": error.error_code}
    raise AssertionError("Expected a controlled ingestion failure")


results = {}
register("main", landing)
registry_store.save(registry, environment="dev")
registry = registry_store.load(environment="dev")
first_run = batch().run(registry, "main", context())
assert first_run.accepted_records == 4 and count("main") == 4
assert first_run.attempts[0].status == "SUCCEEDED"
again = batch().run(registry, "main", context())
assert again.skipped_files == 1 and again.accepted_records == 0 and count("main") == 4
results["new_and_unchanged"] = {
    "first": first_run.to_dict(),
    "repeat": again.to_dict(),
    "bronze_rows": count("main"),
}

# Same content at a new path is deliberately a new file identity.
shutil.copyfile(artifact("acceptance/incremental_four.json"), landing / "second.json")
added = batch().run(registry, "main", context())
assert added.accepted_records == 4 and added.skipped_files == 1 and count("main") == 8
results["new_path"] = added.to_dict()

# Modify only this notebook's newly created synthetic test input, never artifacts.
first.write_text(
    first.read_text().replace("Synthetic acceptance", "Changed synthetic acceptance")
)
results["changed_rejected"] = expect_failure(
    lambda: batch().run(registry, "main", context())
)
assert count("main") == 8
register("main", landing, changed_policy="process_new_version")
changed = batch().run(registry, "main", context())
assert changed.accepted_records == 4 and count("main") == 12
assert (
    next(a for a in changed.attempts if a.status != "SKIPPED").selection_reason
    == "changed"
)
replayed = batch().run(
    registry,
    "main",
    context(),
    replay=ReplayRequest(
        (str(first),), "Synthetic acceptance intentional replay", authorized=True
    ),
)
assert replayed.accepted_records == 4 and count("main") == 16
assert (
    replayed.attempts[0].selection_reason == "replay"
    and replayed.attempts[0].previous_attempt_id
)
assert replayed.attempts[0].run_id != changed.attempts[0].run_id
results["changed_accepted"] = changed.to_dict()
results["intentional_replay"] = replayed.to_dict()

# COMMAND ----------

register(
    "mixed",
    artifact("acceptance/incremental_mixed.json"),
    rejection_policy="quarantine",
    required_fields=["request_id"],
)
mixed = batch().run(registry, "mixed", context())
assert (
    mixed.accepted_records == 2 and mixed.rejected_records == 2 and count("mixed") == 2
)
assert mixed.audit.status == "partial_success"
mixed_id = mixed.attempts[0].attempt_id
assert (
    spark.table(tables["quarantine"]).filter(F.col("attempt_id") == mixed_id).count()
    == 2
)
assert not {"raw_record", "payload", "value", "_corrupt_record"}.intersection(
    spark.table(tables["quarantine"]).columns
)
results["quarantine"] = mixed.to_dict()

register("retry", artifact("acceptance/incremental_failure.json"))
results["strict_file_failure"] = expect_failure(
    lambda: batch().run(registry, "retry", context())
)
identity = identify_file(
    FileDiscovery().discover(artifact("acceptance/incremental_failure.json")).files[0]
)
failed = tracker.latest("dev", "retry", (identity.path,))[identity.path]
assert failed.status == "FAILED" and count("retry") == 0
register(
    "retry",
    artifact("acceptance/incremental_failure.json"),
    retry_failed=True,
    rejection_policy="quarantine",
    required_fields=["request_id"],
)
retried = batch().run(registry, "retry", context())
assert (
    retried.accepted_records == 1
    and retried.rejected_records == 1
    and count("retry") == 1
)
assert (
    retried.attempts[0].previous_attempt_id == failed.attempt_id
    and retried.attempts[0].retry_count == 1
)
assert retried.attempts[0].run_id != failed.run_id
results["failed_retry"] = retried.to_dict()


# Actual Bronze write followed by simulated tracker unavailability. The last
# durable state is WRITE_INTENT, not a fabricated successful completion.
class TrackerOutage:
    def __getattr__(self, name):
        return getattr(tracker, name)

    def write(self, record):
        if (
            record.phase == "BRONZE_COMMITTED"
            or record.status == "RECONCILIATION_REQUIRED"
        ):
            raise StorageError("Synthetic tracker outage")
        tracker.write(record)


register("late", artifact("acceptance/incremental_four.json"))
results["post_bronze_tracker_failure"] = expect_failure(
    lambda: batch(tracker=TrackerOutage()).run(registry, "late", context())
)
four_identity = identify_file(
    FileDiscovery().discover(artifact("acceptance/incremental_four.json")).files[0]
)
late = tracker.latest("dev", "late", (four_identity.path,))[four_identity.path]
assert (
    late.phase == "WRITE_INTENT" and late.status == "PROCESSING" and count("late") == 4
)
results["uncertain_retry_blocked"] = expect_failure(
    lambda: batch().run(registry, "late", context())
)
assert count("late") == 4
recovered = recovery_engine().recover(late.attempt_id, authorized=True)
assert recovered.status == "SUCCEEDED" and count("late") == 4
after_recovery = batch().run(registry, "late", context())
assert after_recovery.skipped_files == 1 and count("late") == 4
results["post_write_recovery"] = {
    "before": late.to_dict(),
    "after": recovered.to_dict(),
    "repeat": after_recovery.to_dict(),
}


class AuditOutage:
    def write(self, record):
        if record.status in {"success", "partial_success"}:
            raise StorageError("Synthetic terminal audit outage")
        audit.write(record)


register("audit_failure", artifact("acceptance/incremental_four.json"))
results["audit_failure"] = expect_failure(
    lambda: batch(audit_sink=AuditOutage()).run(registry, "audit_failure", context())
)
pending = tracker.latest("dev", "audit_failure", (four_identity.path,))[
    four_identity.path
]
assert (
    pending.status == "PROCESSING"
    and pending.phase == "CONTROLS_COMMITTED"
    and count("audit_failure") == 4
)
audit_recovered = recovery_engine().recover(pending.attempt_id, authorized=True)
assert audit_recovered.status == "SUCCEEDED" and count("audit_failure") == 4
results["audit_recovery"] = audit_recovered.to_dict()

# A deliberately short physical write establishes a genuine count mismatch.
# Retain the three-row output; do not guess or append a replacement batch.
import lakehouse_framework.ingestion.incremental as incremental_module

real_write = incremental_module.write_delta_batch


def partial_write(session, frame, destination, mode):
    return real_write(session, frame.limit(3), destination, mode)


register("mismatch", artifact("acceptance/incremental_four.json"))
incremental_module.write_delta_batch = partial_write
try:
    results["controlled_count_mismatch"] = expect_failure(
        lambda: batch().run(registry, "mismatch", context())
    )
finally:
    incremental_module.write_delta_batch = real_write
mismatch = tracker.latest("dev", "mismatch", (four_identity.path,))[four_identity.path]
assert mismatch.status == "RECONCILIATION_REQUIRED" and count("mismatch") == 3
still_pending = recovery_engine().recover(mismatch.attempt_id, authorized=True)
assert still_pending.status == "RECONCILIATION_REQUIRED" and count("mismatch") == 3
results["mismatch_retained_for_investigation"] = still_pending.to_dict()

# Simulate an interrupted pre-write intent, then safely recover and retry it.
register("interrupted", artifact("acceptance/incremental_four.json"), retry_failed=True)
old_context = context()
now = utc_now()
interrupted = FileAttempt(
    generate_run_id(),
    now,
    generate_run_id(),
    "dev",
    "interrupted",
    four_identity,
    tables["interrupted"],
    now,
    old_context.run_id,
    old_context.batch_id,
    status="PROCESSING",
    phase="PREPARED",
)
tracker.write(interrupted)
closed = recovery_engine().recover(interrupted.attempt_id, authorized=True)
assert closed.status == "FAILED" and count("interrupted") == 0
resumed = batch().run(registry, "interrupted", context())
assert (
    resumed.accepted_records == 4
    and resumed.attempts[0].previous_attempt_id == interrupted.attempt_id
)
results["pre_write_interruption"] = {
    "closed": closed.to_dict(),
    "retry": resumed.to_dict(),
}

empty_path = inputs / "empty.json"
empty_path.write_text("")
register("empty", empty_path)
empty = batch().run(registry, "empty", context())
assert (
    empty.accepted_records == 0
    and empty.attempts[0].status == "SUCCEEDED"
    and count("empty") == 0
)
results["empty"] = empty.to_dict()

# COMMAND ----------

# Focused compatibility checks, retaining the accepted append contract for both
# CSV and Parquet instead of re-running the historical dev3 acceptance job.
for format in ("csv", "parquet"):
    cfg = manager.load(
        {
            "name": format,
            "source": {
                "type": "file",
                "path": str(artifact("nyc_taxi_synthetic." + format)),
                "format": format,
                "options": {"header": True, "inferSchema": True}
                if format == "csv"
                else {},
            },
            "destination": {"table": tables[format]},
        },
        environment="dev",
    )
    registry.register(cfg)
    compatibility = BatchFileIngestion(spark, audit_sink=audit).run(
        registry, format, context()
    )
    assert compatibility.written_records == 4 and count(format) == 4
    results["append_regression_" + format] = {
        "rows": compatibility.written_records,
        "schema": compatibility.schema.to_dict(),
    }
foundation = ExecutionContext(
    "foundation", "verification", environment="dev", metadata={"api_token": "SYNTHETIC"}
)
assert (
    foundation.run_id != foundation.batch_id
    and foundation.start_time.utcoffset().total_seconds() == 0
)
assert foundation.to_dict()["metadata"]["api_token"] == "[REDACTED]"
assert spark.range(2).count() == 2
registry_store.save(registry, environment="dev")
assert len(registry_store.load(environment="dev").select(environment="dev")) == len(
    registry.select(environment="dev")
)

table_counts = {name: count(name) for name in tables}
assert table_counts["quarantine"] == 3
recon_statuses = {
    r["status"]: r["count"]
    for r in spark.table(tables["reconciliation"]).groupBy("status").count().collect()
}
assert recon_statuses.get("MISMATCH", 0) >= 2 and recon_statuses.get("MATCHED", 0) >= 1
audit_statuses = {
    r["status"]: r["count"]
    for r in spark.table(tables["audit"]).groupBy("status").count().collect()
}
assert (
    audit_statuses.get("failed", 0) >= 4
    and audit_statuses.get("partial_success", 0) >= 2
)
summary = {
    "status": "passed",
    "check": "incremental_integration",
    "classification": "synthetic_only",
    "version": distribution.version,
    "wheel_sha256": hashlib.sha256(Path(wheel).read_bytes()).hexdigest(),
    "module_count": len(installed),
    "verified_artifacts": len(artifacts),
    "python": platform.python_version(),
    "spark": spark.version,
    "tables": tables,
    "table_counts": table_counts,
    "scenarios": results,
    "schemas": {
        name: json.loads(spark.table(tables[name]).schema.json())
        for name in ("main", "mixed", "quarantine")
    },
    "reconciliation_statuses": recon_statuses,
    "audit_statuses": audit_statuses,
    "controlled_unresolved_attempt": {
        "attempt_id": mismatch.attempt_id,
        "expected": 4,
        "actual": 3,
        "status": "RECONCILIATION_REQUIRED",
    },
    "guarantees": "single-writer file-level repeat suppression; count reconciliation; no cross-table exactly-once; intentional replay appends",
}
print(json.dumps(summary, indent=2))
globals()["dbutils"].notebook.exit(json.dumps(summary))
