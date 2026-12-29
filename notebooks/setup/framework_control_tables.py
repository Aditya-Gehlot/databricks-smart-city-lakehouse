# Databricks notebook source
# MAGIC %md
# MAGIC # Optional milestone control tables
# MAGIC Install the 0.2.0.dev3 wheel on standard Serverless first. Run manually with
# MAGIC CREATE TABLE access in the existing schema. These idempotent operations create
# MAGIC two managed Delta tables; they never create a catalog, overwrite data or evolve
# MAGIC an existing schema. Runtime verification is pending. Use secret references in
# MAGIC registry configurations and restrict access to configuration metadata.

# COMMAND ----------

from lakehouse_framework.monitoring.delta import DeltaAuditSink, DeltaRegistryStore

AUDIT_TABLE = "smartcity_dev.config.execution_audit"
REGISTRY_TABLE = "smartcity_dev.config.dataset_registry"

DeltaAuditSink(spark, AUDIT_TABLE).setup()  # noqa: F821
DeltaRegistryStore(spark, REGISTRY_TABLE).setup()  # noqa: F821
print("Control-table CREATE TABLE IF NOT EXISTS operations executed.")
