"""Explicitly injected Spark adapters for append-only Delta control tables.

Setup never creates a catalog/schema, overwrites a table or enables schema evolution.
Registry snapshots are configuration data, including unresolved secret addresses;
callers must use secret references and restrict access to the registry table.
"""

import json
from dataclasses import asdict

from lakehouse_framework.common.exceptions import StorageError, ValidationError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.common.validators import (
    validate_environment,
    validate_positive_integer,
    validate_table_identifier,
)
from lakehouse_framework.config import validate_configuration
from lakehouse_framework.monitoring.audit import AuditRecord
from lakehouse_framework.monitoring.registry import DatasetRegistry

AUDIT_SCHEMA = (
    "event_id STRING, run_id STRING, batch_id STRING, dataset_name STRING, component STRING, "
    "environment STRING, status STRING, started_at TIMESTAMP, completed_at TIMESTAMP, "
    "duration_seconds DOUBLE, processed_records BIGINT, successful_records BIGINT, "
    "rejected_records BIGINT, failure_type STRING, metadata_json STRING"
)
REGISTRY_SCHEMA = (
    "registration_id STRING, registered_at TIMESTAMP, environment STRING, dataset_name STRING, "
    "enabled BOOLEAN, configuration_json STRING"
)


def _quoted_table(table: str) -> str:
    validate_table_identifier(table)
    return ".".join(f"`{part}`" for part in table.split("."))


class _DeltaTable:
    schema: str

    def __init__(self, spark, table: str) -> None:
        self.spark = spark
        self.table = _quoted_table(table)
        self.table_name = table

    def setup(self) -> None:
        try:
            self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({self.schema}) USING DELTA")
        except Exception:
            raise StorageError("Control-table setup failed; inspect secured Spark logs.") from None

    def _append(self, rows: list[dict]) -> None:
        if not rows:
            return
        try:
            # Existing tables must have the declared schema; never evolve it implicitly.
            expected = self.spark.createDataFrame([], schema=self.schema).schema
            actual = self.spark.table(self.table).schema
        except Exception:
            raise StorageError(
                "Control-table schema read failed; inspect secured Spark logs."
            ) from None
        if [(f.name, f.dataType) for f in actual] != [(f.name, f.dataType) for f in expected]:
            raise ValidationError("Existing control table has an incompatible schema.")
        try:
            self.spark.createDataFrame(rows, schema=self.schema).write.format("delta").mode(
                "append"
            ).saveAsTable(self.table)
        except Exception:
            raise StorageError("Control-table append failed; inspect secured Spark logs.") from None


class DeltaAuditSink(_DeltaTable):
    schema = AUDIT_SCHEMA

    def write(self, record: AuditRecord) -> None:
        if not isinstance(record, AuditRecord):
            raise ValidationError("Delta audit sink requires an AuditRecord.")
        self._append([asdict(record)])


class DeltaRegistryStore(_DeltaTable):
    schema = REGISTRY_SCHEMA

    def save(self, registry: DatasetRegistry, *, environment: str) -> None:
        configurations = registry.select(environment=environment, enabled_only=False)
        now = utc_now()
        self._append(
            [
                {
                    "registration_id": generate_run_id(),
                    "registered_at": now,
                    "environment": configuration.environment.name,
                    "dataset_name": configuration.name,
                    "enabled": configuration.execution.enabled,
                    "configuration_json": json.dumps(configuration.to_dict(), allow_nan=False),
                }
                for configuration in configurations
            ]
        )

    def load(self, *, environment: str, max_datasets: int = 1000) -> DatasetRegistry:
        """Select latest snapshots per dataset, bounded before driver collection."""
        validate_environment(environment)
        validate_positive_integer(max_datasets, "maximum registry datasets")
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        try:
            window = Window.partitionBy("dataset_name").orderBy(
                F.col("registered_at").desc(), F.col("registration_id").desc()
            )
            rows = (
                self.spark.table(self.table)
                .filter(F.col("environment") == environment)
                .withColumn("_latest", F.row_number().over(window))
                .filter(F.col("_latest") == 1)
                .limit(max_datasets + 1)
                .collect()
            )
        except Exception:
            raise StorageError("Registry read failed; inspect secured Spark logs.") from None
        if len(rows) > max_datasets:
            raise ValidationError("Registry dataset limit exceeded.")
        registry = DatasetRegistry()
        for row in rows:
            configuration = validate_configuration(json.loads(row["configuration_json"]))
            if (
                configuration.environment.name != environment
                or configuration.name != row["dataset_name"]
                or configuration.execution.enabled != row["enabled"]
            ):
                raise ValidationError("Stored registry columns disagree with configuration.")
            registry.register(configuration)
        return registry
