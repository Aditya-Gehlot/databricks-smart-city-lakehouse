"""Optional Spark adapter for append-only structured profile and inventory snapshots."""

import json

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.helpers import generate_run_id
from lakehouse_framework.ingestion.discovery import FileInventory
from lakehouse_framework.monitoring.delta import _DeltaTable
from lakehouse_framework.profiling.engine import DatasetProfile
from lakehouse_framework.profiling.schema import SchemaInspection

PROFILE_SCHEMA = (
    "profile_id STRING, run_id STRING, batch_id STRING, environment STRING, "
    "dataset_name STRING, profiled_at TIMESTAMP, record_count BIGINT, column_count BIGINT, "
    "schema_json STRING, inventory_json STRING, profile_json STRING"
)


class DeltaProfileStore(_DeltaTable):
    """One bounded JSON metrics/inventory record per profiling run, no source-row collection."""

    schema = PROFILE_SCHEMA

    def save(
        self,
        context: ExecutionContext,
        dataset_name: str,
        inventory: FileInventory,
        inspection: SchemaInspection,
        profile: DatasetProfile,
    ) -> None:
        from lakehouse_framework.common.validators import validate_non_empty_string

        validate_non_empty_string(dataset_name, "dataset name")
        if not isinstance(context, ExecutionContext) or not isinstance(profile, DatasetProfile):
            raise ValidationError("Profile persistence requires execution context and profile.")
        self._append(
            [
                {
                    "profile_id": generate_run_id(),
                    "run_id": context.run_id,
                    "batch_id": context.batch_id,
                    "environment": context.environment,
                    "dataset_name": dataset_name,
                    "profiled_at": profile.profiled_at,
                    "record_count": profile.record_count,
                    "column_count": profile.column_count,
                    "schema_json": json.dumps(inspection.to_dict(), allow_nan=False),
                    "inventory_json": json.dumps(inventory.to_dict(), allow_nan=False),
                    "profile_json": json.dumps(profile.to_dict(), allow_nan=False),
                }
            ]
        )
