"""Append-only intents for serialized multi-table operations; no atomicity claim."""

import json

from lakehouse_framework.common.exceptions import StorageError, ValidationError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.monitoring.delta import _DeltaTable


class DeltaOperationStore(_DeltaTable):
    schema = (
        "event_id STRING, operation_id STRING, dataset_name STRING, destination STRING, "
        "run_id STRING, batch_id STRING, sequence BIGINT, phase STRING, "
        "recorded_at TIMESTAMP, evidence_json STRING"
    )

    def assert_new(self, operation_id):
        from pyspark.sql import functions as F

        if not isinstance(operation_id, str) or not operation_id.strip() or len(operation_id) > 128:
            raise ValidationError("A bounded new operation identity is required.")
        if (
            self.spark.table(self.table)
            .filter(F.col("operation_id") == operation_id)
            .limit(1)
            .count()
        ):
            raise ValidationError(
                "Operation identity already exists; do not reuse evaluation evidence."
            )

    def assert_available(self, dataset, destination):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        latest = (
            self.spark.table(self.table)
            .filter(F.col("destination") == destination)
            .withColumn(
                "latest",
                F.row_number().over(
                    Window.partitionBy("operation_id").orderBy(F.col("sequence").desc())
                ),
            )
        )
        if latest.filter("latest = 1 AND phase != 'COMPLETE'").limit(1).count():
            raise StorageError(
                "Unresolved operation intent blocks writes; reconcile operation evidence."
            )

    def record(self, operation_id, dataset, destination, context, sequence, phase, evidence=None):
        allowed = {
            "INTENT",
            "METRICS",
            "QUARANTINE",
            "SILVER",
            "AUDIT",
            "COMPLETE",
            "RECONCILIATION_REQUIRED",
        }
        if (
            phase not in allowed
            or isinstance(sequence, bool)
            or not isinstance(sequence, int)
            or sequence < 0
        ):
            raise ValidationError("Invalid operation phase or sequence.")
        # Only operational counts/identifiers belong here, never record payloads.
        evidence = {} if evidence is None else evidence
        if any(not isinstance(v, (str, int, float, bool, type(None))) for v in evidence.values()):
            raise ValidationError("Operation evidence must contain scalar control metadata.")
        self._append(
            [
                dict(
                    event_id=generate_run_id(),
                    operation_id=operation_id,
                    dataset_name=dataset,
                    destination=destination,
                    run_id=context.run_id,
                    batch_id=context.batch_id,
                    sequence=sequence,
                    phase=phase,
                    recorded_at=utc_now(),
                    evidence_json=json.dumps(evidence, allow_nan=False),
                )
            ]
        )
