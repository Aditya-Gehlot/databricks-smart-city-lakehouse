"""Delta adapters for file history, count reconciliation and safe quarantine."""

import json

from lakehouse_framework.common.exceptions import StorageError, ValidationError
from lakehouse_framework.ingestion.quarantine import QUARANTINE_SCHEMA
from lakehouse_framework.ingestion.reconciliation import ReconciliationRecord
from lakehouse_framework.ingestion.tracking import FileAttempt, attempt_json
from lakehouse_framework.monitoring.delta import _DeltaTable


class DeltaFileTracker(_DeltaTable):
    schema = (
        "event_id STRING, event_at TIMESTAMP, attempt_id STRING, environment STRING, "
        "dataset_name STRING, source_path STRING, status STRING, "
        "event_sequence BIGINT, payload_json STRING"
    )

    def write(self, attempt: FileAttempt):
        if not isinstance(attempt, FileAttempt):
            raise ValidationError("Tracker requires a FileAttempt.")
        self._append(
            [
                {
                    "event_id": attempt.event_id,
                    "event_at": attempt.event_at,
                    "attempt_id": attempt.attempt_id,
                    "environment": attempt.environment,
                    "dataset_name": attempt.dataset_name,
                    "source_path": attempt.identity.path,
                    "status": attempt.status,
                    "event_sequence": attempt.sequence,
                    "payload_json": attempt_json(attempt),
                }
            ]
        )

    @staticmethod
    def _decode(row):
        record = FileAttempt.from_dict(json.loads(row["payload_json"]))
        if (
            any(
                row[key] != getattr(record, key)
                for key in ("event_id", "attempt_id", "environment", "dataset_name", "status")
            )
            or row["source_path"] != record.identity.path
            or row["event_sequence"] != record.sequence
        ):
            raise ValidationError("Tracker columns disagree with the structured attempt.")
        return record

    def latest(self, environment, dataset_name, paths):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        if len(paths) > 10000:
            raise ValidationError("Tracker selection is bounded to 10000 files.")
        if not paths:
            return {}
        try:
            frame = self.spark.table(self.table).filter(
                (F.col("environment") == environment)
                & (F.col("dataset_name") == dataset_name)
                & F.col("source_path").isin(list(paths))
            )
            window = Window.partitionBy("source_path").orderBy(
                F.col("event_sequence").desc(), F.col("event_id").desc()
            )
            rows = (
                frame.withColumn("_rank", F.row_number().over(window))
                .filter(F.col("_rank") == 1)
                .limit(len(paths) + 1)
                .collect()
            )
        except Exception:
            raise StorageError("Tracker selection failed; inspect secured Spark logs.") from None
        if len(rows) > len(paths):
            raise ValidationError("Tracker selection limit exceeded.")
        decoded = [self._decode(row) for row in rows]
        return {r.identity.path: r for r in decoded}

    def by_attempt(self, attempt_id):
        from pyspark.sql import functions as F

        try:
            rows = (
                self.spark.table(self.table)
                .filter(F.col("attempt_id") == attempt_id)
                .orderBy(F.col("event_sequence").desc(), F.col("event_id").desc())
                .limit(1)
                .collect()
            )
        except Exception:
            raise StorageError("Attempt read failed; inspect secured Spark logs.") from None
        if not rows:
            raise ValidationError("Unknown processing attempt.")
        return self._decode(rows[0])


class DeltaReconciliationStore(_DeltaTable):
    schema = (
        "reconciliation_id STRING, attempt_id STRING, run_id STRING, batch_id STRING, "
        "environment STRING, dataset_name STRING, status STRING, "
        "reconciled_at TIMESTAMP, payload_json STRING"
    )

    def write(self, record: ReconciliationRecord):
        if not isinstance(record, ReconciliationRecord):
            raise ValidationError("Reconciliation requires a structured record.")
        fields = {
            key: getattr(record, key)
            for key in (
                "reconciliation_id",
                "attempt_id",
                "run_id",
                "batch_id",
                "environment",
                "dataset_name",
                "status",
                "reconciled_at",
            )
        }
        fields["payload_json"] = json.dumps(record.to_dict(), allow_nan=False)
        self._append([fields])


class DeltaQuarantineStore(_DeltaTable):
    schema = QUARANTINE_SCHEMA

    def write(self, dataframe):
        from lakehouse_framework.ingestion.batch import write_delta_batch

        write_delta_batch(self.spark, dataframe, self.table.replace("`", ""), "append")

    def count_attempt(self, attempt):
        from pyspark.sql import functions as F

        frame = self.spark.table(self.table).filter(F.col("attempt_id") == attempt.attempt_id)
        total = frame.count()
        valid = frame.filter(
            (F.col("run_id") == attempt.run_id)
            & (F.col("batch_id") == attempt.batch_id)
            & (F.col("dataset_name") == attempt.dataset_name)
            & (F.col("environment") == attempt.environment)
            & (F.col("file_id") == attempt.identity.file_id)
        ).count()
        return total, total == valid
