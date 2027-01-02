"""Managed quality rejections extending the existing quarantine Delta adapter.

Payload access requires explicit record selection. Raw evidence is immutable;
corrections and replay transitions are append-only and require serialized writers.
"""

import json

from lakehouse_framework.common.exceptions import DataQualityError, StorageError, ValidationError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.ingestion.delta import DeltaQuarantineStore
from lakehouse_framework.ingestion.quarantine import QUARANTINE_SCHEMA
from lakehouse_framework.monitoring.audit import AuditExecution
from lakehouse_framework.monitoring.delta import _DeltaTable
from lakehouse_framework.quality import QualityEngine
from lakehouse_framework.quality.rules import qcol
from lakehouse_framework.storage.merge import merge_frame

MANAGED_SCHEMA = QUARANTINE_SCHEMA + (
    ", rejection_id STRING, failed_rules ARRAY<STRING>, payload_json STRING, "
    "schema_json STRING, occurrence_count BIGINT, input_id STRING, source_ingested_at TIMESTAMP, "
    "destination_table STRING, ingestion_metadata_json STRING"
)
EVENT_SCHEMA = (
    "event_id STRING, rejection_id STRING, sequence BIGINT, state STRING, recorded_at TIMESTAMP, "
    "run_id STRING, batch_id STRING, correction_json STRING, replay_id STRING, reason_code STRING"
)
TRANSITIONS = {
    "PENDING": {"PENDING", "CORRECTED"},
    "CORRECTED": {"CORRECTED", "REPLAY_REQUESTED", "RECONCILIATION_REQUIRED"},
    "REPLAY_REQUESTED": {"RESOLVED", "RECONCILIATION_REQUIRED"},
    "RESOLVED": set(),
    "RECONCILIATION_REQUIRED": set(),
}


def validate_transition(previous, target):
    if previous not in TRANSITIONS or target not in TRANSITIONS[previous]:
        raise ValidationError("Quarantine transition is invalid or requires reconciliation.")


class ManagedQuarantineStore(DeltaQuarantineStore):
    schema = MANAGED_SCHEMA

    def __init__(self, spark, table, event_table):
        super().__init__(spark, table)
        self.events = _Events(spark, event_table)

    def setup(self):
        super().setup()
        self.events.setup()

    def capture(self, rejected, context, dataset, payload_columns, *, destination):
        from pyspark.sql import functions as F

        from lakehouse_framework.common.validators import validate_table_identifier

        validate_table_identifier(destination)

        if not payload_columns or any(n not in rejected.columns for n in payload_columns):
            raise ValidationError("Quarantine requires an explicit existing payload allowlist.")
        payload = rejected.select(*[qcol(n) for n in payload_columns])
        schema_json = payload.schema.json()
        text = F.to_json(
            F.struct(*[qcol(n) for n in payload_columns]), {"ignoreNullFields": "false"}
        )
        if rejected.filter(F.length(text) > 65536).limit(1).count():
            raise ValidationError("Selected quarantine payload exceeds the record size limit.")

        def lineage(name):
            return qcol(name) if name in rejected.columns else F.lit(None).cast("string")

        frame = rejected.select(
            F.lit(context.environment).alias("environment"),
            F.lit(dataset).alias("dataset_name"),
            F.sha2(F.coalesce(lineage("_lh_source_file"), F.lit("table")), 256).alias("file_id"),
            lineage("_lh_source_file").alias("source_path"),
            lineage("_lh_run_id").alias("run_id"),
            lineage("_lh_batch_id").alias("batch_id"),
            lineage("_lh_attempt_id").alias("attempt_id"),
            F.lit("QUALITY_REJECTED").alias("reason_code"),
            F.lit("Configured quality or transformation rules rejected this record.").alias(
                "safe_description"
            ),
            F.lit(utc_now()).alias("rejected_at"),
            F.lit("PENDING").alias("remediation_status"),
            F.sha2(F.concat_ws(":", F.lit(dataset), qcol("_sl_input_id")), 256).alias(
                "rejection_id"
            ),
            qcol("_dq_failures").alias("failed_rules"),
            text.alias("payload_json"),
            F.lit(schema_json).alias("schema_json"),
            qcol("_sl_input_id").alias("input_id"),
            qcol("_lh_ingested_at").cast("timestamp").alias("source_ingested_at"),
            F.lit(destination).alias("destination_table"),
            F.to_json(
                F.struct(*[qcol(n) for n in sorted(rejected.columns) if n.startswith("_lh_")]),
                {"ignoreNullFields": "false"},
            ).alias("ingestion_metadata_json"),
        )
        # Identical physical rows share immutable evidence plus an explicit multiplicity.
        grouped = (
            frame.groupBy(*[qcol(n) for n in frame.columns])
            .count()
            .withColumnRenamed("count", "occurrence_count")
        )
        expected = [f.name for f in self.spark.createDataFrame([], MANAGED_SCHEMA).schema]
        merge_frame(self.spark, grouped.select(*expected), self.table_name, ["rejection_id"])

    def retrieve(self, rejection_ids, *, include_payload=False):
        if (
            not isinstance(rejection_ids, (list, tuple))
            or not 0 < len(rejection_ids) <= 100
            or any(not isinstance(v, str) or len(v) != 64 for v in rejection_ids)
        ):
            raise ValidationError("Select between one and 100 rejection identifiers.")
        from pyspark.sql import functions as F

        frame = self.spark.table(self.table).filter(F.col("rejection_id").isin(rejection_ids))
        if not include_payload:
            frame = frame.drop("payload_json", "schema_json")
        rows = frame.limit(101).collect()
        if len(rows) > 100:
            raise ValidationError("Quarantine selection is ambiguous.")
        return [r.asDict() for r in rows]

    def latest(self, rejection_id):
        from pyspark.sql import functions as F

        rows = (
            self.spark.table(self.events.table)
            .filter(F.col("rejection_id") == rejection_id)
            .orderBy(F.col("sequence").desc())
            .limit(1)
            .collect()
        )
        return (
            rows[0].asDict()
            if rows
            else {"state": "PENDING", "sequence": 0, "correction_json": None, "replay_id": None}
        )

    def transition(
        self,
        rejection_id,
        state,
        context,
        *,
        correction_json=None,
        replay_id=None,
        reason="VALIDATED",
    ):
        previous = self.latest(rejection_id)
        validate_transition(previous["state"], state)
        self.events._append(
            [
                dict(
                    event_id=generate_run_id(),
                    rejection_id=rejection_id,
                    sequence=previous["sequence"] + 1,
                    state=state,
                    recorded_at=utc_now(),
                    run_id=context.run_id,
                    batch_id=context.batch_id,
                    correction_json=correction_json,
                    replay_id=replay_id,
                    reason_code=reason,
                )
            ]
        )

    def correct(self, rejection_id, payload, quality, context, audit_sink):
        """Only canonical allowlisted payloads; no implicit casts or free-form fields."""
        from pyspark.sql.types import StructType

        selected = self.retrieve([rejection_id], include_payload=True)
        if len(selected) != 1:
            raise ValidationError("Selected rejection does not exist.")
        self.assert_correctable(rejection_id)
        schema = StructType.fromJson(json.loads(selected[0]["schema_json"]))
        if not isinstance(payload, dict) or set(payload) != set(schema.fieldNames()):
            raise ValidationError(
                "Correction must contain exactly the allowlisted canonical fields."
            )
        audit = AuditExecution(context, selected[0]["dataset_name"], audit_sink)
        audit.start()
        correction_stored = False
        try:
            if len(json.dumps(payload, allow_nan=False).encode()) > 65536:
                raise ValidationError("Correction payload exceeds the record size limit.")
            frame = self.spark.createDataFrame([payload], schema)
            result = QualityEngine().evaluate(frame, quality, context, selected[0]["dataset_name"])
            if result.metrics.failed_records:
                raise DataQualityError("Correction failed quality revalidation.")
            # JSON round-trip is explicit application data in the restricted table only.
            text = json.dumps(payload, allow_nan=False)
            self.transition(rejection_id, "CORRECTED", context, correction_json=text)
            correction_stored = True
            audit.complete(1)
        except Exception as error:
            if correction_stored:
                self.transition(
                    rejection_id,
                    "RECONCILIATION_REQUIRED",
                    context,
                    reason="CORRECTION_AUDIT_UNCERTAIN",
                )
            else:
                previous = self.latest(rejection_id)
                uncertain = (
                    previous.get("run_id") == context.run_id and previous["state"] == "CORRECTED"
                )
                self.transition(
                    rejection_id,
                    "RECONCILIATION_REQUIRED" if uncertain else previous["state"],
                    context,
                    correction_json=previous["correction_json"],
                    reason="CORRECTION_OUTCOME_UNCERTAIN" if uncertain else "CORRECTION_REJECTED",
                )
            audit.fail(error)
            raise DataQualityError(
                "Correction was not accepted; original evidence is retained."
            ) from None

    def assert_correctable(self, rejection_id):
        if self.latest(rejection_id)["state"] not in {"PENDING", "CORRECTED"}:
            raise StorageError("Rejection is resolved or requires reconciliation.")

    def replay(self, rejection_id, *, authorized, pipeline, configuration, context):
        if authorized is not True:
            raise ValidationError("Remediation replay requires explicit authorization.")
        from pyspark.sql import functions as F
        from pyspark.sql.types import StructType

        selected = self.retrieve([rejection_id], include_payload=True)
        if len(selected) != 1:
            raise ValidationError("Selected rejection does not exist.")
        state = self.latest(rejection_id)
        if state["state"] == "RESOLVED":
            return {"status": "already_resolved", "rejection_id": rejection_id}
        if state["state"] != "CORRECTED":
            raise StorageError(
                "Replay requires a validated correction and no uncertain prior write."
            )
        record, replay_id = selected[0], generate_run_id()
        if (
            configuration.name != record["dataset_name"]
            or configuration.destination.table != record["destination_table"]
            or context.environment != record["environment"]
            or configuration.environment.name != record["environment"]
        ):
            raise ValidationError(
                "Replay configuration must match the rejected dataset and destination."
            )
        frame = self.spark.createDataFrame(
            [json.loads(state["correction_json"])],
            StructType.fromJson(json.loads(record["schema_json"])),
        )
        # Restore original lineage; corrections get an explicit monotonic revision.
        for name, field in (
            ("_lh_run_id", "run_id"),
            ("_lh_batch_id", "batch_id"),
            ("_lh_attempt_id", "attempt_id"),
            ("_lh_source_file", "source_path"),
        ):
            frame = frame.withColumn(name, F.lit(record[field]).cast("string"))
        frame = frame.withColumn("_sl_input_id", F.lit(record["input_id"]))
        frame = frame.withColumn("_lh_ingested_at", F.lit(record["source_ingested_at"]))
        for name, value in json.loads(record["ingestion_metadata_json"]).items():
            kind = (
                "timestamp"
                if name in {"_lh_ingested_at", "_lh_source_modified_at"}
                else "bigint"
                if name == "_lh_source_size"
                else "string"
            )
            frame = frame.withColumn(name, F.lit(value).cast(kind))
        self.transition(rejection_id, "REPLAY_REQUESTED", context, replay_id=replay_id)
        try:
            result = pipeline.run(
                configuration,
                context,
                dataframe=frame,
                canonical=True,
                correction_revision=state["sequence"],
                operation_id=replay_id,
            )
            self.transition(rejection_id, "RESOLVED", context, replay_id=replay_id)
            return {
                "status": "resolved",
                "rejection_id": rejection_id,
                "operation_id": result.operation_id,
            }
        except Exception:
            self.transition(
                rejection_id,
                "RECONCILIATION_REQUIRED",
                context,
                replay_id=replay_id,
                reason="REPLAY_OUTCOME_UNCERTAIN",
            )
            raise StorageError(
                "Replay outcome requires reconciliation; automatic replay is blocked."
            ) from None


class _Events(_DeltaTable):
    schema = EVENT_SCHEMA
