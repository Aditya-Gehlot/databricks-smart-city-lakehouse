"""Read-only operational diagnosis and narrowly evidenced control-only recovery."""

import json
from dataclasses import asdict, dataclass, field

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import StorageError, ValidationError
from lakehouse_framework.common.helpers import to_json_serializable
from lakehouse_framework.common.validators import validate_table_identifier
from lakehouse_framework.monitoring.audit import AuditExecution


@dataclass(frozen=True)
class ReconciliationResult:
    operation_id: str
    dataset_name: str
    destination: str
    run_id: str
    batch_id: str
    phase: str
    classification: str
    recommended_action: str
    automated_recovery_safe: bool
    expected: dict = field(default_factory=dict)
    observed: dict = field(default_factory=dict)
    write_evidence: tuple[str, ...] = ()

    def to_dict(self):
        return to_json_serializable(asdict(self))


def classify_operation(identity, expected, observed, phases):
    """Pure classification; callers cannot use this result to authorize a write."""
    phase = identity["phase"]
    if phase == "COMPLETE":
        classification, action, safe = "COMPLETE", "No recovery required.", False
    else:
        checks = ("metrics_match", "destination_matches", "audit_matches", "quarantine_proven")
        safe = phase == "AUDIT" and all(observed.get(name) is True for name in checks)
        safe = safe and {"INTENT", "METRICS", "QUARANTINE", "SILVER", "AUDIT"} <= set(phases)
        if safe:
            classification, action = (
                "OUTPUTS_COMMITTED_FINALIZATION_MISSING",
                "Authorize control-only finalization.",
            )
        elif observed.get("destination_exists") is False:
            classification, action = (
                "OUTPUT_MISSING",
                "Investigate missing output; retain destination block.",
            )
        elif observed.get("destination_matches") is False:
            classification, action = (
                "COUNT_OR_IDENTITY_MISMATCH",
                "Investigate write identities/counts; retain block.",
            )
        else:
            classification, action = (
                "INSUFFICIENT_EVIDENCE",
                "Inspect journal, metrics, quarantine and audit; retain block.",
            )
    return ReconciliationResult(
        **identity,
        classification=classification,
        recommended_action=action,
        automated_recovery_safe=safe,
        expected=dict(expected),
        observed=dict(observed),
        write_evidence=tuple(phases),
    )


class DeltaOperationReconciler:
    """Serialized-writer inspector for the existing Silver operation journal.

    Recovery only closes a lost COMPLETE after durable AUDIT, exact operation row
    counts, coherent quality/audit records and zero quarantine requirements.
    Superseded, replayed or rejected-row cases without exact evidence stay blocked.
    Historical tables are never changed by inspection.
    """

    def __init__(
        self,
        spark,
        operation_store,
        *,
        quality_table,
        audit_table,
        quarantine_event_table=None,
        audit_sink=None,
    ):
        for table in (quality_table, audit_table, quarantine_event_table):
            if table is not None:
                validate_table_identifier(table)
        self.spark, self.operations = spark, operation_store
        self.quality_table, self.audit_table = quality_table, audit_table
        self.quarantine_event_table, self.audit_sink = quarantine_event_table, audit_sink

    def incomplete(self, *, limit=100):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        _limit(limit)
        latest = self.spark.table(self.operations.table).withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("operation_id").orderBy(F.col("sequence").desc())
            ),
        )
        records = latest.filter("_rn=1 AND phase <> 'COMPLETE'").select(
            "operation_id", "dataset_name", "destination", "run_id", "batch_id", "phase"
        )
        total = records.count()
        return {
            "total": total,
            "truncated": total > limit,
            "operations": [
                r.asDict() for r in records.orderBy("operation_id").limit(limit).collect()
            ],
        }

    def unresolved_replays(self, *, limit=100):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        _limit(limit)
        if self.quarantine_event_table is None:
            raise ValidationError("A quarantine event table is required.")
        latest = self.spark.table(self.quarantine_event_table).withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("rejection_id").orderBy(F.col("sequence").desc())
            ),
        )
        frame = latest.filter(
            "_rn=1 AND state IN ('REPLAY_REQUESTED','RECONCILIATION_REQUIRED')"
        ).select("rejection_id", "state", "run_id", "batch_id", "replay_id", "reason_code")
        total = frame.count()
        return {
            "total": total,
            "truncated": total > limit,
            "replays": [r.asDict() for r in frame.orderBy("rejection_id").limit(limit).collect()],
        }

    def inspect(self, operation_id):
        from pyspark.sql import functions as F

        if not isinstance(operation_id, str) or not operation_id.strip() or len(operation_id) > 128:
            raise ValidationError("A bounded operation identity is required.")
        rows = (
            self.spark.table(self.operations.table)
            .filter(F.col("operation_id") == operation_id)
            .orderBy("sequence")
            .limit(1001)
            .collect()
        )
        if not rows or len(rows) > 1000:
            raise ValidationError("Operation is missing or exceeds the bounded journal history.")
        latest = rows[-1].asDict()
        identities = {(r.dataset_name, r.destination, r.run_id, r.batch_id) for r in rows}
        if len(identities) != 1 or len({r.sequence for r in rows}) != len(rows):
            raise StorageError(
                "Operation history contains conflicting identities or sequence numbers."
            )
        identity = {
            n: latest[n]
            for n in ("operation_id", "dataset_name", "destination", "run_id", "batch_id", "phase")
        }
        evidence = {r.phase: json.loads(r.evidence_json) for r in rows}
        expected = {
            "total": evidence.get("INTENT", {}).get("total"),
            "rejected": evidence.get("INTENT", {}).get("rejected"),
            "selected": evidence.get("SILVER", {}).get("selected"),
        }
        destination = latest["destination"]
        validate_table_identifier(destination)
        exists = self.spark.catalog.tableExists(destination)
        observed = {
            "destination_exists": exists,
            "destination_operation_records": None,
            "destination_matches": False,
            "metrics_match": False,
            "audit_matches": False,
            "quarantine_proven": expected["rejected"] == 0,
        }
        if exists and "_sl_operation_id" in self.spark.table(destination).columns:
            count = (
                self.spark.table(destination)
                .filter(F.col("_sl_operation_id") == operation_id)
                .count()
            )
            observed.update(
                destination_operation_records=count,
                destination_matches=expected["selected"] is not None
                and count == expected["selected"],
            )
        metrics = (
            self.spark.table(self.quality_table)
            .filter(F.col("evaluation_id") == operation_id)
            .limit(2)
            .collect()
        )
        if len(metrics) == 1:
            m = metrics[0]
            observed["environment"] = m.environment
            observed["metrics_match"] = (
                m.dataset_name == latest["dataset_name"]
                and m.run_id == latest["run_id"]
                and m.batch_id == latest["batch_id"]
                and m.total_records == expected["total"]
                and m.quarantined_records == expected["rejected"]
                and m.status == "success"
            )
        terminal = (
            self.spark.table(self.audit_table)
            .filter(
                (F.col("run_id") == latest["run_id"])
                & (F.col("batch_id") == latest["batch_id"])
                & (F.col("dataset_name") == latest["dataset_name"])
                & (F.col("status") != "running")
            )
            .limit(2)
            .collect()
        )
        if len(terminal) == 1:
            a = terminal[0]
            observed["audit_matches"] = (
                a.status == "success"
                and a.processed_records == expected["total"]
                and a.rejected_records == 0
            )
        return classify_operation(identity, expected, observed, [r.phase for r in rows])

    def recover(self, operation_id, *, authorized=False, context):
        if authorized is not True or self.audit_sink is None:
            raise ValidationError("Recovery requires explicit authorization and an audit sink.")
        from pyspark.sql import functions as F

        result = self.inspect(operation_id)
        if result.phase == "COMPLETE":
            return result
        if not result.automated_recovery_safe:
            raise StorageError(
                "Evidence is insufficient for recovery; the destination remains blocked."
            )
        if result.observed.get("environment") != context.environment:
            raise ValidationError("Recovery context must match the original environment.")
        recovery_context = ExecutionContext(
            context.pipeline_name,
            "operation_reconciliation",
            environment=context.environment,
            run_id=context.run_id,
            batch_id=context.batch_id,
            metadata={
                "operation_id": operation_id,
                "source_run_id": result.run_id,
                "source_batch_id": result.batch_id,
            },
        )
        audit = AuditExecution(recovery_context, result.dataset_name, self.audit_sink)
        audit.start()
        # No data rewrite. A failed audit leaves the original block intact.
        audit.complete(0)
        sequence = (
            self.spark.table(self.operations.table)
            .filter(F.col("operation_id") == operation_id)
            .agg(F.max("sequence"))
            .first()[0]
            + 1
        )
        original = ExecutionContext(
            context.pipeline_name,
            "operation_finalization",
            environment=context.environment,
            run_id=result.run_id,
            batch_id=result.batch_id,
        )
        self.operations.record(
            operation_id,
            result.dataset_name,
            result.destination,
            original,
            sequence,
            "COMPLETE",
            {"recovery_run_id": context.run_id, "data_rewritten": False},
        )
        return self.inspect(operation_id)


def _limit(value):
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 1000:
        raise ValidationError("Inspection limit must be between one and 1000.")
