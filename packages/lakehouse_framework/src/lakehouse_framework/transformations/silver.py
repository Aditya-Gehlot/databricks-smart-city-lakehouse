"""Generic quality-gated Silver MERGE with durable, serialized operation intents."""

import hashlib
import json
from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError, StorageError
from lakehouse_framework.common.helpers import generate_run_id
from lakehouse_framework.monitoring.audit import AuditExecution
from lakehouse_framework.quality import QualityEngine
from lakehouse_framework.quality.rules import qcol
from lakehouse_framework.storage.merge import merge_frame, quoted
from lakehouse_framework.transformations.engine import TransformationEngine, business_columns
from lakehouse_framework.transformations.models import TransformationConfig


@dataclass(frozen=True)
class SilverResult:
    operation_id: str
    total_records: int
    accepted_records: int
    rejected_records: int
    duplicate_records: int
    selected_records: int
    destination_records: int
    quality: object


class SilverPipeline:
    """Incremental destination semantics over a complete bounded Bronze snapshot.

    External orchestration MUST serialize every writer for the destination. A
    partial control/data write blocks further executions pending reconciliation.
    No high-watermark, distributed lock or cross-table transaction is implied.
    """

    def __init__(self, spark, *, quality_store, quarantine_store, operation_store, audit_sink):
        self.spark, self.quality_store, self.quarantine_store = (
            spark,
            quality_store,
            quarantine_store,
        )
        self.operation_store, self.audit_sink = operation_store, audit_sink

    def run(
        self,
        configuration,
        context,
        *,
        dataframe=None,
        canonical=False,
        correction_revision=0,
        operation_id=None,
        suppress_unchanged=False,
    ):
        if (
            configuration.environment.name != context.environment
            or not configuration.execution.enabled
            or configuration.destination.write_mode != "merge"
            or configuration.destination.options
            or configuration.quality is None
            or configuration.transformations is None
        ):
            raise ConfigurationError(
                "Silver requires enabled matching-environment quality, transformations and MERGE."
            )
        policy = configuration.execution.parameters.get("silver", {})
        if not isinstance(policy, dict) or set(policy) != {"policy_version", "payload_columns"}:
            raise ConfigurationError("Silver policy requires version and explicit payload columns.")
        version = policy["policy_version"]
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            raise ConfigurationError("Silver policy version must be a positive integer.")
        payload_columns = policy["payload_columns"]
        if (
            not isinstance(payload_columns, list)
            or not payload_columns
            or any(not isinstance(n, str) for n in payload_columns)
            or len(set(payload_columns)) != len(payload_columns)
        ):
            raise ConfigurationError(
                "Silver payload columns must be a unique non-empty string list."
            )
        tf = configuration.transformations
        if not tf.keys or not tf.order_by:
            raise ConfigurationError("Silver requires explicit keys and deterministic ordering.")
        if (
            isinstance(correction_revision, bool)
            or not isinstance(correction_revision, int)
            or correction_revision < 0
        ):
            raise ConfigurationError("Correction revision must be non-negative.")
        from pyspark.sql import functions as F

        destination, dataset = configuration.destination.table, configuration.name
        operation_id = operation_id or generate_run_id()
        self.operation_store.assert_available(dataset, destination)
        self.operation_store.assert_new(operation_id)
        audit = AuditExecution(context, dataset, self.audit_sink)
        audit.start()
        sequence, intent_written = 0, False

        def record(phase, evidence=None):
            nonlocal sequence
            self.operation_store.record(
                operation_id, dataset, destination, context, sequence, phase, evidence
            )
            sequence += 1

        try:
            if dataframe is None:
                if configuration.source.type != "table":
                    raise ConfigurationError("Silver requires a registered table source.")
                dataframe = self.spark.table(configuration.source.table)
            required = {"_lh_run_id", "_lh_batch_id", "_lh_source_file", "_lh_ingested_at"}
            if not required <= set(dataframe.columns) or dataframe.isStreaming:
                raise ConfigurationError(
                    "Silver requires batch input with original ingestion lineage."
                )
            incomplete = F.lit(False)
            for name in required:
                incomplete = incomplete | qcol(name).isNull()
            if dataframe.filter(incomplete).limit(1).count():
                raise ConfigurationError(
                    "Silver input contains incomplete original ingestion lineage."
                )
            if not canonical and any(
                n.startswith(("_sl_", "_tf_", "_dq_")) for n in dataframe.columns
            ):
                raise ConfigurationError("Bronze input contains reserved Silver metadata.")
            # Stable identity is assigned before conversion, retaining malformed input identity.
            if "_sl_input_id" not in dataframe.columns:
                identity = sorted(n for n in dataframe.columns if n != "_lh_ingested_at")
                dataframe = dataframe.withColumn(
                    "_sl_input_id",
                    F.sha2(
                        F.to_json(
                            F.struct(*[qcol(n) for n in identity]), {"ignoreNullFields": "false"}
                        ),
                        256,
                    ),
                )
            transformer = TransformationEngine()
            standard = dataframe if canonical else transformer.standardize(dataframe, tf)
            if (
                not isinstance(payload_columns, list)
                or not payload_columns
                or set(payload_columns) != set(business_columns(standard))
            ):
                raise ConfigurationError(
                    "Silver payload allowlist must match canonical business fields."
                )
            result = QualityEngine().evaluate(
                standard, configuration.quality, context, dataset, evaluation_id=operation_id
            )
            record(
                "INTENT",
                {
                    "total": result.metrics.total_records,
                    "rejected": result.metrics.quarantined_records,
                    "configuration_hash": result.metrics.configuration_hash,
                },
            )
            intent_written = True
            self.quality_store.save(result)
            record("METRICS")
            if result.metrics.status == "failed":
                result.require_success()
            self.quarantine_store.capture(
                result.rejected_records, context, dataset, payload_columns, destination=destination
            )
            record("QUARANTINE", {"records": result.metrics.quarantined_records})
            # Always order by original ingestion time before configured business tie-breakers.
            dedup_cfg = TransformationConfig(
                keys=tf.keys, order_by=tuple(dict.fromkeys(("_lh_ingested_at", *tf.order_by)))
            )
            dedup = transformer.deduplicate(result.valid_records, dedup_cfg)
            selected = dedup.records
            count, duplicates = selected.count(), dedup.duplicates.count()
            canonical_fields = [qcol(n) for n in payload_columns]
            policy_hash = hashlib.sha256(
                json.dumps(
                    {
                        "quality": configuration.quality.to_dict(),
                        "transformations": tf.to_dict(),
                        "silver": policy,
                    },
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            existing = self.spark.catalog.tableExists(destination)
            if (
                existing
                and self.spark.table(destination)
                .filter(
                    (F.col("_sl_policy_version") == version)
                    & (F.col("_sl_policy_hash") != policy_hash)
                )
                .limit(1)
                .count()
            ):
                raise ConfigurationError("Changed Silver rules require a new policy version.")
            metadata = {
                "_lh_run_id": "string",
                "_lh_batch_id": "string",
                "_lh_dataset": "string",
                "_lh_source_file": "string",
                "_lh_source_size": "bigint",
                "_lh_source_modified_at": "timestamp",
                "_lh_attempt_id": "string",
                "_lh_ingested_at": "timestamp",
            }
            selected = selected.select(
                *canonical_fields,
                *[
                    (qcol(n) if n in selected.columns else F.lit(None)).cast(kind).alias(n)
                    for n, kind in metadata.items()
                ],
                qcol("_sl_input_id"),
            )
            selected = selected.withColumn("_sl_policy_version", F.lit(version).cast("bigint"))
            selected = selected.withColumn(
                "_sl_correction_revision", F.lit(correction_revision).cast("bigint")
            )
            selected = selected.withColumn("_sl_policy_hash", F.lit(policy_hash))
            selected = selected.withColumn(
                "_sl_record_version",
                F.sha2(
                    F.to_json(
                        F.struct(*[qcol(n) for n in selected.columns]),
                        {"ignoreNullFields": "false"},
                    ),
                    256,
                ),
            )
            selected = selected.withColumn("_sl_operation_id", F.lit(operation_id))
            ordering = (
                "_lh_ingested_at",
                "_sl_policy_version",
                "_sl_correction_revision",
                "_sl_record_version",
            )
            left = "struct(" + ",".join("s." + quoted(n) for n in ordering) + ")"
            right = "struct(" + ",".join("t." + quoted(n) for n in ordering) + ")"
            newer = f"{left} > {right}"
            if suppress_unchanged:
                equal = " AND ".join(f"s.{quoted(n)} <=> t.{quoted(n)}" for n in canonical_fields)
                # Retain original lineage for unchanged business payloads. A policy
                # upgrade or an explicit correction must still apply its metadata.
                newer += (
                    f" AND (NOT ({equal}) OR s._sl_policy_version > t._sl_policy_version"
                    " OR s._sl_correction_revision > t._sl_correction_revision)"
                )
            merge_frame(self.spark, selected, destination, tf.keys, newer=newer)
            # Full selected identity/version reconciliation, never whole-table count equality.
            actual = self.spark.table(destination)
            wanted = selected.select(*tf.keys, "_sl_record_version").alias("s")
            joined = wanted.join(actual.alias("t"), list(tf.keys), "left")
            missing = joined.filter(F.col("t._sl_record_version").isNull()).limit(1).count()
            if missing:
                raise StorageError("Silver identity reconciliation failed.")
            # Replay must apply this exact correction, not merely find the same business key.
            if (
                canonical
                and joined.filter(F.col("s._sl_record_version") != F.col("t._sl_record_version"))
                .limit(1)
                .count()
            ):
                raise StorageError(
                    "Correction was superseded; explicit reconciliation is required."
                )
            record("SILVER", {"selected": count, "duplicates": duplicates})
            audit.complete(
                result.metrics.total_records, rejected_records=result.metrics.quarantined_records
            )
            record("AUDIT")
            record("COMPLETE")
            return SilverResult(
                operation_id,
                result.metrics.total_records,
                result.metrics.accepted_records,
                result.metrics.quarantined_records,
                duplicates,
                count,
                actual.count(),
                result,
            )
        except Exception as error:
            # A quality FAIL before quarantine/Silver has a known closed outcome.
            from lakehouse_framework.common.exceptions import DataQualityError

            closed_quality_failure = (
                isinstance(error, DataQualityError)
                and "result" in locals()
                and result.metrics.status == "failed"
            )
            try:
                audit.fail(error)
                if intent_written:
                    record(
                        "COMPLETE" if closed_quality_failure else "RECONCILIATION_REQUIRED",
                        {"failure_type": type(error).__name__, "last_sequence": sequence},
                    )
            except Exception:
                # The last durable nonterminal phase still blocks the next writer.
                pass
            raise
