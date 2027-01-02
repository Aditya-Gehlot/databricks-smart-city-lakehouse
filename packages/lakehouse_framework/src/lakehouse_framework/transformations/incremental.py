"""Completed-Bronze-attempt consumption, with durable per-consumer checkpoints.

This is batch consumption, not CDC. Bronze must be append-only and all writes
serialized externally. Payload evaluation is limited to unconsumed completed
attempts; discovery still reads distinct attempt metadata from Bronze and ledger.
"""

import hashlib
import json

from lakehouse_framework.common.exceptions import ConfigurationError, StorageError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.monitoring.delta import _DeltaTable
from lakehouse_framework.quality.rules import qcol


def completed_operation(phases):
    """A closed quality failure is not a successful consumed batch."""
    return (
        bool(phases)
        and phases[-1]["phase"] == "COMPLETE"
        and {"SILVER", "AUDIT"} <= {p["phase"] for p in phases}
        and not any("failure_type" in json.loads(p["evidence_json"]) for p in phases)
    )


class DeltaSilverCheckpoints(_DeltaTable):
    schema = (
        "event_id STRING, checkpoint_id STRING, consumer STRING, destination STRING, "
        "source_table STRING, attempt_id STRING, operation_id STRING, policy_hash STRING, "
        "run_id STRING, batch_id STRING, sequence BIGINT, status STRING, recorded_at TIMESTAMP"
    )

    def latest(self, checkpoint_id):
        from pyspark.sql import functions as F

        rows = (
            self.spark.table(self.table)
            .filter(F.col("checkpoint_id") == checkpoint_id)
            .orderBy(F.col("sequence").desc())
            .limit(1)
            .collect()
        )
        return rows[0].asDict() if rows else None

    def record(self, values, context, sequence, status):
        self._append(
            [
                dict(
                    values,
                    event_id=generate_run_id(),
                    run_id=context.run_id,
                    batch_id=context.batch_id,
                    sequence=sequence,
                    status=status,
                    recorded_at=utc_now(),
                )
            ]
        )


class IncrementalSilver:
    def __init__(self, pipeline, *, tracker, checkpoints):
        self.pipeline, self.spark = pipeline, pipeline.spark
        self.tracker, self.checkpoints = tracker, checkpoints

    def run(self, configuration, context, *, bronze_dataset, max_attempts=100):
        if (
            configuration.source.type != "table"
            or not isinstance(bronze_dataset, str)
            or not bronze_dataset
            or type(max_attempts) is not int
            or not 1 <= max_attempts <= 1000
            or context.environment != configuration.environment.name
        ):
            raise ConfigurationError(
                "Incremental Silver requires a table and bounded attempt selection."
            )
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        source = configuration.source.table
        bronze = self.spark.table(source)
        if "_lh_attempt_id" not in bronze.columns:
            raise ConfigurationError("Incremental Silver requires tracked Bronze attempt lineage.")
        history = self.spark.table(self.tracker.table).filter(
            (F.col("dataset_name") == bronze_dataset)
            & (F.col("environment") == context.environment)
        )
        latest = (
            history.withColumn(
                "_rank",
                F.row_number().over(
                    Window.partitionBy("attempt_id").orderBy(F.col("event_sequence").desc())
                ),
            )
            .filter("_rank = 1 AND status = 'SUCCEEDED'")
            .filter(F.get_json_object("payload_json", "$.phase") == "COMPLETE")
            .filter(F.get_json_object("payload_json", "$.destination") == source)
            .select("attempt_id")
        )
        policy_hash = hashlib.sha256(
            json.dumps(configuration.to_dict(), sort_keys=True).encode()
        ).hexdigest()
        done = (
            self.spark.table(self.checkpoints.table)
            .filter(
                (F.col("consumer") == configuration.name)
                & (F.col("destination") == configuration.destination.table)
                & (F.col("source_table") == source)
                & (F.col("policy_hash") == policy_hash)
                & (F.col("status") == "COMPLETE")
            )
            .select("attempt_id")
            .distinct()
        )
        pending = (
            bronze.groupBy("_lh_attempt_id")
            .agg(F.min("_lh_ingested_at").alias("first_seen"))
            .join(latest, qcol("_lh_attempt_id") == qcol("attempt_id"), "inner")
            .select("attempt_id", "first_seen")
            .join(done, "attempt_id", "left_anti")
            .orderBy("first_seen", "attempt_id")
            .limit(max_attempts + 1)
            .collect()
        )
        results = []
        for item in pending[:max_attempts]:
            attempt = item["attempt_id"]
            checkpoint_id = hashlib.sha256(
                json.dumps(
                    [
                        configuration.name,
                        configuration.destination.table,
                        source,
                        attempt,
                        policy_hash,
                    ]
                ).encode()
            ).hexdigest()
            values = dict(
                checkpoint_id=checkpoint_id,
                consumer=configuration.name,
                destination=configuration.destination.table,
                source_table=source,
                attempt_id=attempt,
                operation_id="silver_" + checkpoint_id,
                policy_hash=policy_hash,
            )
            old = self.checkpoints.latest(checkpoint_id)
            if old is None:
                self.checkpoints.record(values, context, 0, "PENDING")
            operation_id = values["operation_id"]
            journal = (
                self.spark.table(self.pipeline.operation_store.table)
                .filter(F.col("operation_id") == operation_id)
                .orderBy("sequence")
                .limit(1000)
                .collect()
            )
            recovered = bool(journal)
            if recovered:
                if not completed_operation(journal):
                    raise StorageError(
                        "Pending Silver checkpoint has an unresolved or failed operation."
                    )
            else:
                self.pipeline.run(
                    configuration,
                    context,
                    dataframe=bronze.filter(qcol("_lh_attempt_id") == attempt),
                    operation_id=operation_id,
                    suppress_unchanged=True,
                )
            # Only after the original operation has durably completed every output.
            self.checkpoints.record(values, context, 1, "COMPLETE")
            results.append(
                {
                    "attempt_id": attempt,
                    "operation_id": operation_id,
                    "checkpoint_recovered": recovered,
                }
            )
        return {
            "attempts": results,
            "consumed_attempts": len(results),
            "more_pending": len(pending) > max_attempts,
            "strategy": "completed_bronze_attempts",
        }
