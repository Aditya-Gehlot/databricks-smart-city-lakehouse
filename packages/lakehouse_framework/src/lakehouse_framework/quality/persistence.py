"""Idempotent quality evidence in dedicated Delta control tables."""

from dataclasses import asdict

from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.monitoring.delta import _DeltaTable
from lakehouse_framework.quality.engine import QualityResult
from lakehouse_framework.storage.merge import merge_frame

QUALITY_SCHEMA = (
    "evaluation_id STRING, run_id STRING, batch_id STRING, environment STRING, "
    "dataset_name STRING, "
    "evaluated_at TIMESTAMP, configuration_version STRING, configuration_hash STRING, "
    "total_records BIGINT, passed_records BIGINT, failed_records BIGINT, "
    "accepted_records BIGINT, "
    "quarantined_records BIGINT, warning_records BIGINT, held_records BIGINT, "
    "pass_percentage DOUBLE, status STRING"
)
RULE_SCHEMA = (
    "evaluation_id STRING, name STRING, type STRING, action STRING, total_records BIGINT, "
    "failed_records BIGINT, pass_percentage DOUBLE, threshold_breached BOOLEAN"
)


class DeltaQualityStore(_DeltaTable):
    schema = QUALITY_SCHEMA

    def __init__(self, spark, table, rule_table):
        super().__init__(spark, table)
        self.rules = _RuleTable(spark, rule_table)

    def setup(self):
        super().setup()
        self.rules.setup()

    def save(self, result):
        if not isinstance(result, QualityResult):
            raise ValidationError("Quality persistence requires a QualityResult.")
        # The enclosing operation intent makes a partial two-table commit actionable.
        metrics = self.spark.createDataFrame([asdict(result.metrics)], self.schema)
        merge_frame(self.spark, metrics, self.table_name, ["evaluation_id"])
        rows = [
            {"evaluation_id": result.metrics.evaluation_id, **asdict(v)}
            for v in result.rule_results
        ]
        if rows:
            merge_frame(
                self.spark,
                self.spark.createDataFrame(rows, RULE_SCHEMA),
                self.rules.table_name,
                ["evaluation_id", "name"],
            )


class _RuleTable(_DeltaTable):
    schema = RULE_SCHEMA
