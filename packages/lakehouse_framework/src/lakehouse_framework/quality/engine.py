"""Configuration-driven, row-preserving Spark quality evaluation without UDFs."""

import hashlib
import json
from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError, DataQualityError
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.quality.metrics import QualityMetrics, RuleResult
from lakehouse_framework.quality.models import QualityConfig
from lakehouse_framework.quality.registry import RuleRegistry
from lakehouse_framework.quality.rules import qcol


@dataclass(frozen=True)
class QualityResult:
    valid_records: object
    rejected_records: object
    annotated_records: object
    rule_results: tuple[RuleResult, ...]
    metrics: QualityMetrics

    def require_success(self):
        if self.metrics.status == "failed":
            raise DataQualityError(
                "Quality FAIL threshold was exceeded; destination writes are blocked."
            )


def _reasons(F, pairs):
    if not pairs:
        return F.array().cast("array<string>")
    return F.filter(
        F.array(*[F.when(flag, F.lit(name)) for flag, name in pairs]), lambda v: v.isNotNull()
    )


class QualityEngine:
    def __init__(self, registry=None):
        self.registry = RuleRegistry() if registry is None else registry

    def evaluate(
        self,
        dataframe,
        configuration: QualityConfig,
        context,
        dataset_name: str,
        *,
        references=None,
        evaluation_id=None,
    ):
        from pyspark.sql import functions as F

        if (
            not isinstance(configuration, QualityConfig)
            or not isinstance(dataset_name, str)
            or not dataset_name
        ):
            raise ConfigurationError(
                "Quality evaluation requires typed configuration and a dataset name."
            )
        if (
            dataframe.isStreaming
            or any(n.casefold().startswith("_dq_") for n in dataframe.columns)
            or len({n.casefold() for n in dataframe.columns}) != len(dataframe.columns)
        ):
            raise ConfigurationError(
                "Quality requires batch data with unique, unreserved column names."
            )
        configuration = QualityConfig.from_dict(configuration.to_dict())
        frame = dataframe
        try:
            for index, rule in enumerate(configuration.rules):
                frame, valid = self.registry.build(frame, rule, references or {})
                names = (rule.column,) if rule.column is not None else rule.columns
                if rule.type == "compare":
                    names = (*names, rule.parameters["other_column"])
                if rule.ignore_nulls and rule.type != "not_null":
                    for name in names:
                        valid = qcol(name).isNull() | valid
                frame = frame.withColumn(f"_dq_ok_{index}", F.coalesce(valid, F.lit(False)))
            failures = [(~qcol(f"_dq_ok_{i}"), r.name) for i, r in enumerate(configuration.rules)]
            warnings = [
                (flag, name)
                for (flag, name), rule in zip(failures, configuration.rules, strict=True)
                if rule.action == "warn"
            ]
            rejects = [
                (flag, name)
                for (flag, name), rule in zip(failures, configuration.rules, strict=True)
                if rule.action == "quarantine"
            ]
            empty = F.array().cast("array<string>")
            tf_errors = qcol("_tf_errors") if "_tf_errors" in frame.columns else empty
            tf_warnings = qcol("_tf_warnings") if "_tf_warnings" in frame.columns else empty
            fatal = qcol("_tf_fatal") if "_tf_fatal" in frame.columns else F.lit(False)
            frame = frame.withColumn(
                "_dq_failures",
                F.array_distinct(F.concat(_reasons(F, failures), tf_errors, tf_warnings)),
            )
            frame = frame.withColumn(
                "_dq_warning_rules", F.array_distinct(F.concat(_reasons(F, warnings), tf_warnings))
            )
            frame = frame.withColumn(
                "_dq_rejection_rules", F.array_distinct(F.concat(_reasons(F, rejects), tf_errors))
            )
            expressions = [
                F.count("*").alias("total"),
                F.sum(F.when(F.size(qcol("_dq_failures")) > 0, 1).otherwise(0)).alias("failed"),
                F.sum(F.when(F.size(qcol("_dq_warning_rules")) > 0, 1).otherwise(0)).alias(
                    "warnings"
                ),
                F.sum(F.when(F.size(qcol("_dq_rejection_rules")) > 0, 1).otherwise(0)).alias(
                    "rejected"
                ),
                F.sum(F.when(fatal, 1).otherwise(0)).alias("fatal"),
            ]
            expressions += [
                F.sum(F.when(~qcol(f"_dq_ok_{i}"), 1).otherwise(0)).alias(f"r{i}")
                for i in range(len(configuration.rules))
            ]
            values = frame.agg(*expressions).first().asDict()
        except ConfigurationError:
            raise
        except Exception:
            raise DataQualityError(
                "Quality rule evaluation failed; inspect secured Spark diagnostics."
            ) from None
        total = values["total"]
        results = []
        blocked = bool(values["fatal"])
        for index, rule in enumerate(configuration.rules):
            failed = values[f"r{index}"] or 0
            percentage = 100.0 * failed / total if total else 0.0
            breached = (rule.max_failures is not None and failed > rule.max_failures) or (
                rule.max_failure_percentage is not None and percentage > rule.max_failure_percentage
            )
            results.append(
                RuleResult(
                    rule.name, rule.type, rule.action, total, failed, 100.0 - percentage, breached
                )
            )
            blocked = blocked or (rule.action == "fail" and breached)
        failed, rejected, warning = (values[key] or 0 for key in ("failed", "rejected", "warnings"))
        status = "failed" if blocked else ("partial_success" if rejected else "success")
        payload = json.dumps(configuration.to_dict(), sort_keys=True, separators=(",", ":"))
        metrics = QualityMetrics(
            evaluation_id or generate_run_id(),
            context.run_id,
            context.batch_id,
            context.environment,
            dataset_name,
            utc_now(),
            configuration.version,
            hashlib.sha256(payload.encode()).hexdigest(),
            total,
            total - failed,
            failed,
            0 if blocked else total - rejected,
            rejected,
            warning,
            total - rejected if blocked else 0,
            100.0 * (total - failed) / total if total else 100.0,
            status,
        )
        internal = [n for n in frame.columns if n.startswith("_dq_ok_") or n.startswith("_dq_ref_")]
        frame = frame.drop(*internal)
        valid = frame.filter(F.size(qcol("_dq_rejection_rules")) == 0)
        if blocked:
            valid = valid.limit(0)
        return QualityResult(
            valid,
            frame.filter(F.size(qcol("_dq_rejection_rules")) > 0),
            frame,
            tuple(results),
            metrics,
        )
