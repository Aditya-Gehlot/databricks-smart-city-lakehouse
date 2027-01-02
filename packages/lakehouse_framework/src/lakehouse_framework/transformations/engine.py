"""Native Spark standardization and deterministic deduplication."""

from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError, DataQualityError
from lakehouse_framework.common.helpers import normalize_column_names
from lakehouse_framework.quality.rules import qcol
from lakehouse_framework.transformations.models import TransformationConfig


def business_columns(frame):
    return [n for n in frame.columns if not n.startswith(("_lh_", "_sl_", "_tf_", "_dq_"))]


@dataclass(frozen=True)
class DeduplicationResult:
    records: object
    duplicates: object


class TransformationEngine:
    def standardize(self, dataframe, configuration):
        from pyspark.sql import functions as F
        from pyspark.sql.types import StringType

        if not isinstance(configuration, TransformationConfig) or dataframe.isStreaming:
            raise ConfigurationError("Batch data and typed transformations are required.")
        configuration = TransformationConfig.from_dict(configuration.to_dict())
        if any(n.startswith(("_tf_", "_dq_")) for n in dataframe.columns):
            raise ConfigurationError("Input contains reserved transformation columns.")
        frame = dataframe.withColumn("_tf_errors", F.array().cast("array<string>"))
        frame = frame.withColumn("_tf_warnings", F.array().cast("array<string>"))
        frame = frame.withColumn("_tf_fatal", F.lit(False))
        try:
            for op in configuration.operations:
                p, kind = op.parameters, op.type
                referenced = [p["column"]] if "column" in p and kind != "derive" else []
                referenced += p.get("columns", [])
                if any(n not in frame.columns for n in referenced):
                    raise ConfigurationError("Transformation references a missing column.")
                if kind in {"rename", "normalize_columns"}:
                    mapping = p.get("mapping") or dict(
                        zip(
                            business_columns(frame),
                            normalize_column_names(business_columns(frame)),
                            strict=True,
                        )
                    )
                    if any(n not in business_columns(frame) for n in mapping):
                        raise ConfigurationError("Rename source does not exist.")
                    output = [mapping.get(n, n) for n in frame.columns]
                    if len({n.casefold() for n in output}) != len(output):
                        raise ConfigurationError("Transformation creates duplicate column names.")
                    frame = frame.select(*[qcol(n).alias(mapping.get(n, n)) for n in frame.columns])
                elif kind in {"select", "exclude"}:
                    keep = (
                        p["columns"]
                        if kind == "select"
                        else [n for n in business_columns(frame) if n not in p["columns"]]
                    )
                    metadata = [n for n in frame.columns if n not in business_columns(frame)]
                    frame = frame.select(*[qcol(n) for n in keep + metadata])
                elif kind == "derive":
                    args = [qcol(n) for n in p["columns"]]
                    factories = {
                        "add": lambda args=args: args[0] + args[1],
                        "subtract": lambda args=args: args[0] - args[1],
                        "multiply": lambda args=args: args[0] * args[1],
                        "divide": lambda args=args: F.try_divide(args[0], args[1]),
                        "concat": lambda args=args: F.concat(*args),
                        "coalesce": lambda args=args: F.coalesce(*args),
                        "year": lambda args=args: F.year(args[0]),
                        "month": lambda args=args: F.month(args[0]),
                    }
                    if p["column"] in frame.columns:
                        raise ConfigurationError("Derivation cannot overwrite an existing column.")
                    frame = frame.withColumn(p["column"], factories[p["operation"]]())
                else:
                    name, value = p["column"], qcol(p["column"])
                    if kind in {"trim", "case", "null_values", "date", "timestamp"}:
                        if not isinstance(frame.schema[name].dataType, StringType):
                            raise ConfigurationError("String standardization requires string data.")
                    if kind == "cast":
                        converted = value.try_cast(p["data_type"])
                    elif kind in {"date", "timestamp"}:
                        converted = F.try_to_timestamp(value, F.lit(p["format"]))
                        if kind == "date":
                            converted = converted.cast("date")
                    elif kind == "trim":
                        converted = F.trim(value)
                    elif kind == "case":
                        converted = F.upper(value) if p["case"] == "upper" else F.lower(value)
                    else:
                        converted = F.when(value.isin(p["values"]), F.lit(None)).otherwise(value)
                    if kind in {"cast", "date", "timestamp"}:
                        invalid = value.isNotNull() & converted.isNull()
                        action = p.get("invalid_action", "quarantine")
                        target = "_tf_warnings" if action == "null_warn" else "_tf_errors"
                        frame = frame.withColumn(
                            target,
                            F.when(
                                invalid, F.array_union(qcol(target), F.array(F.lit(op.name)))
                            ).otherwise(qcol(target)),
                        )
                        if action == "fail":
                            frame = frame.withColumn("_tf_fatal", qcol("_tf_fatal") | invalid)
                    frame = frame.withColumn(name, converted)
            _ = frame.schema
            return frame
        except ConfigurationError:
            raise
        except Exception:
            raise DataQualityError(
                "Transformation failed; inspect secured Spark diagnostics."
            ) from None

    def deduplicate(self, dataframe, configuration):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        if not configuration.keys:
            return DeduplicationResult(dataframe, dataframe.limit(0))
        if any(n not in dataframe.columns for n in (*configuration.keys, *configuration.order_by)):
            raise ConfigurationError("Deduplication references a missing column.")
        digest = F.sha2(F.to_json(F.struct(*[qcol(n) for n in sorted(dataframe.columns)])), 256)
        window = Window.partitionBy(*[qcol(n) for n in configuration.keys]).orderBy(
            *[qcol(n).desc_nulls_last() for n in configuration.order_by], digest.desc()
        )
        ranked = dataframe.withColumn("_tf_rank", F.row_number().over(window))
        return DeduplicationResult(
            ranked.filter("_tf_rank = 1").drop("_tf_rank"),
            ranked.filter("_tf_rank > 1").drop("_tf_rank"),
        )
