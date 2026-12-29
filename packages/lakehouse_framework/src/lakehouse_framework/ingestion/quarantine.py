"""Spark-native JSON Lines isolation without persisting raw rejected payloads.

CSV and Parquet retain the existing strict reader. Quarantine requires an explicit
JSON struct schema and scalar JSON options. A physical line is one source record;
blank lines are rejected rather than silently skipped. No multiline JSON support.
"""

from dataclasses import dataclass
from datetime import datetime

from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError


@dataclass(frozen=True)
class QuarantineRecord:
    environment: str
    dataset_name: str
    file_id: str
    source_path: str
    run_id: str
    batch_id: str
    attempt_id: str
    reason_code: str
    safe_description: str
    rejected_at: datetime
    remediation_status: str = "PENDING"


QUARANTINE_SCHEMA = (
    "environment STRING, dataset_name STRING, file_id STRING, source_path STRING, "
    "run_id STRING, batch_id STRING, attempt_id STRING, reason_code STRING, "
    "safe_description STRING, rejected_at TIMESTAMP, remediation_status STRING"
)


def isolate_json_lines(spark, source, path: str, schema, *, required_fields=()):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    if source.format != "json" or schema is None:
        raise ConfigurationError(
            "Row quarantine supports JSON Lines with an explicit struct schema."
        )
    options = {k.casefold(): v for k, v in source.options.items()}
    if str(options.get("multiline", False)).lower() != "false":
        raise ConfigurationError("Quarantine does not support multiline JSON.")
    allowed = {
        "mode",
        "multiline",
        "dateformat",
        "timestampformat",
        "timezone",
        "allowunquotedfieldnames",
        "allowsinglequotes",
    }
    if set(options) - allowed:
        raise ConfigurationError("Unsupported quarantine JSON reader option.")
    if not isinstance(schema, StructType):
        # Reader.schema uses the same public Spark DDL parser without reading files.
        schema = (
            spark.range(0)
            .select(F.from_json(F.lit("{}"), schema).alias("record"))
            .schema["record"]
            .dataType
        )
    if not schema.fields or any(
        f.name.casefold().startswith("_lh_")
        or f.name.casefold() in {"_corrupt_record", "_metadata"}
        for f in schema
    ):
        raise ValidationError("Quarantine schema has empty or reserved fields.")
    if len({f.name.casefold() for f in schema}) != len(schema.fields):
        raise ValidationError("Quarantine schema has ambiguous fields.")
    if not isinstance(required_fields, (list, tuple)) or any(
        f not in schema.names for f in required_fields
    ):
        raise ConfigurationError("required_fields must name explicit schema fields.")
    parse_schema = StructType([*schema.fields, StructField("_corrupt_record", StringType(), True)])
    options.pop("multiline", None)
    options.update({"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"})
    parsed = spark.read.text(path).select(
        F.from_json("value", parse_schema, options).alias("record")
    )
    malformed = F.col("record").isNull() | F.col("record._corrupt_record").isNotNull()
    missing = F.lit(False)
    for name in required_fields:
        missing = missing | F.col("record.`" + name.replace("`", "``") + "`").isNull()
    reason = F.when(malformed, F.lit("MALFORMED_JSON")).when(
        missing, F.lit("REQUIRED_FIELD_MISSING")
    )
    return parsed.select(
        *[F.col("record.`" + f.name.replace("`", "``") + "`").alias(f.name) for f in schema],
        reason.alias("_lh_rejection_reason"),
    )


def quarantine_frame(rejected, attempt):
    from pyspark.sql import functions as F

    fields = {
        "environment": attempt.environment,
        "dataset_name": attempt.dataset_name,
        "file_id": attempt.identity.file_id,
        "source_path": attempt.identity.path,
        "run_id": attempt.run_id,
        "batch_id": attempt.batch_id,
        "attempt_id": attempt.attempt_id,
    }
    return rejected.select(
        *[F.lit(value).alias(key) for key, value in fields.items()],
        F.col("_lh_rejection_reason").alias("reason_code"),
        F.lit("Record could not satisfy the configured JSON parsing contract.").alias(
            "safe_description"
        ),
        F.current_timestamp().alias("rejected_at"),
        F.lit("PENDING").alias("remediation_status"),
    )
