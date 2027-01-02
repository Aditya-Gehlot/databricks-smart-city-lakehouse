"""Native Spark SCD plans and single-table Delta MERGEs for serialized writers.

Type 2 intervals are [effective_start, effective_end), with a null open end.
Previously observed events can be replayed. A conflicting retroactive event is
rejected before writing; this engine does not rewrite historical intervals.
"""

from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError
from lakehouse_framework.quality.rules import qcol
from lakehouse_framework.storage.merge import merge_frame, quoted

RESERVED = {"effective_start", "effective_end", "is_current"}


@dataclass(frozen=True)
class SCDConfig:
    keys: tuple
    attributes: tuple
    event_time: str

    def __post_init__(self):
        for name in ("keys", "attributes"):
            values = getattr(self, name)
            if (
                not isinstance(values, (tuple, list))
                or not values
                or any(
                    not isinstance(n, str)
                    or not n
                    or n.casefold().startswith("_scd_")
                    or n.casefold() in RESERVED
                    for n in values
                )
                or len({n.casefold() for n in values}) != len(values)
            ):
                raise ConfigurationError("SCD keys and attributes must be nonempty unique names.")
            object.__setattr__(self, name, tuple(values))
        if (
            {n.casefold() for n in self.keys} & {n.casefold() for n in self.attributes}
            or not isinstance(self.event_time, str)
            or not self.event_time
            or self.event_time in (*self.keys, *self.attributes)
            or self.event_time.startswith("_scd_")
        ):
            raise ConfigurationError("SCD fields must have distinct roles.")


def _hash(columns):
    from pyspark.sql import functions as F

    return F.sha2(
        F.to_json(F.struct(*[qcol(n) for n in columns]), {"ignoreNullFields": "false"}), 256
    )


def _events(frame, cfg):
    from pyspark.sql import functions as F
    from pyspark.sql.types import TimestampType

    required = [*cfg.keys, *cfg.attributes, cfg.event_time]
    if frame.isStreaming or not set(required) <= set(frame.columns):
        raise ConfigurationError("SCD requires batch input with every configured field.")
    if not isinstance(frame.schema[cfg.event_time].dataType, TimestampType):
        raise ConfigurationError("SCD event_time must already have a Spark timestamp type.")
    frame = frame.select(*[qcol(n) for n in required])
    missing = qcol(cfg.event_time).isNull()
    for key in cfg.keys:
        missing = missing | qcol(key).isNull()
    if frame.filter(missing).limit(1).count():
        raise ValidationError("SCD business keys and event ordering cannot contain nulls.")
    frame = frame.withColumn("_scd_attribute_hash", _hash(cfg.attributes))
    conflict = (
        frame.groupBy(*cfg.keys, cfg.event_time)
        .agg(F.countDistinct("_scd_attribute_hash").alias("versions"))
        .filter("versions > 1")
    )
    if conflict.limit(1).count():
        raise ValidationError("SCD source has conflicting attributes at the same event time.")
    return frame.dropDuplicates([*cfg.keys, cfg.event_time])


def scd1_plan(frame, cfg):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    events = _events(frame, cfg)
    return (
        events.withColumn(
            "_scd_rank",
            F.row_number().over(Window.partitionBy(*cfg.keys).orderBy(qcol(cfg.event_time).desc())),
        )
        .filter("_scd_rank = 1")
        .drop("_scd_rank")
        .withColumn("_scd_surrogate_id", _hash(cfg.keys))
    )


def validate_history(frame, keys):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if "_scd_observed_through" not in frame.columns:
        raise ValidationError("SCD history requires an observation watermark; migrate explicitly.")
    bad = qcol("effective_start").isNull() | qcol("is_current").isNull()
    bad = (
        bad
        | qcol("_scd_observed_through").isNull()
        | (qcol("_scd_observed_through") < qcol("effective_start"))
    )
    for key in keys:
        bad = bad | qcol(key).isNull()
    bad = bad | (qcol("effective_end").isNull() != qcol("is_current"))
    bad = bad | (qcol("effective_end") <= qcol("effective_start"))
    if frame.filter(bad).limit(1).count():
        raise ValidationError("SCD history has invalid keys, intervals or current flags.")
    window = Window.partitionBy(*keys).orderBy("effective_start")
    ordered = frame.withColumn("_scd_next", F.lead("effective_start").over(window))
    overlap = ordered.filter(
        qcol("_scd_next").isNotNull()
        & (qcol("effective_end").isNull() | (qcol("effective_end") > qcol("_scd_next")))
    )
    current = frame.groupBy(*keys).agg(
        F.sum(qcol("is_current").cast("int")).alias("_scd_current_count")
    )
    if overlap.limit(1).count() or current.filter("_scd_current_count != 1").limit(1).count():
        raise ValidationError("SCD history overlaps or lacks exactly one current row per key.")


def scd2_plan(frame, cfg, existing=None):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    events = _events(frame, cfg).withColumnRenamed(cfg.event_time, "effective_start")
    events = events.withColumn(
        "_scd_observed_through", F.max("effective_start").over(Window.partitionBy(*cfg.keys))
    )
    cols = [
        *cfg.keys,
        *cfg.attributes,
        "effective_start",
        "_scd_attribute_hash",
        "_scd_observed_through",
    ]
    if existing is not None:
        validate_history(existing, cfg.keys)
        # An old event is a replay only if its attributes match the existing
        # historical interval. Unobserved retroactive changes remain rejected.
        current_times = existing.filter("is_current").select(
            *cfg.keys, qcol("_scd_observed_through").alias("_scd_current_start")
        )
        older = (
            events.join(current_times, list(cfg.keys), "inner")
            .filter(qcol("effective_start") <= qcol("_scd_current_start"))
            .drop("_scd_current_start")
        )
        join = F.lit(True)
        for key in cfg.keys:
            join = join & (F.col("s." + quoted(key)) == F.col("h." + quoted(key)))
        join = (
            join
            & (F.col("s.effective_start") >= F.col("h.effective_start"))
            & (
                F.col("h.effective_end").isNull()
                | (F.col("s.effective_start") < F.col("h.effective_end"))
            )
        )
        matched = older.alias("s").join(existing.alias("h"), join, "left")
        if (
            matched.filter(
                F.col("h._scd_attribute_hash").isNull()
                | (F.col("h._scd_attribute_hash") != F.col("s._scd_attribute_hash"))
            )
            .limit(1)
            .count()
        ):
            raise ValidationError(
                "Retroactive SCD Type 2 changes are unsupported; history preserved."
            )
        remaining = events.join(
            older.select(*cfg.keys, "effective_start"), [*cfg.keys, "effective_start"], "left_anti"
        )
        seeds = (
            existing.filter("is_current")
            .join(remaining.select(*cfg.keys).distinct(), list(cfg.keys), "inner")
            .select(*cols)
        )
        events = remaining.select(*cols).unionByName(seeds)
    events = events.withColumn(
        "_scd_observed_through", F.max("_scd_observed_through").over(Window.partitionBy(*cfg.keys))
    )
    window = Window.partitionBy(*cfg.keys).orderBy("effective_start")
    changes = (
        events.withColumn("_scd_previous", F.lag("_scd_attribute_hash").over(window))
        .filter(
            qcol("_scd_previous").isNull() | (qcol("_scd_previous") != qcol("_scd_attribute_hash"))
        )
        .drop("_scd_previous")
    )
    changes = changes.withColumn("effective_end", F.lead("effective_start").over(window))
    changes = changes.withColumn("is_current", qcol("effective_end").isNull())
    # UTC microseconds keep identity independent of Spark session display timezone.
    changes = changes.withColumn("_scd_epoch", F.unix_micros(qcol("effective_start")))
    changes = changes.withColumn("_scd_surrogate_id", _hash([*cfg.keys, "_scd_epoch"])).drop(
        "_scd_epoch"
    )
    return changes.select(
        *cfg.keys,
        *cfg.attributes,
        "_scd_attribute_hash",
        "_scd_surrogate_id",
        "effective_start",
        "effective_end",
        "is_current",
        "_scd_observed_through",
    )


class SCDEngine:
    def __init__(self, spark):
        self.spark = spark

    def type1(self, frame, table, configuration):
        from pyspark.sql import functions as F

        cfg = configuration
        plan = scd1_plan(frame, cfg)
        if self.spark.catalog.tableExists(table):
            observed = plan.alias("s").join(self.spark.table(table).alias("t"), list(cfg.keys))
            if (
                observed.filter(
                    (F.col("s." + quoted(cfg.event_time)) == F.col("t." + quoted(cfg.event_time)))
                    & (F.col("s._scd_attribute_hash") != F.col("t._scd_attribute_hash"))
                )
                .limit(1)
                .count()
            ):
                raise ValidationError("SCD Type 1 has conflicting persisted event ordering.")
        # A later unchanged observation must retain its watermark so an older
        # conflicting event cannot overwrite the known current state on restart.
        newer = f"s.{quoted(cfg.event_time)} > t.{quoted(cfg.event_time)}"
        merge_frame(self.spark, plan, table, cfg.keys, newer=newer)
        return self.spark.table(table)

    def type2(self, frame, table, configuration):
        existing = self.spark.table(table) if self.spark.catalog.tableExists(table) else None
        plan = scd2_plan(frame, configuration, existing)
        merge_frame(
            self.spark,
            plan,
            table,
            ["_scd_surrogate_id"],
            newer=(
                "NOT (s.effective_end <=> t.effective_end) OR s.is_current != t.is_current "
                "OR s._scd_observed_through > t._scd_observed_through"
            ),
        )
        result = self.spark.table(table)
        validate_history(result, configuration.keys)
        return result
