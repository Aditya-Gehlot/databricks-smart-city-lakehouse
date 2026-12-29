"""Strict-schema single-writer Delta MERGE using generated, quoted SQL only."""

from lakehouse_framework.common.exceptions import StorageError, ValidationError
from lakehouse_framework.common.helpers import generate_run_id
from lakehouse_framework.monitoring.delta import _quoted_table
from lakehouse_framework.quality.rules import qcol


def quoted(name):
    return "`" + name.replace("`", "``") + "`"


def merge_frame(spark, frame, table, keys, *, newer=None):
    """Insert-only by default; caller supplies a trusted generated update predicate.

    Requires an externally serialized writer. Never deletes, overwrites or evolves.
    ``newer`` is an internal implementation argument, never configuration input.
    """
    from pyspark.sql import functions as F

    destination = _quoted_table(table)
    if not keys or any(n not in frame.columns for n in keys):
        raise ValidationError("MERGE requires existing identity columns.")
    if len({n.casefold() for n in frame.columns}) != len(frame.columns):
        raise ValidationError("MERGE requires unique column names.")
    if frame.filter(F.expr(" OR ".join(f"{quoted(n)} IS NULL" for n in keys))).limit(1).count():
        raise ValidationError("MERGE identity cannot contain nulls.")
    if frame.groupBy(*[qcol(n) for n in keys]).count().filter("count > 1").limit(1).count():
        raise ValidationError("MERGE source contains duplicate identities.")
    view = "lh_merge_" + generate_run_id().replace("-", "")
    try:
        if not spark.catalog.tableExists(table):
            frame.limit(0).write.format("delta").mode("error").saveAsTable(table)
        actual = spark.table(table).schema
        if [(v.name, v.dataType) for v in actual] != [(v.name, v.dataType) for v in frame.schema]:
            raise ValidationError("MERGE destination schema is incompatible.")
        if spark.table(table).groupBy(*keys).count().filter("count > 1").limit(1).count():
            raise ValidationError("MERGE destination contains duplicate identities.")
        frame.createTempView(view)
        condition = " AND ".join(f"t.{quoted(n)} = s.{quoted(n)}" for n in keys)
        update = f"WHEN MATCHED AND ({newer}) THEN UPDATE SET * " if newer else ""
        spark.sql(
            f"MERGE INTO {destination} t USING {quoted(view)} s ON {condition} "
            f"{update}WHEN NOT MATCHED THEN INSERT *"
        )
    except ValidationError:
        raise
    except Exception:
        raise StorageError("Delta MERGE failed; reconciliation is required before retry.") from None
    finally:
        spark.catalog.dropTempView(view)
