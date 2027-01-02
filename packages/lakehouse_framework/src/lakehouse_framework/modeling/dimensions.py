"""Explicit business-grain dimensions and stable content-derived surrogate keys."""

from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError
from lakehouse_framework.quality.rules import qcol


def validate_names(names, *, allow_empty=False):
    if (
        not isinstance(names, (list, tuple))
        or (not names and not allow_empty)
        or any(not isinstance(n, str) or not n for n in names)
        or len({n.casefold() for n in names}) != len(names)
    ):
        raise ConfigurationError("Model fields must be unique nonempty column names.")


def validate_grain(frame, keys):
    from pyspark.sql import functions as F

    validate_names(keys)
    if frame.isStreaming or not set(keys) <= set(frame.columns):
        raise ConfigurationError("Model grain requires batch input and existing columns.")
    validate_names(frame.columns)
    nulls = F.lit(False)
    for key in keys:
        nulls = nulls | qcol(key).isNull()
    if frame.filter(nulls).limit(1).count():
        raise ValidationError("Model grain contains null identities.")
    count_alias = "__model_count"
    while count_alias.casefold() in {k.casefold() for k in keys}:
        count_alias += "_"
    if (
        frame.groupBy(*keys)
        .agg(F.count(F.lit(1)).alias(count_alias))
        .filter(qcol(count_alias) > 1)
        .limit(1)
        .count()
    ):
        raise ValidationError("Model grain contains duplicate identities.")


def dimension(frame, keys, attributes=(), *, surrogate_key="dimension_key"):
    from pyspark.sql import functions as F

    names = [*keys, *attributes]
    validate_names(names)
    validate_names([*names, surrogate_key])
    if not set(names) <= set(frame.columns):
        raise ConfigurationError("Dimension columns are missing.")
    selected = frame.select(*[qcol(n) for n in names]).distinct()
    validate_grain(selected, keys)
    return selected.withColumn(
        surrogate_key,
        F.sha2(F.to_json(F.struct(*[qcol(n) for n in keys]), {"ignoreNullFields": "false"}), 256),
    )
