"""Validated aggregate vocabulary, with Spark SQL null semantics and no eval."""

from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.modeling.dimensions import validate_names
from lakehouse_framework.quality.rules import qcol


@dataclass(frozen=True)
class Aggregate:
    name: str
    function: str
    column: str | None = None

    def __post_init__(self):
        validate_names([self.name])
        if self.function not in {
            "count_rows",
            "count",
            "count_distinct",
            "sum",
            "avg",
            "min",
            "max",
        }:
            raise ConfigurationError("Unsupported aggregate function.")
        if (self.function == "count_rows") != (self.column is None):
            raise ConfigurationError("Only count_rows omits its source column.")
        if self.column is not None:
            validate_names([self.column])


def aggregate(frame, groups, metrics):
    from pyspark.sql import functions as F
    from pyspark.sql.types import NumericType

    validate_names(groups, allow_empty=True)
    if (
        not isinstance(metrics, (list, tuple))
        or not metrics
        or any(not isinstance(m, Aggregate) for m in metrics)
    ):
        raise ConfigurationError("Aggregation requires typed aggregate specifications.")
    validate_names([*groups, *[m.name for m in metrics]])
    if frame.isStreaming or not (set(groups) | {m.column for m in metrics if m.column}) <= set(
        frame.columns
    ):
        raise ConfigurationError("Aggregate input columns are missing or streaming.")
    expressions = []
    for metric in metrics:
        name, function, column = metric.name, metric.function, metric.column
        if function in {"sum", "avg"} and not isinstance(
            frame.schema[column].dataType, NumericType
        ):
            raise ConfigurationError("Numeric aggregates require explicitly typed numeric columns.")
        if function == "count_rows":
            expression = F.count(F.lit(1))
        elif function == "count_distinct":
            expression = F.count_distinct(qcol(column))
        else:
            expression = getattr(F, function)(qcol(column))
        expressions.append(expression.alias(name))
    return frame.groupBy(*[qcol(n) for n in groups]).agg(*expressions)
