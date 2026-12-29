"""Bounded Spark aggregate profiling; at most one optional duplicate-count action."""

import math
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any

from lakehouse_framework.common.exceptions import DataQualityError, ValidationError
from lakehouse_framework.common.helpers import to_json_serializable, utc_now
from lakehouse_framework.common.validators import validate_positive_integer


@dataclass(frozen=True)
class ProfileOptions:
    distinct: str = "approximate"
    min_max: bool = True
    numeric_summary: bool = True
    duplicates: bool = False
    columns: tuple[str, ...] | None = None
    max_columns: int = 200
    approximate_rsd: float = 0.05

    def __post_init__(self) -> None:
        if self.distinct not in {"none", "approximate", "exact"}:
            raise ValidationError("Distinct mode must be none, approximate or exact.")
        for value in (self.min_max, self.numeric_summary, self.duplicates):
            if not isinstance(value, bool):
                raise ValidationError("Profiling flags must be booleans.")
        validate_positive_integer(self.max_columns, "maximum profile columns")
        if (
            isinstance(self.approximate_rsd, bool)
            or not isinstance(self.approximate_rsd, (int, float))
            or not 0.01 <= self.approximate_rsd <= 0.39
        ):
            raise ValidationError("Approximate distinct RSD must be between 0.01 and 0.39.")
        if self.columns is not None and (
            not isinstance(self.columns, tuple)
            or not self.columns
            or any(not isinstance(name, str) or not name for name in self.columns)
            or len(set(self.columns)) != len(self.columns)
        ):
            raise ValidationError("Profile columns must be a non-empty unique tuple of names.")


@dataclass(frozen=True)
class ColumnProfile:
    name: str
    data_type: str
    null_count: int
    null_percentage: float
    distinct_count: int | None
    minimum: Any = None
    maximum: Any = None
    mean: float | None = None
    standard_deviation: float | None = None
    non_finite_count: int = 0


@dataclass(frozen=True)
class DatasetProfile:
    record_count: int
    column_count: int
    columns: tuple[ColumnProfile, ...]
    distinct_mode: str
    duplicate_records: int | None
    profiled_at: datetime

    def to_dict(self) -> dict:
        return to_json_serializable(asdict(self))


def _column(functions, name: str):
    return functions.col("`" + name.replace("`", "``") + "`")


def _metric(value):
    return None if isinstance(value, float) and not math.isfinite(value) else value


def profile_dataframe(dataframe, *, options: ProfileOptions | None = None) -> DatasetProfile:
    """Return one aggregate row, never collect source rows.

    Null percentages are 0 for empty data. Distinct excludes nulls. Min/max are
    supported on ordered atomic fields; numeric summaries ignore NaN/infinity.
    Dates/timestamps use Spark's string representation (session timezone).
    Complex fields receive null metrics only. Duplicates use the selected atomic
    projection and require an explicit opt-in for a second aggregate action.
    """
    options = ProfileOptions() if options is None else options
    if not isinstance(options, ProfileOptions):
        raise ValidationError("Profiling requires ProfileOptions.")
    if dataframe.isStreaming:
        raise ValidationError("Initial profiling supports batch DataFrames only.")
    fields = dataframe.schema.fields
    if len({field.name.casefold() for field in fields}) != len(fields):
        raise ValidationError("Profiling requires unambiguous column names.")
    requested = options.columns
    if requested is not None and not set(requested).issubset({field.name for field in fields}):
        raise ValidationError("Requested profile columns are absent from the schema.")
    fields = [field for field in fields if requested is None or field.name in requested]
    if len(fields) > options.max_columns:
        raise ValidationError("Profile column limit exceeded; select fewer columns explicitly.")
    complex_types = {"array", "map", "struct", "variant", "interval"}
    if options.duplicates and any(field.dataType.typeName() in complex_types for field in fields):
        raise ValidationError("Duplicate profiling requires atomic selected columns.")
    if options.duplicates and not fields:
        raise ValidationError("Duplicate profiling requires at least one column.")
    from pyspark.sql import functions as F

    numeric = {"byte", "short", "integer", "long", "float", "double", "decimal"}
    ordered = numeric | {"string", "date", "timestamp", "timestamp_ntz"}
    expressions = [F.count(F.lit(1)).alias("rows")]
    for index, field in enumerate(fields):
        column = _column(F, field.name)
        kind = field.dataType.typeName()
        expressions.append(F.sum(F.when(column.isNull(), 1).otherwise(0)).alias(f"n{index}"))
        values = column
        if kind in {"float", "double"}:
            non_finite = F.isnan(column) | (column == float("inf")) | (column == float("-inf"))
            expressions.append(F.sum(F.when(non_finite, 1).otherwise(0)).alias(f"f{index}"))
            values = F.when(~non_finite, column)
        if options.distinct != "none" and kind not in complex_types:
            distinct = (
                F.count_distinct(column)
                if options.distinct == "exact"
                else F.approx_count_distinct(column, options.approximate_rsd)
            )
            expressions.append(distinct.alias(f"d{index}"))
        if options.min_max and kind in ordered:
            low, high = F.min(values), F.max(values)
            if kind in {"date", "timestamp", "timestamp_ntz"}:
                low, high = low.cast("string"), high.cast("string")
            expressions.extend([low.alias(f"l{index}"), high.alias(f"h{index}")])
        if options.numeric_summary and kind in numeric:
            expressions.extend(
                [
                    F.avg(values.cast("double")).alias(f"a{index}"),
                    F.stddev_samp(values.cast("double")).alias(f"s{index}"),
                ]
            )
    try:
        metrics = dataframe.agg(*expressions).first().asDict()
        records = metrics["rows"]
        duplicates = None
        if options.duplicates:
            duplicates = (
                records
                - dataframe.select(*[_column(F, field.name) for field in fields])
                .dropDuplicates()
                .count()
                if records
                else 0
            )
    except Exception:
        raise DataQualityError("Data profiling failed; inspect secured Spark logs.") from None
    columns = []
    for index, field in enumerate(fields):
        nulls = metrics[f"n{index}"] or 0
        columns.append(
            ColumnProfile(
                field.name,
                field.dataType.simpleString(),
                nulls,
                100.0 * nulls / records if records else 0.0,
                metrics.get(f"d{index}"),
                _metric(metrics.get(f"l{index}")),
                _metric(metrics.get(f"h{index}")),
                _metric(metrics.get(f"a{index}")),
                _metric(metrics.get(f"s{index}")),
                metrics.get(f"f{index}") or 0,
            )
        )
    return DatasetProfile(
        records, len(columns), tuple(columns), options.distinct, duplicates, utc_now()
    )
