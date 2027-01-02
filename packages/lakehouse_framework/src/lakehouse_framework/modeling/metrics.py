"""Derived ratios: null or zero denominator yields null, never invented zero."""

import math
from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.modeling.dimensions import validate_names
from lakehouse_framework.quality.rules import qcol


@dataclass(frozen=True)
class Ratio:
    name: str
    numerator: str
    denominator: str
    scale: float = 1

    def __post_init__(self):
        validate_names([self.name])
        for column in (self.numerator, self.denominator):
            validate_names([column])
        if type(self.scale) not in (int, float) or not math.isfinite(self.scale):
            raise ConfigurationError("KPI ratio scale must be finite.")


def derive_ratios(frame, specifications):
    from pyspark.sql import functions as F
    from pyspark.sql.types import NumericType

    if not isinstance(specifications, (list, tuple)) or any(
        not isinstance(s, Ratio) for s in specifications
    ):
        raise ConfigurationError("KPI definitions require typed ratio specifications.")
    validate_names([*frame.columns, *[s.name for s in specifications]])
    for metric in specifications:
        if any(
            n not in frame.columns or not isinstance(frame.schema[n].dataType, NumericType)
            for n in (metric.numerator, metric.denominator)
        ):
            raise ConfigurationError("KPI ratio inputs must be existing numeric columns.")
        denominator = qcol(metric.denominator)
        frame = frame.withColumn(
            metric.name,
            F.when(
                denominator.isNotNull() & (denominator != 0),
                qcol(metric.numerator).cast("double") / denominator * F.lit(metric.scale),
            ),
        )
    return frame
