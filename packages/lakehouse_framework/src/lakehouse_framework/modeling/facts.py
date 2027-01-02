"""Fact projection with an explicit, verified nonnull unique row grain."""

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.modeling.dimensions import validate_grain, validate_names
from lakehouse_framework.quality.rules import qcol


def fact(frame, grain, *, columns=None):
    columns = frame.columns if columns is None else columns
    validate_names(columns)
    if not set(grain) <= set(columns) or not set(columns) <= set(frame.columns):
        raise ConfigurationError("Fact projection must retain its complete declared grain.")
    result = frame.select(*[qcol(n) for n in columns])
    validate_grain(result, grain)
    return result
