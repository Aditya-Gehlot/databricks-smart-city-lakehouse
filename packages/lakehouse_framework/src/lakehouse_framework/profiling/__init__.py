"""Lazy Spark reading/schema inspection and aggregate data profiling."""

from lakehouse_framework.profiling.engine import (
    ColumnProfile,
    DatasetProfile,
    ProfileOptions,
    profile_dataframe,
)
from lakehouse_framework.profiling.pipeline import ProfileRun, profile_dataset
from lakehouse_framework.profiling.schema import (
    SchemaInspection,
    SourceRead,
    inspect_schema,
    read_source,
)

__all__ = [
    "ColumnProfile",
    "DatasetProfile",
    "ProfileOptions",
    "profile_dataframe",
    "SchemaInspection",
    "SourceRead",
    "inspect_schema",
    "read_source",
    "ProfileRun",
    "profile_dataset",
]
