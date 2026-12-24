"""Public, Spark-independent execution context and common helper functions."""

from lakehouse_framework.common.execution_context import ExecutionContext
from lakehouse_framework.common.helpers import (
    build_table_name,
    format_timestamp,
    generate_batch_id,
    generate_run_id,
    get_file_extension,
    mask_sensitive_values,
    normalize_column_name,
    normalize_column_names,
    to_json_serializable,
    utc_now,
)

__all__ = [
    "ExecutionContext",
    "build_table_name",
    "format_timestamp",
    "generate_batch_id",
    "generate_run_id",
    "get_file_extension",
    "mask_sensitive_values",
    "normalize_column_name",
    "normalize_column_names",
    "to_json_serializable",
    "utc_now",
]
