"""Serializable framework vocabulary, not a list of Spark API capabilities.

MERGE needs separate upsert logic; PDF needs extraction; BINARY is a framework
label, not Spark's ``binaryFile`` reader name. Adapters must map these concepts.
"""

from enum import StrEnum


class FileFormat(StrEnum):
    """Input categories; availability depends on the consuming component."""

    CSV = "csv"
    JSON = "json"
    PARQUET = "parquet"
    XML = "xml"
    TEXT = "text"
    BINARY = "binary"
    PDF = "pdf"


class ExecutionStatus(StrEnum):
    """Lifecycle states shared by future pipeline components."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    PARTIAL_SUCCESS = "partial_success"
    SKIPPED = "skipped"


class DataQualityAction(StrEnum):
    """Requested response to a future quality rule failure."""

    WARN = "warn"
    QUARANTINE = "quarantine"
    FAIL = "fail"


class WriteMode(StrEnum):
    """Write intentions; MERGE is not a DataFrameWriter mode."""

    APPEND = "append"
    ERROR_IF_EXISTS = "errorifexists"
    OVERWRITE = "overwrite"
    MERGE = "merge"


class DataLayer(StrEnum):
    """Logical layers, independent of storage or catalog names."""

    LANDING = "landing"
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"


class Environment(StrEnum):
    """Basic environment labels without infrastructure configuration."""

    DEV = "dev"
    TEST = "test"
    PROD = "prod"
