"""Small standard-library helpers for standalone components and pipelines."""

import math
import re
import unicodedata
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import PurePath, PurePosixPath
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

from lakehouse_framework.common._diagnostics import mask_value
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.validators import (
    validate_non_empty_string,
    validate_source_path,
    validate_table_identifier,
)


def generate_run_id() -> str:
    """Return a fresh UUID4 string without machine or business information."""
    return str(uuid4())


def generate_batch_id() -> str:
    """Return a fresh UUID4 string; callers may retain it across retries."""
    return str(uuid4())


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def format_timestamp(value: datetime) -> str:
    """Format an aware datetime as UTC ISO 8601 with microseconds and Z.

    Naive datetimes are rejected rather than interpreted in the machine timezone.
    """
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValidationError("timestamp must be a timezone-aware datetime.")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def normalize_column_name(value: str) -> str:
    """Normalize to ASCII snake_case, handling camelCase, acronyms and accents.

    Punctuation becomes underscores, repeated underscores collapse, and leading
    digits gain 'col_'. Names with no ASCII letters/digits after normalization fail.
    This is intentionally lossy: always use normalize_column_names for a schema.
    """
    validate_non_empty_string(value, "column_name")
    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    normalized = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", normalized)
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", normalized)
    normalized = re.sub(r"[^a-zA-Z0-9]+", "_", normalized).strip("_").lower()
    if not normalized:
        raise ValidationError("column_name must contain a normalizable ASCII letter or digit.")
    return f"col_{normalized}" if normalized[0].isdigit() else normalized


def normalize_column_names(values: Sequence[str]) -> list[str]:
    """Return ordered normalized names; reject any collision, even repeated inputs."""
    if isinstance(values, (str, bytes)) or not isinstance(values, Sequence):
        raise ValidationError("column_names must be a sequence of strings.")
    result = [normalize_column_name(value) for value in values]
    if len(result) != len(set(result)):
        raise ValidationError("column_names contains duplicate names after normalization.")
    return result


def get_file_extension(value: str | PurePath) -> str:
    """Return the final lowercase suffix without a dot, or '' when absent.

    Uses supported path syntax. Explicit pathlib objects retain their path flavor;
    a POSIX backslash is literal. Strings treat both slash styles as separators,
    with no suffix when ending in a separator. URI strings decode path escapes.
    Dotfiles have no extension. 'archive.csv.gz' returns 'gz', not 'csv'. Pathlib
    objects have already normalized trailing separators and are not URI-decoded.
    """
    path = str(value) if isinstance(value, PurePath) else value
    validate_source_path(path)
    if isinstance(value, PurePath):
        return value.suffix.lstrip(".").lower()
    if "://" in path:
        path = unquote(urlsplit(path).path)
    path = path.replace("\\", "/")
    if path.endswith("/"):
        return ""
    return PurePosixPath(path).suffix.lstrip(".").lower()


def build_table_name(catalog: str, schema: str, table: str) -> str:
    """Build a validated simple three-part name, never arbitrary SQL text."""
    for label, value in (("catalog", catalog), ("schema", schema), ("table", table)):
        validate_non_empty_string(value, label)
        if "." in value:
            raise ValidationError(f"{label} must be a single identifier component.")
    return validate_table_identifier(f"{catalog}.{schema}.{table}")


def to_json_serializable(value: Any) -> Any:
    """Copy supported values into strict JSON-compatible Python objects.

    Support None/bool/int/finite float/str, Enum values, aware datetime, date, finite
    Decimal (as string to retain precision), UUID, PurePath, string-key mappings,
    lists and tuples. Reject cycles, non-string keys, naive datetimes, bytes, sets,
    non-finite numbers and arbitrary objects. Does not redact; use masking first
    for diagnostics. No fallback str(obj), which could expose sensitive payloads.
    """
    return _to_json(value, set())


def _to_json(value: Any, active: set[int]) -> Any:
    if isinstance(value, Enum):
        return _to_json(value.value, active)
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValidationError("JSON numbers must be finite.")
        return value
    if isinstance(value, datetime):
        return format_timestamp(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValidationError("JSON decimal values must be finite.")
        return str(value)
    if isinstance(value, (UUID, PurePath)):
        return str(value)
    if isinstance(value, (Mapping, list, tuple)):
        identity = id(value)
        if identity in active:
            raise ValidationError("JSON values cannot contain circular references.")
        active.add(identity)
        try:
            if isinstance(value, Mapping):
                if any(not isinstance(key, str) for key in value):
                    raise ValidationError("JSON dictionary keys must be strings.")
                return {key: _to_json(item, active) for key, item in value.items()}
            return [_to_json(item, active) for item in value]
        finally:
            active.remove(identity)
    raise ValidationError("Value has an unsupported JSON serialization type.")


def mask_sensitive_values(value: Mapping[str, Any]) -> dict[str, Any]:
    """Copy mappings/lists/tuples and Enum values; redact sensitive-key values.

    Key matching ignores case/punctuation and covers passwords, secrets, tokens,
    credentials, authorization, API/access/account/private keys, connection strings,
    cookies, signatures, pwd/key/sas/sig. Cycles become '[CIRCULAR]'. Other leaves
    are retained. This is not free-text scrubbing: keep secrets out of plain text,
    paths, key names and fields with unrelated names. Caller objects are not mutated.
    """
    if not isinstance(value, Mapping):
        raise ValidationError("diagnostics must be a mapping.")
    return mask_value(value)
