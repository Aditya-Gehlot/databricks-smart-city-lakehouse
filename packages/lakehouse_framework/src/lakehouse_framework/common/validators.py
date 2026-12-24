"""Pure syntax validators: return the original value or raise ValidationError.

No coercion, trimming, filesystem access, SQL, network calls or Spark usage.
Field names in errors are caller-supplied labels and must not contain secrets.
"""

import re
from collections.abc import Collection, Mapping
from typing import Any, TypeVar
from urllib.parse import unquote, urlsplit

from lakehouse_framework.common.constants import Environment, FileFormat
from lakehouse_framework.common.exceptions import ValidationError

T = TypeVar("T")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*", re.ASCII)
_CLOUD_SCHEMES = {"s3", "s3a", "gs", "abfs", "abfss", "wasb", "wasbs"}


def validate_required(value: T | None, field_name: str = "value") -> T:
    """Reject None; false, zero and empty collections are otherwise valid."""
    if value is None:
        raise ValidationError(f"{field_name} is required.")
    return value


def validate_non_empty_string(value: str, field_name: str = "value") -> str:
    """Require a string with non-whitespace content; preserve its whitespace."""
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string.")
    return value


def validate_allowed_value(value: T, allowed: Collection[T], field_name: str = "value") -> T:
    """Require exact membership in a non-string collection, without coercion."""
    if isinstance(allowed, (str, bytes)) or not isinstance(allowed, Collection):
        raise ValidationError("allowed values must be a non-string collection.")
    # A tuple also lets unhashable invalid inputs fail with ValidationError for sets.
    if value not in tuple(allowed):
        raise ValidationError(f"{field_name} must be one of the allowed values.")
    return value


def validate_required_keys(
    value: Mapping[str, Any], required_keys: Collection[str], field_name: str = "configuration"
) -> Mapping[str, Any]:
    """Require key presence; required_keys is a non-string collection of names.

    Mapping values may be None or empty; keys must be non-empty strings.
    """
    if not isinstance(value, Mapping):
        raise ValidationError(f"{field_name} must be a mapping.")
    if isinstance(required_keys, (str, bytes)) or not isinstance(required_keys, Collection):
        raise ValidationError("required_keys must be a non-string collection.")
    for key in required_keys:
        validate_non_empty_string(key, "required_keys entry")
    missing = [key for key in required_keys if key not in value]
    if missing:
        raise ValidationError(f"{field_name} is missing required keys: {', '.join(missing)}.")
    return value


def validate_file_format(value: str, field_name: str = "file_format") -> str:
    """Accept exact lowercase FileFormat values or members; reject extensions/aliases."""
    validate_non_empty_string(value, field_name)
    return validate_allowed_value(value, tuple(FileFormat), field_name)


def validate_positive_integer(value: int, field_name: str = "value") -> int:
    """Require a Python integer greater than zero; booleans are rejected."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValidationError(f"{field_name} must be a positive integer (not bool).")
    return value


def validate_non_negative_integer(value: int, field_name: str = "value") -> int:
    """Require a Python integer at least zero; booleans are rejected."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValidationError(f"{field_name} must be a non-negative integer (not bool).")
    return value


def validate_table_identifier(value: str, field_name: str = "table_identifier") -> str:
    """Require exactly three ASCII names matching [A-Za-z_][A-Za-z0-9_]*.

    This conservative subset excludes quoted names, spaces, hyphens and SQL syntax.
    It does not implement the full Databricks SQL grammar or check object existence.
    Consumers executing SQL should still quote each validated part appropriately.
    """
    validate_non_empty_string(value, field_name)
    parts = value.split(".")
    if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
        raise ValidationError(
            f"{field_name} must contain three simple names: catalog.schema.table."
        )
    return value


def _validate_volume_path(value: str, field_name: str) -> None:
    parts = value.split("/")
    if "\\" in value or len(parts) < 5 or any(part in {"", ".", ".."} for part in parts[2:5]):
        raise ValidationError(f"{field_name} requires /Volumes/catalog/schema/volume[/path].")
    for label, name in zip(("catalog", "schema", "volume"), parts[2:5], strict=True):
        if len(name) > 255 or any(
            char in ". /" or ord(char) < 32 or ord(char) == 127 for char in name
        ):
            raise ValidationError(
                f"{field_name} {label} name must be at most 255 characters and cannot "
                "contain periods, spaces, slashes or ASCII controls."
            )


def validate_source_path(value: str, field_name: str = "source_path") -> str:
    """Validate supported path syntax, never existence, permissions or containment.

    Accept POSIX/relative paths, absolute Windows drive paths, UNC paths, /Volumes,
    dbfs:/Volumes, file:/// paths and s3/s3a/gs/abfs/abfss/wasb/wasbs URIs.
    Cloud roots are valid. Azure authorities may use container@account. Reject
    unknown URI schemes, embedded credentials, query/fragment strings, controls,
    wildcards and surrounding whitespace. Glob characters *?[]{} are reserved,
    even when unmatched or backslash-escaped; no literal glob escaping is supported.
    Relative '..' paths remain permitted. Volume object names follow UC limits,
    additionally restricted by these shared path rules; file suffixes are separate.
    """
    validate_non_empty_string(value, field_name)
    if value != value.strip() or any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValidationError(
            f"{field_name} contains surrounding whitespace or control characters."
        )
    if any(char in value for char in '?#*[]{}<>|"'):
        raise ValidationError(f"{field_name} cannot contain query, fragment or wildcard syntax.")
    if ("://" in value or value.startswith("dbfs:/")) and any(
        char in unquote(value) for char in "*?[]{}"
    ):
        raise ValidationError(f"{field_name} cannot contain percent-encoded wildcard syntax.")
    if value.startswith("dbfs:/"):
        volume_path = value[5:]
        if not volume_path.startswith("/Volumes/") or "\\" in value:
            raise ValidationError(f"{field_name} only supports dbfs:/Volumes paths.")
        _validate_volume_path(volume_path, field_name)
    elif "://" in value:
        try:
            parsed = urlsplit(value)
        except ValueError:
            raise ValidationError(f"{field_name} contains an invalid URI.") from None
        if "\\" in value:
            raise ValidationError(f"{field_name} URI separators must be forward slashes.")
        if parsed.scheme == "file":
            if parsed.netloc not in {"", "localhost"} or not parsed.path.startswith("/"):
                raise ValidationError(f"{field_name} requires a local absolute file URI.")
        elif parsed.scheme in _CLOUD_SCHEMES:
            authority_pattern = r"[A-Za-z0-9][A-Za-z0-9._-]*"
            if parsed.scheme in {"abfs", "abfss", "wasb", "wasbs"}:
                authority_pattern += r"@[A-Za-z0-9][A-Za-z0-9.-]*"
            if not re.fullmatch(authority_pattern, parsed.netloc):
                raise ValidationError(
                    f"{field_name} requires a valid storage authority without credentials."
                )
        else:
            raise ValidationError(f"{field_name} uses an unsupported URI scheme.")
    elif re.match(r"^[A-Za-z]:[\\/]", value):
        if ":" in value[2:]:
            raise ValidationError(f"{field_name} contains an invalid Windows path.")
    elif value.startswith("\\\\"):
        if (
            len(value[2:].split("\\")) < 2
            or any(not part for part in value[2:].split("\\")[:2])
            or ":" in value
        ):
            raise ValidationError(f"{field_name} requires a UNC server and share.")
    elif ":" in value:
        raise ValidationError(
            f"{field_name} contains an unsupported scheme or drive-relative path."
        )
    elif value == "/Volumes" or value.startswith("/Volumes/"):
        _validate_volume_path(value, field_name)
    return value


def validate_environment(value: str, field_name: str = "environment") -> str:
    """Accept exact dev/test/prod values or Environment members."""
    validate_non_empty_string(value, field_name)
    return validate_allowed_value(value, tuple(Environment), field_name)
