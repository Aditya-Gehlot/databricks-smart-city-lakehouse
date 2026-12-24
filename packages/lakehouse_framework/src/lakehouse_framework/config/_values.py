"""Internal owned JSON-value policy and safe field validation."""

import math
from collections.abc import Callable, Mapping
from typing import Any

from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError

MAX_DEPTH = 64
MAX_NODES = 100_000


def copy_value(value: Any) -> Any:
    """Normalize supported data, rejecting cycles, excessive nesting and opaque types."""
    active: set[int] = set()
    nodes = 0

    def visit(item: Any, depth: int) -> Any:
        nonlocal nodes
        nodes += 1
        if depth > MAX_DEPTH or nodes > MAX_NODES:
            raise ConfigurationError("Configuration exceeds supported structure limits.")
        if item is None or isinstance(item, (str, bool, int)):
            return item
        if isinstance(item, float) and math.isfinite(item):
            return item
        if not isinstance(item, (Mapping, list, tuple)):
            raise ConfigurationError("Configuration contains an unsupported value type.")
        identity = id(item)
        if identity in active:
            raise ConfigurationError("Configuration cannot contain circular references.")
        active.add(identity)
        try:
            if isinstance(item, Mapping):
                if any(not isinstance(key, str) for key in item):
                    raise ConfigurationError("Configuration mapping keys must be strings.")
                return {key: visit(value, depth + 1) for key, value in item.items()}
            return [visit(value, depth + 1) for value in item]
        finally:
            active.remove(identity)

    try:
        return visit(value, 0)
    except ConfigurationError:
        raise
    except Exception:
        raise ConfigurationError("Configuration data could not be copied safely.") from None


def mapping(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigurationError("Configuration must be a mapping.")
    return copy_value(value)


def fields(value: Any, required: set[str], optional: set[str], label: str) -> dict[str, Any]:
    result = mapping(value)
    if not required <= result.keys() or result.keys() - required - optional:
        raise ConfigurationError(f"{label} contains missing or unknown fields.")
    return result


def checked(validator: Callable[..., Any], value: Any, label: str) -> Any:
    try:
        return validator(value, label)
    except ValidationError:
        raise ConfigurationError(f"{label} is invalid.") from None
