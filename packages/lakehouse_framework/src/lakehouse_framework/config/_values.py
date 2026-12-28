"""Internal owned JSON-value policy and safe field validation."""

import math
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, TypeVar, cast

from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError

MAX_DEPTH = 64
MAX_NODES = 100_000
T = TypeVar("T")


@contextmanager
def _external_errors(message: str, *, trusted: Collection[Exception] = ()) -> Iterator[None]:
    """Sanitize external operations; only explicitly recorded internal errors are trusted."""
    try:
        yield
    except Exception as error:
        if any(error is internal for internal in trusted):
            raise
        raise ConfigurationError(message) from None


def _external_iter(values: Iterable[T], message: str) -> Iterator[T]:
    """Keep iterator construction/advancement inside the boundary, consumers outside it."""
    sentinel = object()
    with _external_errors(message):
        iterator = iter(values)
    while True:
        with _external_errors(message):
            value = next(iterator, sentinel)
        if value is sentinel:
            return
        yield cast(T, value)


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
            message = "Configuration data could not be copied safely."
            if isinstance(item, Mapping):
                with _external_errors(message):
                    entries = item.items()
                result = {}
                for entry in _external_iter(entries, message):
                    with _external_errors(message):
                        key, value = entry
                    if not isinstance(key, str):
                        raise ConfigurationError("Configuration mapping keys must be strings.")
                    copied = visit(value, depth + 1)
                    with _external_errors(message):
                        result[key] = copied
                return result
            return [visit(value, depth + 1) for value in _external_iter(item, message)]
        finally:
            active.remove(identity)

    return visit(value, 0)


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
