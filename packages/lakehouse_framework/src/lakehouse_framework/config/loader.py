"""Bounded local JSON/YAML loading. YAML is an optional, lazily imported extra."""

import json
from collections.abc import Callable, Mapping
from pathlib import Path, PurePath
from typing import Any, NoReturn, TypeAlias

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.common.validators import validate_positive_integer, validate_source_path
from lakehouse_framework.config._values import _external_errors, checked, mapping

ConfigSource: TypeAlias = str | PurePath | Mapping[str, Any]


def _reject(message: str) -> NoReturn:
    raise ConfigurationError(message)


def _unique_pairs(
    pairs: list[tuple[str, Any]], *, reject: Callable[[str], NoReturn] = _reject
) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if not isinstance(key, str) or key in result:
            reject("Configuration keys must be unique strings.")
        result[key] = value
    return result


def _invalid_constant(value: str) -> None:
    raise ConfigurationError("Configuration numbers must be finite.")


def _yaml(text: str) -> Any:
    try:
        import yaml
    except ImportError:
        raise ConfigurationError(
            "YAML requires the lakehouse-framework[yaml] optional extra."
        ) from None

    trusted: list[Exception] = []

    def reject(message: str) -> NoReturn:
        # These instances originate in our callbacks, not in external parser code.
        error = ConfigurationError(message)
        trusted.append(error)
        raise error from None

    class UniqueSafeLoader(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                reject("YAML aliases are not supported.")
            if self.recursive_depth >= 64:
                reject("YAML exceeds supported nesting depth.")
            self.recursive_depth += 1
            try:
                return super().compose_node(parent, index)
            finally:
                self.recursive_depth -= 1

        def construct_mapping(self, node, deep=False):
            return _unique_pairs(
                [
                    (self.construct_object(key, deep=deep), self.construct_object(value, deep=deep))
                    for key, value in node.value
                ],
                reject=reject,
            )

    UniqueSafeLoader.recursive_depth = 0
    with _external_errors(
        "YAML configuration is malformed or contains unsupported tags.", trusted=trusted
    ):
        return yaml.load(text, Loader=UniqueSafeLoader)


class ConfigurationLoader:
    """Load UTF-8 JSON/YAML files or own a mapping; never downloads URI sources."""

    def __init__(self, *, max_bytes: int = 1_048_576) -> None:
        self.max_bytes = checked(validate_positive_integer, max_bytes, "max_bytes")

    def load(self, source: ConfigSource) -> dict[str, Any]:
        if isinstance(source, Mapping):
            return mapping(source)
        if not isinstance(source, (str, PurePath)):
            raise ConfigurationError("Configuration source must be a mapping or filesystem path.")
        checked(validate_source_path, str(source), "configuration path")
        if "://" in str(source) or str(source).startswith("dbfs:"):
            raise ConfigurationError("Configuration files require filesystem paths, not URIs.")
        path = Path(source)
        suffix = path.suffix.lower()
        if suffix not in {".json", ".yaml", ".yml"}:
            raise ConfigurationError("Configuration file must be JSON or YAML.")
        try:
            with path.open("rb") as stream:
                raw = stream.read(self.max_bytes + 1)
            if len(raw) > self.max_bytes:
                raise ConfigurationError("Configuration file exceeds max_bytes.")
            text = raw.decode("utf-8-sig")
        except FileNotFoundError:
            raise ConfigurationError("Configuration file was not found.") from None
        except PermissionError:
            raise ConfigurationError("Configuration file is not readable.") from None
        except (OSError, UnicodeError):
            raise ConfigurationError("Configuration file could not be read as UTF-8.") from None
        try:
            value = (
                json.loads(text, object_pairs_hook=_unique_pairs, parse_constant=_invalid_constant)
                if suffix == ".json"
                else _yaml(text)
            )
            return mapping(value)
        except (ValueError, RecursionError):
            raise ConfigurationError(
                "Configuration document is malformed or too deeply nested."
            ) from None
