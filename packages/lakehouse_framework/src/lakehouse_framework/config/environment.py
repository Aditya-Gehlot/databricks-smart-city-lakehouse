"""Explicit dev/test/prod selection with no ambient state or fallback."""

from collections.abc import Mapping

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.common.validators import validate_environment
from lakehouse_framework.config._values import checked
from lakehouse_framework.config.loader import ConfigSource


def select_environment(
    environment: str, overrides: Mapping[str, ConfigSource] | None
) -> ConfigSource | None:
    checked(validate_environment, environment, "environment")
    if overrides is None:
        return None
    if not isinstance(overrides, Mapping):
        raise ConfigurationError("Environment overrides must be a mapping.")
    for name in overrides:
        checked(validate_environment, name, "override environment")
    if environment not in overrides:
        raise ConfigurationError("Selected environment has no override; fallback is disabled.")
    selected = overrides[environment]
    if selected is None:
        raise ConfigurationError("Selected environment override must not be null.")
    return selected
