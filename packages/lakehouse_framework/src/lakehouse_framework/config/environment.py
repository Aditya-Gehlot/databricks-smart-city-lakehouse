"""Explicit dev/test/prod selection with no ambient state or fallback."""

from collections.abc import Mapping

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.common.validators import validate_environment
from lakehouse_framework.config._values import _external_errors, _external_iter, checked
from lakehouse_framework.config.loader import ConfigSource


def select_environment(
    environment: str, overrides: Mapping[str, ConfigSource] | None
) -> ConfigSource | None:
    checked(validate_environment, environment, "environment")
    if overrides is None:
        return None
    if not isinstance(overrides, Mapping):
        raise ConfigurationError("Environment overrides must be a mapping.")
    message = "Environment overrides could not be read safely."
    for name in _external_iter(overrides, message):
        checked(validate_environment, name, "override environment")
    with _external_errors(message):
        present = environment in overrides
    if not present:
        raise ConfigurationError("Selected environment has no override; fallback is disabled.")
    with _external_errors(message):
        selected = overrides[environment]
    if selected is None:
        raise ConfigurationError("Selected environment override must not be null.")
    return selected
