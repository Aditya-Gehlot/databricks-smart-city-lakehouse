"""Coordinate loading, explicit environment selection, merging and validation."""

from collections.abc import Mapping

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config.environment import select_environment
from lakehouse_framework.config.loader import ConfigSource, ConfigurationLoader
from lakehouse_framework.config.merger import merge_configurations
from lakehouse_framework.config.models import DatasetConfig
from lakehouse_framework.config.validator import validate_configuration


class ConfigurationManager:
    def __init__(self, loader: ConfigurationLoader | None = None) -> None:
        self._loader = ConfigurationLoader() if loader is None else loader

    def load(
        self,
        base: ConfigSource,
        *,
        environment: str,
        environment_overrides: Mapping[str, ConfigSource] | None = None,
        runtime_overrides: ConfigSource | None = None,
    ) -> DatasetConfig:
        selected = select_environment(environment, environment_overrides)
        layers = [self._loader.load(base)]
        if selected is not None:
            layers.append(self._loader.load(selected))
        if runtime_overrides is not None:
            layers.append(self._loader.load(runtime_overrides))
        result = merge_configurations(*layers)
        if "environment" not in result:
            result["environment"] = {"name": environment}
        configuration = validate_configuration(result)
        if configuration.environment.name != environment:
            raise ConfigurationError("Configuration environment conflicts with explicit selection.")
        return configuration
