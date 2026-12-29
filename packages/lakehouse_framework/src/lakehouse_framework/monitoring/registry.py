"""Dataset control registry reusing existing typed configuration contracts."""

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.common.validators import validate_environment, validate_non_empty_string
from lakehouse_framework.config import ConfigurationManager, DatasetConfig, validate_configuration


class DatasetRegistry:
    """Owned snapshots keyed by environment/name; metadata holds ownership/policies."""

    def __init__(self, manager: ConfigurationManager | None = None) -> None:
        self._manager = ConfigurationManager() if manager is None else manager
        self._entries: dict[tuple[str, str], DatasetConfig] = {}

    def register(self, configuration: DatasetConfig, *, replace: bool = False) -> None:
        if not isinstance(configuration, DatasetConfig):
            raise ConfigurationError("Registry requires a validated DatasetConfig.")
        if not isinstance(replace, bool):
            raise ConfigurationError("Registry replace must be a boolean.")
        owned = validate_configuration(configuration.to_dict())
        key = (owned.environment.name, owned.name)
        if key in self._entries and not replace:
            raise ConfigurationError("Dataset is already registered in this environment.")
        self._entries[key] = owned

    def load_and_register(self, base, *, environment: str, **overrides) -> DatasetConfig:
        configuration = self._manager.load(base, environment=environment, **overrides)
        self.register(configuration)
        return self.get(configuration.name, environment=environment)

    def get(self, name: str, *, environment: str) -> DatasetConfig:
        validate_non_empty_string(name, "dataset name")
        validate_environment(environment)
        try:
            configuration = self._entries[(environment, name)]
        except KeyError:
            raise ConfigurationError(
                "Dataset is not registered in the selected environment."
            ) from None
        return validate_configuration(configuration.to_dict())

    def select(self, *, environment: str, enabled_only: bool = True) -> tuple[DatasetConfig, ...]:
        validate_environment(environment)
        if not isinstance(enabled_only, bool):
            raise ConfigurationError("Registry enabled_only must be a boolean.")
        return tuple(
            self.get(name, environment=environment)
            for selected_environment, name in sorted(self._entries)
            if selected_environment == environment
            and (not enabled_only or self._entries[(selected_environment, name)].execution.enabled)
        )
