"""Project-owned orchestration; reusable execution remains in the framework wheel."""

from lakehouse_framework.config import ConfigurationManager
from lakehouse_framework.monitoring import DatasetRegistry


def run_silver(
    configuration_path, *, context, pipeline, registry=None, runtime_overrides=None
):
    configuration = ConfigurationManager().load(
        configuration_path,
        environment=context.environment,
        runtime_overrides=runtime_overrides,
    )
    registry = DatasetRegistry() if registry is None else registry
    registry.register(configuration)
    return pipeline.run(
        registry.get(configuration.name, environment=context.environment), context
    )
