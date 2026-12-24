"""Dataset shape validation without connectivity, authorization or existence checks."""

from collections.abc import Mapping
from typing import Any

from lakehouse_framework.config._values import fields
from lakehouse_framework.config.models import (
    DatasetConfig,
    DestinationConfig,
    EnvironmentConfig,
    ExecutionConfig,
    SourceConfig,
)


def validate_configuration(value: Mapping[str, Any]) -> DatasetConfig:
    result = fields(
        value,
        {"name", "source", "destination", "environment"},
        {"execution", "metadata"},
        "dataset",
    )
    return DatasetConfig(
        name=result["name"],
        source=SourceConfig.from_dict(result["source"]),
        destination=DestinationConfig.from_dict(result["destination"]),
        environment=EnvironmentConfig.from_dict(result["environment"]),
        execution=ExecutionConfig.from_dict(result.get("execution", {})),
        metadata=result.get("metadata", {}),
    )
