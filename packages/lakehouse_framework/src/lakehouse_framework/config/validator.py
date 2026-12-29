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
from lakehouse_framework.quality.models import QualityConfig
from lakehouse_framework.transformations.models import TransformationConfig


def validate_configuration(value: Mapping[str, Any]) -> DatasetConfig:
    result = fields(
        value,
        {"name", "source", "destination", "environment"},
        {"execution", "metadata", "quality", "transformations"},
        "dataset",
    )
    return DatasetConfig(
        name=result["name"],
        source=SourceConfig.from_dict(result["source"]),
        destination=DestinationConfig.from_dict(result["destination"]),
        environment=EnvironmentConfig.from_dict(result["environment"]),
        execution=ExecutionConfig.from_dict(result.get("execution", {})),
        metadata=result.get("metadata", {}),
        quality=QualityConfig.from_dict(result["quality"]) if "quality" in result else None,
        transformations=TransformationConfig.from_dict(result["transformations"])
        if "transformations" in result
        else None,
    )
