"""Typed foundation contracts; validation performs no infrastructure access."""

from dataclasses import dataclass, field
from dataclasses import fields as dataclass_fields
from typing import Any
from urllib.parse import urlsplit

from lakehouse_framework.common.constants import WriteMode
from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.common.helpers import mask_sensitive_values
from lakehouse_framework.common.validators import (
    validate_environment,
    validate_file_format,
    validate_non_empty_string,
    validate_source_path,
    validate_table_identifier,
)
from lakehouse_framework.config._values import checked, copy_value, fields, mapping
from lakehouse_framework.config.secret_reference import SecretReference
from lakehouse_framework.quality.models import QualityConfig
from lakehouse_framework.transformations.models import TransformationConfig


class _Model:
    def __repr__(self) -> str:
        return f"{type(self).__name__}()"

    def to_dict(self) -> dict[str, Any]:
        """Owned, unmasked data for explicit application use; never log this directly."""
        result = {}
        for item in dataclass_fields(self):
            value = getattr(self, item.name)
            if item.name in {"quality", "transformations", "table"} and value is None:
                continue
            result[item.name] = (
                value.to_dict()
                if isinstance(value, (_Model, SecretReference, QualityConfig, TransformationConfig))
                else value
            )
        return copy_value(result)

    def to_diagnostics(self) -> dict[str, Any]:
        """Key-based masking; no free-text secret detection is implied."""
        return mask_sensitive_values(self.to_dict())


@dataclass(frozen=True, repr=False)
class EnvironmentConfig(_Model):
    name: str
    parameters: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        checked(validate_environment, self.name, "environment")
        object.__setattr__(self, "parameters", mapping(self.parameters))

    @classmethod
    def from_dict(cls, value: Any) -> "EnvironmentConfig":
        return cls(**fields(value, {"name"}, {"parameters"}, "environment"))


@dataclass(frozen=True, repr=False)
class SourceConfig(_Model):
    type: str
    path: str | None = None
    format: str | None = None
    url: str | None = None
    method: str = "GET"
    options: dict[str, Any] = field(default_factory=dict)
    authentication: SecretReference | None = None
    table: str | None = None

    def __post_init__(self) -> None:
        if self.type not in ("file", "api", "table"):
            raise ConfigurationError("source type must be file, api or table.")
        if self.type != "table" and self.table is not None:
            raise ConfigurationError("Only table sources accept a table identifier.")
        if self.type == "file":
            checked(validate_source_path, self.path, "source path")
            checked(validate_file_format, self.format, "source format")
            if self.url is not None or self.method != "GET":
                raise ConfigurationError("File sources cannot specify API endpoint settings.")
        elif self.type == "table":
            checked(validate_table_identifier, self.table, "source table")
            if (
                self.path is not None
                or self.format is not None
                or self.url is not None
                or self.method != "GET"
                or self.options
                or self.authentication is not None
            ):
                raise ConfigurationError("Table sources cannot specify file or API settings.")
        else:
            checked(validate_non_empty_string, self.url, "source URL")
            try:
                parsed = urlsplit(self.url)
                port = parsed.port
                valid = (
                    parsed.scheme in {"http", "https"}
                    and bool(parsed.hostname)
                    and parsed.username is None
                    and parsed.password is None
                    and not any(char.isspace() or ord(char) < 32 for char in self.url)
                    and not any(char in self.url for char in "?#\\")
                    and (port is None or port > 0)
                )
            except ValueError:
                valid = False
            if not valid:
                raise ConfigurationError(
                    "source URL requires HTTP(S) without credentials, query or fragment."
                )
            if self.path is not None or self.format is not None:
                raise ConfigurationError("API sources cannot specify file path or format.")
            if self.method not in ("GET", "POST"):
                raise ConfigurationError("source method must be GET or POST.")
        if self.authentication is not None and not isinstance(self.authentication, SecretReference):
            raise ConfigurationError("authentication must be a SecretReference.")
        object.__setattr__(self, "options", mapping(self.options))

    @classmethod
    def from_dict(cls, value: Any) -> "SourceConfig":
        result = fields(
            value,
            {"type"},
            {"path", "format", "url", "method", "options", "authentication", "table"},
            "source",
        )
        if result.get("authentication") is not None:
            result["authentication"] = SecretReference.from_dict(result["authentication"])
        return cls(**result)


@dataclass(frozen=True, repr=False)
class DestinationConfig(_Model):
    table: str
    write_mode: str = WriteMode.APPEND
    options: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        checked(validate_table_identifier, self.table, "destination table")
        if self.write_mode not in tuple(WriteMode):
            raise ConfigurationError("destination write mode is invalid.")
        object.__setattr__(self, "options", mapping(self.options))

    @classmethod
    def from_dict(cls, value: Any) -> "DestinationConfig":
        return cls(**fields(value, {"table"}, {"write_mode", "options"}, "destination"))


@dataclass(frozen=True, repr=False)
class ExecutionConfig(_Model):
    enabled: bool = True
    parameters: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.enabled, bool):
            raise ConfigurationError("execution enabled must be a boolean.")
        object.__setattr__(self, "parameters", mapping(self.parameters))

    @classmethod
    def from_dict(cls, value: Any) -> "ExecutionConfig":
        return cls(**fields(value, set(), {"enabled", "parameters"}, "execution"))


@dataclass(frozen=True, repr=False)
class DatasetConfig(_Model):
    name: str
    source: SourceConfig
    destination: DestinationConfig
    environment: EnvironmentConfig
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    metadata: dict[str, Any] = field(default_factory=dict)
    quality: QualityConfig | None = None
    transformations: TransformationConfig | None = None

    def __post_init__(self) -> None:
        checked(validate_non_empty_string, self.name, "dataset name")
        for value, model in (
            (self.source, SourceConfig),
            (self.destination, DestinationConfig),
            (self.environment, EnvironmentConfig),
            (self.execution, ExecutionConfig),
        ):
            if not isinstance(value, model):
                raise ConfigurationError("Dataset nested fields must use configuration models.")
        # Own even already constructed nested models, including their option dictionaries.
        for name in ("source", "destination", "environment", "execution"):
            value = getattr(self, name)
            object.__setattr__(self, name, type(value).from_dict(value.to_dict()))
        object.__setattr__(self, "metadata", mapping(self.metadata))
        for name, model in (("quality", QualityConfig), ("transformations", TransformationConfig)):
            value = getattr(self, name)
            if value is not None:
                if not isinstance(value, model):
                    raise ConfigurationError(
                        "Typed quality and transformation models are required."
                    )
                object.__setattr__(self, name, model.from_dict(value.to_dict()))
