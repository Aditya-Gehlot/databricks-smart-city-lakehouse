"""Framework exceptions with optional safe diagnostic metadata.

Use ``raise ConfigurationError('Invalid source configuration') from cause`` to
preserve chaining. Supply safe messages: neither messages nor chained external
exceptions can be automatically sanitized. Context is masked by sensitive key;
it is never appended to the exception string or repr.
"""

from collections.abc import Mapping
from typing import Any

from lakehouse_framework.common._diagnostics import mask_value


class LakehouseFrameworkError(Exception):
    """Base for errors callers can catch across independent components."""

    def __init__(
        self,
        message: str,
        *,
        error_code: str | None = None,
        component: str | None = None,
        context: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.component = component
        self.context = mask_value(dict(context)) if context is not None else {}


class ConfigurationError(LakehouseFrameworkError):
    """Invalid or incomplete component configuration."""


class ValidationError(LakehouseFrameworkError):
    """Input does not meet a documented framework contract."""


class IngestionError(LakehouseFrameworkError):
    """A source could not be ingested."""


class TransformationError(LakehouseFrameworkError):
    """A transformation could not be completed."""


class DataQualityError(LakehouseFrameworkError):
    """A data quality requirement was not met."""


class StorageError(LakehouseFrameworkError):
    """A storage operation failed."""


class MonitoringError(LakehouseFrameworkError):
    """A monitoring operation failed."""
