"""Lightweight execution identity shared by future framework components."""

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Any

from lakehouse_framework.common.constants import Environment
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.helpers import (
    format_timestamp,
    generate_batch_id,
    generate_run_id,
    mask_sensitive_values,
    to_json_serializable,
    utc_now,
)
from lakehouse_framework.common.validators import validate_environment, validate_non_empty_string


def _snapshot_metadata(value: Any, memo: dict[int, Any]) -> Any:
    """Own mappings and Enum payloads; preserve typed leaves and container cycles.

    deepcopy alone cannot copy mapping proxies or detach mutable Enum values.
    Opaque values under sensitive keys must support Python's deepcopy protocol.
    """
    identity = id(value)
    if identity in memo:
        return memo[identity]
    if isinstance(value, Enum):
        return _snapshot_metadata(value.value, memo)
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        memo[identity] = result
        result.update((key, _snapshot_metadata(item, memo)) for key, item in value.items())
        return result
    if isinstance(value, list):
        items: list[Any] = []
        memo[identity] = items
        items.extend(_snapshot_metadata(item, memo) for item in value)
        return items
    if isinstance(value, tuple):
        copied = tuple(_snapshot_metadata(item, memo) for item in value)
        # A tuple -> list -> tuple cycle may have populated the memo recursively.
        return memo.setdefault(identity, copied)
    return deepcopy(value, memo)


@dataclass
class ExecutionContext:
    """Execution metadata without Spark, persistence or global mutable state.

    Pipeline and component names are required. Defaults generate independent run
    and batch IDs; explicit non-empty IDs are preserved for replay. Metadata is
    copied on construction (mappings become dicts, Enums become owned values),
    excluded from repr, and always masked in to_dict(). Typed leaves are retained.
    Names/IDs must be safe labels, never credentials or raw source payloads.
    """

    pipeline_name: str
    component_name: str
    environment: str = Environment.DEV
    source_name: str | None = None
    run_id: str = field(default_factory=generate_run_id)
    batch_id: str = field(default_factory=generate_batch_id)
    start_time: datetime = field(default_factory=utc_now)
    metadata: dict[str, Any] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        for name in ("pipeline_name", "component_name", "run_id", "batch_id"):
            validate_non_empty_string(getattr(self, name), name)
        if self.source_name is not None:
            validate_non_empty_string(self.source_name, "source_name")
        validate_environment(self.environment)
        format_timestamp(self.start_time)
        self.start_time = self.start_time.astimezone(UTC)
        if not isinstance(self.metadata, Mapping):
            raise ValidationError("metadata must be a mapping.")
        # Validate safe output before retaining a detached copy of caller metadata.
        to_json_serializable(mask_sensitive_values(self.metadata))
        try:
            self.metadata = _snapshot_metadata(self.metadata, {})
        except Exception:
            # Opaque copy protocols can raise any ordinary exception. Keep this
            # boundary limited to snapshotting; process-control exceptions propagate.
            raise ValidationError(
                "metadata contains a value that cannot be independently copied."
            ) from None

    def to_dict(self) -> dict[str, Any]:
        """Return a detached JSON-compatible diagnostic dictionary with redaction."""
        return to_json_serializable(
            {
                "run_id": self.run_id,
                "batch_id": self.batch_id,
                "pipeline_name": self.pipeline_name,
                "component_name": self.component_name,
                "source_name": self.source_name,
                "environment": self.environment,
                "start_time": self.start_time,
                "metadata": mask_sensitive_values(self.metadata),
            }
        )
