"""Pure Python execution lifecycle records; persistence is explicitly injected."""

import json
import math
from dataclasses import asdict, dataclass, field
from datetime import datetime
from time import monotonic
from typing import Protocol

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.constants import ExecutionStatus
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.helpers import (
    format_timestamp,
    generate_run_id,
    mask_sensitive_values,
    to_json_serializable,
    utc_now,
)
from lakehouse_framework.common.validators import (
    validate_environment,
    validate_non_empty_string,
    validate_non_negative_integer,
)


@dataclass(frozen=True)
class AuditRecord:
    event_id: str
    run_id: str
    batch_id: str
    dataset_name: str
    component: str
    environment: str
    status: str
    started_at: datetime
    completed_at: datetime | None = None
    duration_seconds: float | None = None
    processed_records: int | None = None
    successful_records: int | None = None
    rejected_records: int | None = None
    failure_type: str | None = None
    metadata_json: str = field(default="{}", repr=False)

    def __post_init__(self) -> None:
        for name in ("event_id", "run_id", "batch_id", "dataset_name", "component"):
            validate_non_empty_string(getattr(self, name), name)
        validate_environment(self.environment)
        if self.status not in {"running", "success", "partial_success", "failed"}:
            raise ValidationError("Unsupported audit lifecycle status.")
        format_timestamp(self.started_at)
        counts = (self.processed_records, self.successful_records, self.rejected_records)
        if any(value is not None for value in counts):
            for value in counts:
                validate_non_negative_integer(value, "record count")
            if self.processed_records != self.successful_records + self.rejected_records:
                raise ValidationError("Processed count must equal successful plus rejected counts.")
        if self.status == ExecutionStatus.RUNNING:
            if self.completed_at is not None or self.duration_seconds is not None:
                raise ValidationError("Running records cannot have completion fields.")
        else:
            if self.completed_at is None or self.duration_seconds is None:
                raise ValidationError("Terminal audit records require completion fields.")
            format_timestamp(self.completed_at)
            if (
                not isinstance(self.duration_seconds, (float, int))
                or isinstance(self.duration_seconds, bool)
                or not math.isfinite(self.duration_seconds)
                or self.completed_at < self.started_at
                or self.duration_seconds < 0
            ):
                raise ValidationError("Audit completion fields must be finite and chronological.")
        if self.status in {ExecutionStatus.SUCCESS, ExecutionStatus.PARTIAL_SUCCESS}:
            if self.processed_records is None:
                raise ValidationError("Successful executions require record counts.")
            if (self.status == ExecutionStatus.PARTIAL_SUCCESS) != bool(self.rejected_records):
                raise ValidationError("Audit status must agree with rejected record count.")
        if (self.status == ExecutionStatus.FAILED) != (self.failure_type is not None):
            raise ValidationError("Only failed records require a failure type.")
        metadata = json.loads(self.metadata_json)
        if not isinstance(metadata, dict):
            raise ValidationError("Audit metadata must be a JSON object.")
        object.__setattr__(
            self,
            "metadata_json",
            json.dumps(to_json_serializable(mask_sensitive_values(metadata)), allow_nan=False),
        )

    def to_dict(self) -> dict:
        return to_json_serializable(asdict(self))


class AuditSink(Protocol):
    def write(self, record: AuditRecord) -> None: ...


class InMemoryAuditSink:
    def __init__(self) -> None:
        self._records: list[AuditRecord] = []

    @property
    def records(self) -> tuple[AuditRecord, ...]:
        return tuple(self._records)

    def write(self, record: AuditRecord) -> None:
        if not isinstance(record, AuditRecord):
            raise ValidationError("Audit sink requires an AuditRecord.")
        self._records.append(record)


class AuditExecution:
    """One start and one terminal event per instance, with correlated identifiers."""

    def __init__(
        self,
        context: ExecutionContext,
        dataset_name: str,
        sink: AuditSink | None = None,
    ) -> None:
        validate_non_empty_string(dataset_name, "dataset name")
        self._context = context.to_dict()
        self._dataset = dataset_name
        self._sink = InMemoryAuditSink() if sink is None else sink
        self._started: datetime | None = None
        self._clock: float | None = None
        self._terminal = False

    def _record(self, status: str, **values) -> AuditRecord:
        context = self._context
        return AuditRecord(
            event_id=generate_run_id(),
            run_id=context["run_id"],
            batch_id=context["batch_id"],
            dataset_name=self._dataset,
            component=context["component_name"],
            environment=context["environment"],
            started_at=self._started,
            status=status,
            metadata_json=json.dumps(context["metadata"], allow_nan=False),
            **values,
        )

    def start(self) -> AuditRecord:
        if self._started is not None:
            raise ValidationError("Audit execution has already started.")
        self._started = utc_now()
        self._clock = monotonic()
        record = self._record(ExecutionStatus.RUNNING)
        self._sink.write(record)
        return record

    def _finish(self, status: str, **values) -> AuditRecord:
        if self._started is None or self._terminal:
            raise ValidationError("Audit execution must be running before completion.")
        record = self._record(
            status,
            completed_at=utc_now(),
            duration_seconds=max(0.0, monotonic() - self._clock),
            **values,
        )
        self._sink.write(record)
        self._terminal = True
        return record

    def complete(self, processed_records: int, *, rejected_records: int = 0) -> AuditRecord:
        validate_non_negative_integer(processed_records, "processed records")
        validate_non_negative_integer(rejected_records, "rejected records")
        return self._finish(
            ExecutionStatus.PARTIAL_SUCCESS if rejected_records else ExecutionStatus.SUCCESS,
            processed_records=processed_records,
            successful_records=processed_records - rejected_records,
            rejected_records=rejected_records,
        )

    def fail(self, error: BaseException) -> AuditRecord:
        if not isinstance(error, BaseException):
            raise ValidationError("Audit failure requires an exception.")
        return self._finish(ExecutionStatus.FAILED, failure_type=type(error).__name__)
