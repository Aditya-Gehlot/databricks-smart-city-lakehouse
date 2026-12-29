"""Structured evaluation metrics, without source record payloads."""

from dataclasses import asdict, dataclass
from datetime import datetime

from lakehouse_framework.common.helpers import to_json_serializable


@dataclass(frozen=True)
class RuleResult:
    name: str
    type: str
    action: str
    total_records: int
    failed_records: int
    pass_percentage: float
    threshold_breached: bool


@dataclass(frozen=True)
class QualityMetrics:
    evaluation_id: str
    run_id: str
    batch_id: str
    environment: str
    dataset_name: str
    evaluated_at: datetime
    configuration_version: str
    configuration_hash: str
    total_records: int
    passed_records: int
    failed_records: int
    accepted_records: int
    quarantined_records: int
    warning_records: int
    held_records: int
    pass_percentage: float
    status: str

    def to_dict(self):
        return to_json_serializable(asdict(self))
