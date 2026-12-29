"""Count-level reconciliation; never claims row-by-row equality."""

from dataclasses import asdict, dataclass
from datetime import datetime

from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.helpers import generate_run_id, to_json_serializable, utc_now
from lakehouse_framework.common.validators import validate_non_negative_integer
from lakehouse_framework.ingestion.tracking import FileAttempt


@dataclass(frozen=True)
class ReconciliationRecord:
    reconciliation_id: str
    attempt_id: str
    run_id: str
    batch_id: str
    environment: str
    dataset_name: str
    source_records: int | None
    parsed_records: int | None
    accepted_records: int | None
    rejected_records: int | None
    bronze_records: int | None
    quarantine_records: int | None
    bronze_difference: int | None
    quarantine_difference: int | None
    processing_status: str
    status: str
    reconciled_at: datetime
    level: str = "count"

    def to_dict(self):
        return to_json_serializable(asdict(self))


def reconcile_counts(
    attempt: FileAttempt,
    *,
    bronze_records: int | None,
    quarantine_records: int | None,
    metadata_valid: bool = True,
) -> ReconciliationRecord:
    for value in (bronze_records, quarantine_records):
        if value is not None:
            validate_non_negative_integer(value, "destination count")
    counts = (
        attempt.source_records,
        attempt.parsed_records,
        attempt.accepted_records,
        attempt.rejected_records,
        bronze_records,
        quarantine_records,
    )
    missing = not metadata_valid or any(v is None for v in counts)
    bd = (
        None
        if attempt.accepted_records is None or bronze_records is None
        else bronze_records - attempt.accepted_records
    )
    qd = (
        None
        if attempt.rejected_records is None or quarantine_records is None
        else quarantine_records - attempt.rejected_records
    )
    status = "MISSING_METADATA" if missing else ("MATCHED" if bd == 0 and qd == 0 else "MISMATCH")
    return ReconciliationRecord(
        generate_run_id(),
        attempt.attempt_id,
        attempt.run_id,
        attempt.batch_id,
        attempt.environment,
        attempt.dataset_name,
        *counts,
        bd,
        qd,
        attempt.status,
        status,
        utc_now(),
    )


class InMemoryReconciliationStore:
    def __init__(self):
        self.records: list[ReconciliationRecord] = []

    def write(self, record):
        if not isinstance(record, ReconciliationRecord):
            raise ValidationError("Reconciliation store requires a structured record.")
        self.records.append(record)
