"""Evidence classification is deliberately conservative and independent of Spark."""

import pytest

from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.monitoring.reconciliation import _limit, classify_operation


def identity(phase="AUDIT"):
    return dict(
        operation_id="op",
        dataset_name="inventory",
        destination="dev.silver.inventory",
        run_id="run",
        batch_id="batch",
        phase=phase,
    )


def test_only_complete_evidence_can_finalize_without_rewriting_data():
    observed = dict(
        metrics_match=True,
        destination_matches=True,
        audit_matches=True,
        quarantine_proven=True,
        destination_exists=True,
        destination_operation_records=3,
    )
    phases = ["INTENT", "METRICS", "QUARANTINE", "SILVER", "AUDIT"]
    result = classify_operation(identity(), {"selected": 3}, observed, phases)
    assert (
        result.automated_recovery_safe
        and result.classification == "OUTPUTS_COMMITTED_FINALIZATION_MISSING"
    )
    assert result.to_dict()["run_id"] == "run"
    for key in ("metrics_match", "destination_matches", "audit_matches", "quarantine_proven"):
        assert not classify_operation(
            identity(), {}, {**observed, key: False}, phases
        ).automated_recovery_safe
    assert not classify_operation(
        identity("RECONCILIATION_REQUIRED"), {}, observed, phases
    ).automated_recovery_safe
    assert not classify_operation(identity(), {}, observed, phases[:-1]).automated_recovery_safe


@pytest.mark.parametrize(
    "phase,observed,expected",
    [
        ("COMPLETE", {}, "COMPLETE"),
        ("INTENT", {"destination_exists": False}, "OUTPUT_MISSING"),
        ("SILVER", {"destination_matches": False}, "COUNT_OR_IDENTITY_MISMATCH"),
        ("AUDIT", {}, "INSUFFICIENT_EVIDENCE"),
    ],
)
def test_known_failure_classifications(phase, observed, expected):
    assert classify_operation(identity(phase), {}, observed, []).classification == expected


@pytest.mark.parametrize("value", [0, -1, 1001, True, None, "10"])
def test_bounded_diagnostic_collection(value):
    with pytest.raises(ValidationError):
        _limit(value)
