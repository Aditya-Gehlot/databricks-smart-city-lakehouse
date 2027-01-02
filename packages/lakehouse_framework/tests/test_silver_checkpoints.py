import json

import pytest

from lakehouse_framework.transformations.incremental import completed_operation


@pytest.mark.parametrize(
    "phases,expected",
    [
        ([], False),
        (["INTENT"], False),
        (["INTENT", "COMPLETE"], False),
        (["INTENT", "SILVER", "AUDIT", "RECONCILIATION_REQUIRED"], False),
        (["INTENT", "METRICS", "QUARANTINE", "SILVER", "AUDIT", "COMPLETE"], True),
    ],
)
def test_checkpoint_requires_durable_success(phases, expected):
    rows = [{"phase": p, "evidence_json": "{}"} for p in phases]
    assert completed_operation(rows) == expected


def test_closed_failure_never_consumes_checkpoint():
    rows = [{"phase": p, "evidence_json": "{}"} for p in ["SILVER", "AUDIT", "COMPLETE"]]
    rows[-1]["evidence_json"] = json.dumps({"failure_type": "DataQualityError"})
    assert not completed_operation(rows)
