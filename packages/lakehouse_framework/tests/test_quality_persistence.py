"""Persistence contracts and safe lifecycle decisions without a fake Spark engine."""

from unittest.mock import Mock, patch

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.helpers import utc_now
from lakehouse_framework.ingestion.remediation import ManagedQuarantineStore, validate_transition
from lakehouse_framework.monitoring.operations import DeltaOperationStore
from lakehouse_framework.quality.engine import QualityResult
from lakehouse_framework.quality.metrics import QualityMetrics, RuleResult
from lakehouse_framework.quality.persistence import DeltaQualityStore


def result():
    metrics = QualityMetrics(
        "evaluation",
        "run",
        "batch",
        "dev",
        "inventory",
        utc_now(),
        "1",
        "hash",
        3,
        2,
        1,
        2,
        1,
        0,
        0,
        200 / 3,
        "partial_success",
    )
    return QualityResult(
        None,
        None,
        None,
        (RuleResult("id", "not_null", "quarantine", 3, 1, 200 / 3, True),),
        metrics,
    )


def test_metrics_persist_independent_execution_and_rule_identities():
    spark = Mock()
    store = DeltaQualityStore(spark, "dev.audit.quality", "dev.audit.rules")
    with patch("lakehouse_framework.quality.persistence.merge_frame") as merge:
        store.save(result())
    assert [v.args[2:] for v in merge.call_args_list] == [
        ("dev.audit.quality", ["evaluation_id"]),
        ("dev.audit.rules", ["evaluation_id", "name"]),
    ]
    row = spark.createDataFrame.call_args_list[0].args[0][0]
    assert row["evaluation_id"] == "evaluation" and row["total_records"] == 3
    with pytest.raises(ValidationError):
        store.save({})


@pytest.mark.parametrize(
    "old,new,valid",
    [
        ("PENDING", "CORRECTED", True),
        ("CORRECTED", "REPLAY_REQUESTED", True),
        ("REPLAY_REQUESTED", "RESOLVED", True),
        ("REPLAY_REQUESTED", "RECONCILIATION_REQUIRED", True),
        ("PENDING", "RESOLVED", False),
        ("RESOLVED", "REPLAY_REQUESTED", False),
        ("RECONCILIATION_REQUIRED", "CORRECTED", False),
        ("unknown", "PENDING", False),
    ],
)
def test_quarantine_transitions(old, new, valid):
    if valid:
        validate_transition(old, new)
    else:
        with pytest.raises(ValidationError):
            validate_transition(old, new)


def test_operation_evidence_excludes_record_payloads_and_is_append_only():
    store = DeltaOperationStore(Mock(), "dev.audit.operations")
    store._append = Mock()
    context = ExecutionContext("p", "c")
    store.record("op", "inventory", "dev.silver.inventory", context, 0, "INTENT", {"records": 3})
    row = store._append.call_args.args[0][0]
    assert row["phase"] == "INTENT" and row["run_id"] == context.run_id
    for phase, payload in [("DELETE", {}), ("INTENT", {"record": {"private": "value"}})]:
        with pytest.raises(ValidationError):
            store.record("op", "d", "t", context, 0, phase, payload)


def test_retrieval_requires_bounded_explicit_selection():
    store = ManagedQuarantineStore(Mock(), "dev.quarantine.records", "dev.quarantine.events")
    for selection in ([], ["invalid"], ["a" * 64] * 101, "a" * 64):
        with pytest.raises(ValidationError):
            store.retrieve(selection)
    with pytest.raises(ValidationError):
        store.replay("a" * 64, authorized=False, pipeline=None, configuration=None, context=None)
