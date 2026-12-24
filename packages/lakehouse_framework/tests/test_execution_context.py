"""Execution context ownership, replay identity and safe serialization."""

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ValidationError


def test_defaults_are_independent_and_utc():
    first = ExecutionContext("pipeline", "reader")
    second = ExecutionContext("pipeline", "reader")
    assert first.run_id != second.run_id
    assert first.batch_id != second.batch_id
    assert first.run_id != first.batch_id
    assert first.start_time.tzinfo is UTC
    assert first.environment == "dev"
    assert first.source_name is None
    first.metadata["count"] = 1
    assert second.metadata == {}


def test_explicit_replay_ids_and_non_utc_start_time():
    context = ExecutionContext(
        "pipeline",
        "reader",
        run_id="retry-1",
        batch_id="batch-1",
        source_name="source",
        environment="test",
        start_time=datetime(2026, 1, 1, 2, tzinfo=timezone(timedelta(hours=2))),
    )
    assert context.run_id == "retry-1"
    assert context.batch_id == "batch-1"
    assert context.start_time == datetime(2026, 1, 1, tzinfo=UTC)
    assert context.start_time.tzinfo is UTC


def test_metadata_is_owned_and_diagnostics_masked():
    metadata = {"credentials": {"token": "sensitive"}, "rows": [{"count": 2}]}
    context = ExecutionContext("pipeline", "reader", metadata=metadata)
    metadata["rows"][0]["count"] = 99
    result = context.to_dict()
    assert result["metadata"] == {"credentials": "[REDACTED]", "rows": [{"count": 2}]}
    assert "sensitive" not in json.dumps(result)
    assert "sensitive" not in repr(context)
    assert result["start_time"].endswith("Z")
    result["metadata"]["rows"][0]["count"] = 50
    assert context.metadata["rows"][0]["count"] == 2


@pytest.mark.parametrize(
    "overrides",
    [
        {"pipeline_name": ""},
        {"component_name": "   "},
        {"run_id": None},
        {"run_id": ""},
        {"batch_id": " "},
        {"source_name": ""},
        {"environment": "DEV"},
        {"metadata": []},
        {"metadata": {"object": object()}},
        {"start_time": datetime(2026, 1, 1)},
        {"start_time": None},
        {"metadata": {1: "value"}},
    ],
)
def test_invalid_context_inputs(overrides):
    fields = {"pipeline_name": "pipeline", "component_name": "reader", **overrides}
    with pytest.raises(ValidationError):
        ExecutionContext(**fields)


def test_opaque_secret_is_masked_before_serialization():
    context = ExecutionContext("pipeline", "reader", metadata={"token": b"secret"})
    assert context.to_dict()["metadata"] == {"token": "[REDACTED]"}
