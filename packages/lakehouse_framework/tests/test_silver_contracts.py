"""Project contracts and preflight checks independent of Databricks."""

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import validate_configuration
from lakehouse_framework.transformations.silver import SilverPipeline


def fixtures():
    return Path(__file__).resolve().parents[3] / "projects/smart_city/configs/datasets"


@pytest.mark.parametrize("name", ["nyc_taxi", "nyc_311_synthetic", "nyc_311_public"])
def test_project_canonical_schema_identity_and_classification(name):
    raw = json.loads((fixtures() / (name + "_silver.json")).read_text())
    model = validate_configuration(raw)
    assert model.transformations.keys == (
        model.execution.parameters["silver"]["payload_columns"][0],
    )
    assert model.metadata["classification"] == (
        "genuine_public_data" if name.endswith("public") else "synthetic"
    )
    assert validate_configuration(model.to_dict()) == model


def test_silver_rejects_invalid_execution_before_any_write():
    raw = json.loads((fixtures() / "nyc_taxi_silver.json").read_text())
    raw["destination"]["write_mode"] = "append"
    cfg = validate_configuration(raw)
    # Pure contract is checked before importing Spark by the public method.
    pipeline = SilverPipeline(
        Mock(),
        quality_store=Mock(),
        quarantine_store=Mock(),
        operation_store=Mock(),
        audit_sink=Mock(),
    )
    with pytest.raises(ConfigurationError):
        pipeline.run(cfg, ExecutionContext("p", "c"))


@pytest.mark.parametrize(
    "policy",
    [
        None,
        [],
        {},
        {"policy_version": True, "payload_columns": ["id"]},
        {"policy_version": 1, "payload_columns": ["id", "id"]},
        {"policy_version": 1, "payload_columns": [1]},
        {"policy_version": 1, "payload_columns": []},
    ],
)
def test_silver_policy_preflight_rejects_bad_contracts(policy):
    raw = json.loads((fixtures() / "nyc_taxi_silver.json").read_text())
    raw["execution"]["parameters"]["silver"] = policy
    cfg = validate_configuration(raw)
    operations = Mock()
    pipeline = SilverPipeline(
        Mock(),
        quality_store=Mock(),
        quarantine_store=Mock(),
        operation_store=operations,
        audit_sink=Mock(),
    )
    with pytest.raises(ConfigurationError):
        pipeline.run(cfg, ExecutionContext("p", "c"))
    operations.record.assert_not_called()
