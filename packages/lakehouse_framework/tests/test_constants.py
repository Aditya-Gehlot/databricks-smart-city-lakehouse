"""Enums are a stable serializable vocabulary, not Spark API adapters."""

import json

import pytest

from lakehouse_framework.common.constants import (
    DataLayer,
    DataQualityAction,
    Environment,
    ExecutionStatus,
    FileFormat,
    WriteMode,
)


@pytest.mark.parametrize(
    ("enum_class", "values"),
    [
        (FileFormat, {"csv", "json", "parquet", "xml", "text", "binary", "pdf"}),
        (
            ExecutionStatus,
            {"pending", "running", "success", "failed", "partial_success", "skipped"},
        ),
        (DataQualityAction, {"warn", "quarantine", "fail"}),
        (WriteMode, {"append", "errorifexists", "overwrite", "merge"}),
        (DataLayer, {"landing", "bronze", "silver", "gold"}),
        (Environment, {"dev", "test", "prod"}),
    ],
)
def test_enum_values_and_json_round_trip(enum_class, values):
    assert {item.value for item in enum_class} == values
    for item in enum_class:
        assert json.loads(json.dumps(item)) == item.value
        assert str(item) == item.value
        assert enum_class(item.value) is item
