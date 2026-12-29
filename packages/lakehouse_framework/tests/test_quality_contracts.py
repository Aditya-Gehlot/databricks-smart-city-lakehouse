"""Quality configuration and extension contracts without Spark."""

import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.quality import QualityConfig, QualityRule, RuleRegistry
from lakehouse_framework.quality.models import supported_type


@pytest.mark.parametrize("action", ["warn", "WARN", "quarantine", "QUARANTINE", "FAIL"])
def test_actions_roundtrip_and_owned_parameters(action):
    raw = {
        "name": "valid_category",
        "type": "allowed_values",
        "column": "category",
        "action": action,
        "values": ["A", "B"],
    }
    rule = QualityRule.from_dict(raw)
    raw["values"].append("C")
    assert rule.parameters["values"] == ["A", "B"]
    assert QualityRule.from_dict(rule.to_dict()).to_dict() == rule.to_dict()
    assert "category" not in repr(rule)


@pytest.mark.parametrize(
    "change",
    [
        {"name": ""},
        {"name": "bad name"},
        {"type": "unknown"},
        {"action": "skip"},
        {"ignore_nulls": "true"},
        {"max_failures": -1},
        {"max_failures": True},
        {"max_failure_percentage": 101},
        {"max_failure_percentage": float("nan")},
        {"unknown": 1},
        {"column": None},
        {"columns": ["x"]},
    ],
)
def test_invalid_common_rule_configuration(change):
    raw = {"name": "required", "type": "not_null", "column": "id"}
    raw.update(change)
    with pytest.raises(ConfigurationError):
        QualityRule.from_dict(raw)


@pytest.mark.parametrize(
    "rule",
    [
        {"type": "range"},
        {"type": "range", "minimum": 10, "maximum": 1},
        {"type": "range", "minimum": True},
        {"type": "length", "maximum": -1},
        {"type": "regex", "pattern": "["},
        {"type": "allowed_values", "values": []},
        {"type": "allowed_values", "values": [None]},
        {"type": "type", "data_type": "int; DROP TABLE"},
        {"type": "timestamp", "format": ""},
        {"type": "compare", "other_column": "x", "operator": "eval"},
        {"type": "reference", "reference_dataset": "lookup"},
        {"type": "not_null", "allow_blank": 1},
    ],
)
def test_rule_specific_invalid_parameters(rule):
    with pytest.raises(ConfigurationError):
        QualityRule.from_dict({"name": "rule", "column": "id", **rule})


def test_composite_keys_and_threshold_semantics():
    rule = QualityRule.from_dict(
        {
            "name": "key",
            "type": "composite_unique",
            "columns": ["a", "b"],
            "action": "FAIL",
            "max_failure_percentage": 10,
        }
    )
    assert rule.max_failures is None and rule.columns == ("a", "b")
    with pytest.raises(ConfigurationError):
        QualityRule.from_dict({"name": "key", "type": "composite_unique", "columns": ["a", "a"]})
    with pytest.raises(ConfigurationError):
        QualityRule.from_dict({"name": "key", "type": "composite_unique", "columns": ["a"]})


def test_configuration_validation_and_roundtrip():
    config = QualityConfig.from_dict(
        {"version": "quality-1", "rules": [{"name": "id", "type": "not_null", "column": "id"}]}
    )
    assert QualityConfig.from_dict(config.to_dict()).to_dict() == config.to_dict()
    with pytest.raises(ConfigurationError):
        QualityConfig((config.rules[0], config.rules[0]))
    for value in [[], {"rules": {}}, {"unexpected": True}, {"version": 1}]:
        with pytest.raises(ConfigurationError):
            QualityConfig.from_dict(value)
    assert supported_type("decimal(10,2)") == "decimal(10,2)"
    for value in [None, "decimal(2,3)", "decimal(39,0)"]:
        with pytest.raises(ConfigurationError):
            supported_type(value)


def test_registry_rejects_replacement_and_untrusted_expression():
    registry = RuleRegistry()
    for name, factory in [
        ("not_null", lambda *_: None),
        ("bad name", lambda *_: None),
        ("custom_no_callable", "eval(code)"),
    ]:
        with pytest.raises(ConfigurationError):
            registry.register(name, factory)
