"""Public model contracts, unknown fields, safe errors and independent snapshots."""

import json
import traceback
from copy import deepcopy
from types import MappingProxyType

import pytest

from lakehouse_framework.common.constants import Environment, FileFormat, WriteMode
from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import (
    DatasetConfig,
    DestinationConfig,
    EnvironmentConfig,
    ExecutionConfig,
    SecretReference,
    SourceConfig,
    validate_configuration,
)


@pytest.fixture
def valid():
    return {
        "name": "unrelated_inventory",
        "environment": {"name": "test"},
        "source": {"type": "file", "path": "/tmp/inventory.csv", "format": "csv"},
        "destination": {"table": "inventory_test.raw.records"},
    }


def test_valid_model_defaults_round_trip_and_ownership(valid):
    valid["source"]["options"] = {"nested": [{"count": 1}], "api_token": "SYNTHETIC_SECRET"}
    model = validate_configuration(valid)
    assert model.name == "unrelated_inventory"
    assert model.destination.write_mode == "append"
    assert model.execution.enabled is True
    assert model.execution.parameters == model.environment.parameters == model.metadata == {}
    valid["source"]["options"]["nested"][0]["count"] = 2
    assert model.source.options["nested"][0]["count"] == 1
    output = model.to_dict()
    assert validate_configuration(output).to_dict() == output
    output["source"]["options"]["nested"][0]["count"] = 3
    assert model.source.options["nested"][0]["count"] == 1
    assert model.to_diagnostics()["source"]["options"]["api_token"] == "[REDACTED]"
    assert "SYNTHETIC" not in repr(model) + repr(model.source)
    json.dumps(model.to_diagnostics(), allow_nan=False)


def test_api_source_and_structured_secret_round_trip():
    secret = SecretReference("example_scope", "example_key")
    source = SourceConfig(
        "api", url="https://api.example.invalid/records", method="POST", authentication=secret
    )
    assert source.to_dict()["authentication"] == {
        "secret_ref": {"scope": "example_scope", "key": "example_key"}
    }
    assert SourceConfig.from_dict(source.to_dict()).authentication == secret
    assert source.to_diagnostics()["authentication"] == {"secret_ref": "[REDACTED]"}
    assert repr(secret) == "SecretReference()"


@pytest.mark.parametrize("format", list(FileFormat))
def test_all_current_file_formats_are_configuration_labels(format):
    assert SourceConfig("file", path="/tmp/data", format=format).format == format


@pytest.mark.parametrize("mode", list(WriteMode))
def test_all_write_intentions(mode):
    assert DestinationConfig("a.b.c", mode).write_mode == mode


@pytest.mark.parametrize("environment", list(Environment))
def test_environment_contract(environment):
    assert EnvironmentConfig(environment).name == environment


@pytest.mark.parametrize("field", ["name", "source", "destination", "environment"])
def test_required_root_fields(valid, field):
    del valid[field]
    with pytest.raises(ConfigurationError, match="missing or unknown"):
        validate_configuration(valid)


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        (None, "name", ""),
        (None, "name", 1),
        (None, "name", None),
        (None, "source", []),
        (None, "destination", None),
        (None, "environment", "dev"),
        (None, "execution", []),
        (None, "metadata", []),
        (None, "unknown", "SYNTHETIC_SECRET"),
        ("source", "type", "database"),
        ("source", "type", []),
        ("source", "path", ""),
        ("source", "path", "https://host/file"),
        ("source", "format", "CSV"),
        ("source", "format", None),
        ("source", "options", []),
        ("source", "url", "https://example.invalid"),
        ("source", "method", "POST"),
        ("source", "authentication", "SYNTHETIC_SECRET"),
        ("source", "unknown", True),
        ("destination", "table", "a.b"),
        ("destination", "table", "a.b.c;DROP"),
        ("destination", "write_mode", "invalid"),
        ("destination", "write_mode", []),
        ("destination", "options", None),
        ("destination", "unknown", True),
        ("environment", "name", "production"),
        ("environment", "name", None),
        ("environment", "parameters", []),
        ("environment", "unknown", True),
    ],
)
def test_invalid_nested_configuration_is_safe(valid, section, field, value):
    target = valid if section is None else valid[section]
    target[field] = value
    with pytest.raises(ConfigurationError) as captured:
        validate_configuration(valid)
    assert "SYNTHETIC" not in "".join(traceback.format_exception(captured.value))


@pytest.mark.parametrize(
    "url",
    [
        None,
        "",
        1,
        "ftp://host/data",
        "https:///data",
        "https://user:secret@host/data",
        "https://host/data?token=SYNTHETIC",
        "https://host/data#fragment",
        "https://host\n/data",
        "https://host:bad/data",
        "https://host:0/data",
        "https://[broken/data",
        r"https://host\data",
    ],
)
def test_invalid_api_urls(url):
    with pytest.raises(ConfigurationError):
        SourceConfig("api", url=url)


@pytest.mark.parametrize(
    "overrides",
    [
        {"path": "/tmp/file"},
        {"format": "json"},
        {"method": "DELETE"},
        {"method": None},
        {"authentication": {"token": "SYNTHETIC"}},
    ],
)
def test_api_structure_rejects_unimplemented_or_mixed_contracts(overrides):
    with pytest.raises(ConfigurationError):
        SourceConfig("api", url="https://api.example.invalid/records", **overrides)


@pytest.mark.parametrize(
    "value",
    [
        None,
        [],
        {},
        {"secret_ref": None},
        {"secret_ref": {"scope": "scope"}},
        {"secret_ref": {"scope": "", "key": "key"}},
        {"secret_ref": {"scope": "scope", "key": None}},
        {"secret_ref": {"scope": "scope", "key": "key", "token": "SYNTHETIC"}},
        {"secret_ref": {"scope": "scope", "key": "key"}, "extra": True},
    ],
)
def test_secret_reference_structure(value):
    with pytest.raises(ConfigurationError):
        SecretReference.from_dict(value)


@pytest.mark.parametrize("enabled", [1, 0, "true", None, []])
def test_execution_requires_real_boolean(enabled):
    with pytest.raises(ConfigurationError):
        ExecutionConfig(enabled=enabled)


def test_execution_and_direct_models_own_parameters(valid):
    parameters = MappingProxyType({"rows": [{"count": 1}]})
    execution = ExecutionConfig(False, parameters)
    source = SourceConfig("file", path="/tmp/data.csv", format="csv", options={"count": 1})
    first = DatasetConfig(
        "example", source, DestinationConfig("a.b.c"), EnvironmentConfig("dev"), execution
    )
    second = DatasetConfig(
        "example", source, DestinationConfig("a.b.c"), EnvironmentConfig("dev"), execution
    )
    first.source.options["count"] = 2
    first.execution.parameters["rows"][0]["count"] = 2
    assert source.options["count"] == second.source.options["count"] == 1
    assert second.execution.parameters["rows"][0]["count"] == 1
    assert parameters["rows"][0]["count"] == 1
    assert first.execution.enabled is False


@pytest.mark.parametrize("position", ["source", "destination", "environment", "execution"])
def test_direct_dataset_construction_requires_typed_nested_models(position):
    values = {
        "name": "sample",
        "source": SourceConfig("file", path="/tmp/data.csv", format="csv"),
        "destination": DestinationConfig("a.b.c"),
        "environment": EnvironmentConfig("dev"),
        "execution": ExecutionConfig(),
    }
    values[position] = {}
    with pytest.raises(ConfigurationError, match="nested fields"):
        DatasetConfig(**values)


def test_missing_nested_required_fields(valid):
    for section in ("source", "destination", "environment"):
        value = deepcopy(valid)
        value[section] = {}
        with pytest.raises(ConfigurationError):
            validate_configuration(value)
    with pytest.raises(ConfigurationError):
        ExecutionConfig.from_dict({"unexpected": True})
