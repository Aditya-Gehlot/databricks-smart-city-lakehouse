"""Deterministic merging, environment isolation, examples and unrelated-project reuse."""

import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import MappingProxyType

import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import (
    ConfigurationLoader,
    ConfigurationManager,
    merge_configurations,
    select_environment,
)


def base_configuration():
    return {
        "name": "independent_inventory",
        "source": {"type": "file", "path": "/tmp/records.csv", "format": "csv"},
        "destination": {"table": "inventory.raw.records"},
    }


def test_recursive_precedence_list_null_type_changes_and_ownership():
    base = {"nested": {"count": 1, "keep": True}, "items": [{"x": 1}], "scalar": 1, "replace": {}}
    environment = {"nested": {"count": 2}, "items": [2], "scalar": {"new": True}, "replace": None}
    runtime = {"nested": {"count": 3}, "items": []}
    result = merge_configurations(base, environment, runtime)
    assert result == {
        "nested": {"count": 3, "keep": True},
        "items": [],
        "scalar": {"new": True},
        "replace": None,
    }
    result["nested"]["keep"] = False
    assert base["nested"]["keep"] is True
    assert merge_configurations(base, environment)["items"] == [2]
    assert merge_configurations({"x": None}, {"x": {"y": 1}}) == {"x": {"y": 1}}
    assert merge_configurations({"x": []}, {"x": 1}) == {"x": 1}
    assert merge_configurations() == {}


@pytest.mark.parametrize("layer", [None, [], 1, {1: "invalid"}, {"value": object()}])
def test_invalid_merge_layers(layer):
    with pytest.raises(ConfigurationError):
        merge_configurations({}, layer)


@pytest.mark.parametrize("environment", ["dev", "test", "prod"])
def test_explicit_environment_and_override_precedence(environment):
    overrides = {
        environment: {
            "environment": {"name": environment, "parameters": {"label": "template"}},
            "execution": {"parameters": {"count": 2}},
        }
    }
    manager = ConfigurationManager()
    value = manager.load(
        base_configuration(),
        environment=environment,
        environment_overrides=overrides,
        runtime_overrides={"execution": {"parameters": {"count": 3}}},
    )
    assert value.environment.name == environment
    assert value.execution.parameters["count"] == 3
    assert value.environment.parameters["label"] == "template"
    assert overrides[environment]["execution"]["parameters"]["count"] == 2


def test_environment_selection_does_not_load_unselected_sources(tmp_path):
    manager = ConfigurationManager()
    value = manager.load(
        base_configuration(),
        environment="dev",
        environment_overrides={"dev": {}, "prod": tmp_path / "not-read.json"},
    )
    assert value.environment.name == "dev"
    assert select_environment("dev", {"dev": {}}) == {}
    assert manager.load(base_configuration(), environment="prod").environment.name == "prod"


@pytest.mark.parametrize(
    ("environment", "overrides"),
    [
        ("production", None),
        ("DEV", None),
        (None, None),
        ("dev", []),
        ("prod", {"dev": {}}),
        ("dev", {}),
        ("dev", {"invalid": {}}),
        ("dev", {"dev": None}),
    ],
)
def test_environment_selection_has_no_fallback(environment, overrides):
    with pytest.raises(ConfigurationError):
        ConfigurationManager().load(
            base_configuration(), environment=environment, environment_overrides=overrides
        )


def test_environment_conflict_and_explicit_null_are_not_silently_replaced():
    for override in ({"environment": {"name": "prod"}}, {"environment": None}):
        with pytest.raises(ConfigurationError):
            ConfigurationManager().load(
                base_configuration(), environment="dev", runtime_overrides=override
            )


def test_json_file_end_to_end_and_repeated_concurrent_calls(tmp_path):
    base = base_configuration()
    path = tmp_path / "config.json"
    path.write_text(json.dumps(base), encoding="utf-8")
    manager = ConfigurationManager(ConfigurationLoader())
    first = manager.load(path, environment="test")
    first.source.options["new"] = [1]
    assert manager.load(path, environment="test").source.options == {}
    with ThreadPoolExecutor(max_workers=8) as executor:
        values = list(
            executor.map(
                lambda _: manager.load(MappingProxyType(base), environment="test"), range(32)
            )
        )
    values[0].metadata["rows"] = [1]
    assert all(value.metadata == {} for value in values[1:])


@pytest.mark.parametrize("dataset", ["nyc_taxi.yaml", "nyc_311.json"])
@pytest.mark.parametrize("environment", ["dev", "test", "prod"])
def test_smart_city_templates(dataset, environment):
    root = Path(__file__).resolve().parents[3] / "projects/smart_city/configs"
    loader = ConfigurationLoader()
    base = merge_configurations(
        loader.load(root / "base.json"), loader.load(root / "datasets" / dataset)
    )
    configuration = ConfigurationManager().load(
        base,
        environment=environment,
        environment_overrides={
            name: root / "environments" / f"{name}.json" for name in ("dev", "test", "prod")
        },
    )
    assert configuration.environment.name == environment
    assert configuration.metadata["template"] is True
    assert configuration.source.type == ("file" if dataset == "nyc_taxi.yaml" else "api")
    if environment == "prod":
        assert configuration.execution.enabled is False


def test_import_and_json_use_need_no_platforms_or_yaml(tmp_path):
    script = """
import importlib.abc
import socket
import sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'yaml','pyspark','databricks','boto3','azure','google'}:
            raise AssertionError('Unexpected platform import')
sys.meta_path.insert(0, Block())
socket.socket = lambda *a, **kw: (_ for _ in ()).throw(AssertionError('Unexpected network'))
from lakehouse_framework.config import ConfigurationManager
configuration = ConfigurationManager().load({'name':'bank_inventory',
    'source': {'type':'api','url':'https://example.invalid/records'},
    'destination': {'table':'bank_test.raw.inventory'}}, environment='test')
assert configuration.name == 'bank_inventory'
assert configuration.source.method == 'GET'
print('Independent configuration use passed')
"""
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "Independent configuration use passed" in result.stdout
