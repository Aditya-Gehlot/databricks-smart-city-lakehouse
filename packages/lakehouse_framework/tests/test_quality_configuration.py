"""Quality extensions retain the existing configuration merge behavior."""

import json

import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import ConfigurationManager, SourceConfig, validate_configuration
from lakehouse_framework.transformations import Transformation, TransformationConfig


def configuration():
    return {
        "name": "inventory",
        "source": {"type": "table", "table": "dev.bronze.inventory"},
        "destination": {"table": "dev.silver.inventory", "write_mode": "merge"},
        "environment": {"name": "dev"},
        "quality": {"rules": [{"name": "id_required", "type": "not_null", "column": "id"}]},
        "transformations": {"operations": [{"name": "trim", "type": "trim", "column": "id"}]},
    }


def test_configuration_owns_nested_contracts_and_legacy_shape():
    raw = configuration()
    model = validate_configuration(raw)
    raw["quality"]["rules"][0]["column"] = "changed"
    assert model.quality.rules[0].column == "id"
    assert validate_configuration(model.to_dict()) == model
    assert "table" not in SourceConfig(type="file", path="/tmp/files", format="csv").to_dict()
    assert "inventory" not in repr(model)


@pytest.mark.parametrize("extension", ["json", "yaml"])
def test_configuration_manager_preserves_precedence(tmp_path, extension):
    raw = configuration()
    path = tmp_path / ("inventory." + extension)
    if extension == "yaml":
        yaml = pytest.importorskip("yaml")
        path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    else:
        path.write_text(json.dumps(raw), encoding="utf-8")
    model = ConfigurationManager().load(
        path, environment="dev", runtime_overrides={"quality": {"version": "runtime"}}
    )
    assert model.quality.version == "runtime" and len(model.quality.rules) == 1


@pytest.mark.parametrize(
    "settings",
    [
        {"type": "table", "table": "bad"},
        {"type": "table", "table": "d.b.t", "path": "/tmp"},
        {"type": "file", "table": "d.b.t", "path": "/tmp", "format": "csv"},
        {"type": "table", "table": "d.b.t", "options": {"x": 1}},
    ],
)
def test_invalid_table_sources(settings):
    with pytest.raises(ConfigurationError):
        SourceConfig.from_dict(settings)


@pytest.mark.parametrize(
    "raw",
    [
        {"name": "x", "type": "eval", "expression": "x"},
        {"name": "x", "type": "trim", "column": "_lh_run_id"},
        {"name": "x", "type": "rename", "mapping": {"a": "b", "c": "B"}},
        {"name": "x", "type": "cast", "column": "a", "data_type": "map<string,int>"},
        {"name": "x", "type": "cast", "column": "a", "data_type": "int", "invalid_action": "drop"},
        {"name": "x", "type": "case", "column": "a", "case": "title"},
        {"name": "x", "type": "null_values", "column": "a", "values": []},
        {"name": "x", "type": "date", "column": "a", "format": ""},
        {"name": "x", "type": "derive", "column": "b", "columns": ["a"], "operation": "add"},
        {"name": "x", "type": "select", "columns": []},
    ],
)
def test_invalid_transformations(raw):
    with pytest.raises(ConfigurationError):
        Transformation.from_dict(raw)


def test_dedup_configuration_and_duplicate_operations():
    with pytest.raises(ConfigurationError):
        TransformationConfig(keys=("id",))
    op = Transformation("trim", "trim", {"column": "id"})
    with pytest.raises(ConfigurationError):
        TransformationConfig(operations=(op, op))
