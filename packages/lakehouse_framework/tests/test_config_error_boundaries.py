"""External-operation failures must not become unsafe configuration diagnostics."""

import traceback
from collections.abc import Mapping

import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import (
    ConfigurationLoader,
    ConfigurationManager,
    merge_configurations,
    select_environment,
    validate_configuration,
)

DETAIL = "SYNTHETIC_CREDENTIAL_123"
ORDINARY = [RuntimeError, TypeError, KeyError, AttributeError, ConfigurationError]
CONTROLS = [KeyboardInterrupt, SystemExit, GeneratorExit]


def base_configuration():
    return {
        "name": "independent_inventory",
        "source": {"type": "file", "path": "/tmp/records.csv", "format": "csv"},
        "destination": {"table": "inventory.raw.records"},
        "environment": {"name": "test"},
    }


def assert_safe(error):
    assert DETAIL.lower() not in str(error).lower()
    assert DETAIL.lower() not in "".join(traceback.format_exception(error)).lower()


def load_yaml(entry, path):
    if entry == "loader":
        return ConfigurationLoader().load(path)
    return ConfigurationManager().load(path, environment="test")


@pytest.mark.parametrize("entry", ["loader", "manager"])
@pytest.mark.parametrize(
    "text",
    [
        f"api_token: !!bool {DETAIL}",
        "value: !!int ''",
        "value: !!float ''",
        f"value: !!timestamp {DETAIL}",
    ],
)
def test_yaml_constructor_reproductions_are_safe(tmp_path, entry, text):
    path = tmp_path / "configuration.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigurationError, match="YAML configuration") as captured:
        load_yaml(entry, path)
    assert_safe(captured.value)


@pytest.mark.parametrize("entry", ["loader", "manager"])
@pytest.mark.parametrize("error_type", ORDINARY + [ValueError])
def test_unexpected_yaml_failures_are_sanitized_once(tmp_path, monkeypatch, entry, error_type):
    import yaml

    failure = error_type(DETAIL)

    def fail(*args, **kwargs):
        raise failure

    monkeypatch.setattr(yaml, "load", fail)
    path = tmp_path / "configuration.yaml"
    path.write_text("value: 1", encoding="utf-8")
    with pytest.raises(ConfigurationError) as captured:
        load_yaml(entry, path)
    assert_safe(captured.value)
    assert captured.value.__context__ is failure


@pytest.mark.parametrize("entry", ["loader", "manager"])
@pytest.mark.parametrize("error_type", CONTROLS)
def test_yaml_process_controls_propagate(tmp_path, monkeypatch, entry, error_type):
    import yaml

    failure = error_type(DETAIL)

    def fail(*args, **kwargs):
        raise failure

    monkeypatch.setattr(yaml, "load", fail)
    path = tmp_path / "configuration.yaml"
    path.write_text("value: 1", encoding="utf-8")
    with pytest.raises(error_type) as captured:
        load_yaml(entry, path)
    assert captured.value is failure


def test_parser_replacement_error_is_not_trusted_by_class(tmp_path, monkeypatch):
    import yaml

    original = yaml.load
    failure = ConfigurationError(DETAIL)

    def replace_error(*args, **kwargs):
        try:
            return original(*args, **kwargs)
        except ConfigurationError:
            raise failure from None

    monkeypatch.setattr(yaml, "load", replace_error)
    path = tmp_path / "configuration.yaml"
    path.write_text("count: 1\ncount: 2", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="YAML configuration") as captured:
        ConfigurationLoader().load(path)
    assert_safe(captured.value)
    assert captured.value.__context__ is failure


class FailingIterator:
    def __init__(self, failure):
        self.failure = failure

    def __iter__(self):
        return self

    def __next__(self):
        raise self.failure


class ExternalMapping(Mapping):
    def __init__(self, stage, failure):
        self.stage = stage
        self.failure = failure

    def __iter__(self):
        if self.stage == "iteration":
            raise self.failure
        if self.stage == "iteration_next":
            return FailingIterator(self.failure)
        return iter(("test",))

    def __len__(self):
        raise AssertionError("Length evaluation is unnecessary")

    def __getitem__(self, key):
        if self.stage == "lookup":
            raise self.failure
        return {}

    def __contains__(self, key):
        if self.stage == "membership":
            raise self.failure
        return key == "test"

    def items(self):
        if self.stage == "items":
            raise self.failure
        if self.stage == "items_next":
            return FailingIterator(self.failure)
        return super().items()


def select(entry, overrides):
    if entry == "selector":
        return select_environment("test", overrides)
    return ConfigurationManager().load(
        base_configuration(), environment="test", environment_overrides=overrides
    )


@pytest.mark.parametrize("entry", ["selector", "manager"])
@pytest.mark.parametrize("stage", ["iteration", "iteration_next", "membership", "lookup"])
@pytest.mark.parametrize("error_type", ORDINARY)
def test_environment_mapping_failures_are_safe(entry, stage, error_type):
    failure = error_type(DETAIL)
    with pytest.raises(ConfigurationError) as captured:
        select(entry, ExternalMapping(stage, failure))
    assert_safe(captured.value)
    assert captured.value.__context__ is failure


@pytest.mark.parametrize("entry", ["selector", "manager"])
@pytest.mark.parametrize("stage", ["iteration", "iteration_next", "membership", "lookup"])
@pytest.mark.parametrize("error_type", CONTROLS)
def test_environment_process_controls_propagate(entry, stage, error_type):
    failure = error_type(DETAIL)
    with pytest.raises(error_type) as captured:
        select(entry, ExternalMapping(stage, failure))
    assert captured.value is failure


@pytest.mark.parametrize("entry", ["selector", "manager"])
def test_environment_selection_does_not_evaluate_mapping_length(entry):
    result = select(entry, ExternalMapping("none", None))
    assert result == {} if entry == "selector" else result.environment.name == "test"


def normalize(entry, value, nested):
    if nested:
        configuration = base_configuration()
        configuration["metadata"] = {"rows": [value]}
        value = configuration
    if entry == "loader":
        return ConfigurationLoader().load(value)
    if entry == "merger":
        return merge_configurations(value)
    if entry == "validator":
        return validate_configuration(value)
    return ConfigurationManager().load(value, environment="test")


@pytest.mark.parametrize("entry", ["loader", "merger", "validator", "manager"])
@pytest.mark.parametrize("stage", ["iteration", "iteration_next", "lookup", "items", "items_next"])
@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("error_type", ORDINARY)
def test_external_mapping_errors_are_never_trusted(entry, stage, nested, error_type):
    failure = error_type(DETAIL)
    with pytest.raises(ConfigurationError, match="copied safely") as captured:
        normalize(entry, ExternalMapping(stage, failure), nested)
    assert_safe(captured.value)
    assert captured.value.__context__ is failure


@pytest.mark.parametrize("entry", ["loader", "merger", "validator", "manager"])
@pytest.mark.parametrize("stage", ["iteration", "lookup", "items", "items_next"])
@pytest.mark.parametrize("error_type", CONTROLS)
def test_normalization_process_controls_propagate(entry, stage, error_type):
    failure = error_type(DETAIL)
    with pytest.raises(error_type) as captured:
        normalize(entry, ExternalMapping(stage, failure), True)
    assert captured.value is failure


def test_normalization_does_not_evaluate_mapping_length():
    assert ConfigurationLoader().load(ExternalMapping("none", None)) == {"test": {}}


@pytest.mark.parametrize("entry", ["loader", "merger", "validator", "manager"])
@pytest.mark.parametrize("error_type", [ConfigurationError, *CONTROLS])
def test_sequence_iteration_has_the_same_narrow_boundary(entry, error_type):
    failure = error_type(DETAIL)

    class ExternalList(list):
        def __iter__(self):
            raise failure

    configuration = base_configuration()
    configuration["metadata"] = {"rows": ExternalList()}
    with pytest.raises(error_type) as captured:
        normalize(entry, configuration, False)
    if error_type is ConfigurationError:
        assert_safe(captured.value)
        assert captured.value.__context__ is failure
    else:
        assert captured.value is failure


def test_errors_outside_external_operations_are_not_hidden(monkeypatch):
    from lakehouse_framework.config import environment

    failure = RuntimeError("Programming error outside mapping access")

    def fail(*args):
        raise failure

    monkeypatch.setattr(environment, "checked", fail)
    with pytest.raises(RuntimeError) as captured:
        select_environment("test", {})
    assert captured.value is failure
