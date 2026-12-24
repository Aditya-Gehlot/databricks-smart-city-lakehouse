"""Safe local loading, duplicate keys, optional YAML and structure limits."""

import json
import sys
import traceback
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from types import MappingProxyType

import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import ConfigurationLoader


def document(tmp_path, text, suffix=".json"):
    path = tmp_path / ("configuration" + suffix)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.mark.parametrize("suffix", [".json", ".JSON", ".yaml", ".yml", ".YAML"])
def test_supported_documents_are_owned(tmp_path, suffix):
    path = document(tmp_path, '{"name": "sample", "options": [1, null, true]}', suffix)
    loader = ConfigurationLoader()
    first = loader.load(path)
    first["options"].append(2)
    assert loader.load(str(path)) == {"name": "sample", "options": [1, None, True]}


def test_mapping_proxies_and_tuples_normalize_without_mutation():
    value = MappingProxyType({"options": ({"count": 1},)})
    loaded = ConfigurationLoader().load(value)
    loaded["options"][0]["count"] = 2
    assert value["options"][0]["count"] == 1


def test_finite_fractional_numbers_are_preserved(tmp_path):
    assert ConfigurationLoader().load(document(tmp_path, '{"rate": 1.25}')) == {"rate": 1.25}


def test_yaml_block_document_and_quoted_scalars(tmp_path):
    path = document(tmp_path, 'name: sample\noptions:\n  - count: 1\n    label: "on"\n', ".yaml")
    assert ConfigurationLoader().load(path) == {
        "name": "sample",
        "options": [{"count": 1, "label": "on"}],
    }


def test_yaml_loader_policy_does_not_modify_global_safe_loader(tmp_path):
    import yaml

    duplicate = "count: 1\ncount: 2"
    with pytest.raises(ConfigurationError, match="unique"):
        ConfigurationLoader().load(document(tmp_path, duplicate, ".yaml"))
    assert yaml.safe_load(duplicate) == {"count": 2}


@pytest.mark.parametrize(
    "text",
    [
        '{"password":"SYNTHETIC", "password":"other"}',
        '{"nested":{"key":1,"key":2}}',
        '{"x":NaN}',
        '{"x":Infinity}',
        '{"x":1e999}',
        '{"x":}',
        '{"x":1} trailing',
        "[]",
        "null",
        '"SYNTHETIC"',
        '{"x":' + "1" * 5000 + "}",
    ],
)
def test_invalid_json_is_a_safe_framework_error(tmp_path, text):
    with pytest.raises(ConfigurationError) as captured:
        ConfigurationLoader().load(document(tmp_path, text))
    assert "SYNTHETIC" not in "".join(traceback.format_exception(captured.value))


@pytest.mark.parametrize(
    "text",
    [
        "api_token: SYNTHETIC\napi_token: again",
        "outer:\n  key: 1\n  key: 2",
        "1: value",
        "? [a,b]\n: value",
        'x: !!python/object/apply:os.system ["SYNTHETIC"]',
        "x: !!python/object:module.Class {}",
        "x: !custom SYNTHETIC",
        "x: [unterminated",
        "---\nx: 1\n---\nx: 2",
        "- one\n- two",
        "",
        "x: &anchor [1]\ny: *anchor",
        "x: &anchor [*anchor]",
        "x: {<<: {key: value}}",
        "x: .nan",
        "x: .inf",
        "x: 2026-12-24",
        "x: !!binary U1lOVEhFVElD",
        "x: !!set {a: null}",
    ],
)
def test_unsafe_or_non_json_yaml_policy_is_rejected(tmp_path, text):
    with pytest.raises(ConfigurationError) as captured:
        ConfigurationLoader().load(document(tmp_path, text, ".yaml"))
    assert "SYNTHETIC" not in "".join(traceback.format_exception(captured.value))


def test_optional_yaml_absence_is_actionable_and_lazy(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "yaml", None)
    loader = ConfigurationLoader()
    assert loader.load(document(tmp_path, '{"count":1}')) == {"count": 1}
    assert loader.load({"count": 1}) == {"count": 1}
    with pytest.raises(ConfigurationError, match=r"\[yaml\]"):
        loader.load(document(tmp_path, "count: 1", ".yaml"))


@pytest.mark.parametrize("value", [None, [], 1, b"config.json", object()])
def test_invalid_source_types(value):
    with pytest.raises(ConfigurationError):
        ConfigurationLoader().load(value)


@pytest.mark.parametrize(
    "path",
    [
        "missing.txt",
        "https://host/config.json",
        "s3://bucket/config.json",
        "file:///tmp/config.json",
        "dbfs:/Volumes/a/b/c/config.json",
        "data*.json",
        "",
    ],
)
def test_unsupported_paths_never_open_files(path, monkeypatch):
    def no_io(*args, **kwargs):
        raise AssertionError("Unsupported path must not be opened")

    monkeypatch.setattr(Path, "open", no_io)
    with pytest.raises(ConfigurationError):
        ConfigurationLoader().load(path)


def test_missing_file_and_unreadable_file_errors(tmp_path, monkeypatch):
    with pytest.raises(ConfigurationError, match="not found"):
        ConfigurationLoader().load(tmp_path / "missing.json")
    for failure, message in [(PermissionError, "not readable"), (OSError, "UTF-8")]:

        def fail(*args, failure=failure, **kwargs):
            raise failure("SYNTHETIC_FILENAME_OR_CONTENT")

        with monkeypatch.context() as isolated:
            isolated.setattr(Path, "open", fail)
            with pytest.raises(ConfigurationError, match=message) as captured:
                ConfigurationLoader().load(tmp_path / "config.json")
            assert "SYNTHETIC" not in "".join(traceback.format_exception(captured.value))


def test_encoding_size_and_bom(tmp_path):
    path = document(tmp_path, "{}")
    assert ConfigurationLoader(max_bytes=2).load(path) == {}
    with pytest.raises(ConfigurationError, match="max_bytes"):
        ConfigurationLoader(max_bytes=1).load(path)
    path.write_bytes(b"\xff")
    with pytest.raises(ConfigurationError, match="UTF-8"):
        ConfigurationLoader().load(path)
    path.write_bytes(b"\xef\xbb\xbf{}")
    assert ConfigurationLoader().load(path) == {}


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "2"])
def test_invalid_byte_limits(limit):
    with pytest.raises(ConfigurationError):
        ConfigurationLoader(max_bytes=limit)


@pytest.mark.parametrize(
    "value", [{1: "value"}, {"x": object()}, {"x": b"secret"}, {"x": {1, 2}}, {"x": float("nan")}]
)
def test_non_json_mapping_values_rejected(value):
    with pytest.raises(ConfigurationError):
        ConfigurationLoader().load(value)


def test_cycles_shared_values_and_limits(tmp_path):
    value = {}
    value["self"] = value
    with pytest.raises(ConfigurationError, match="circular"):
        ConfigurationLoader().load(value)
    shared = {"count": 1}
    loaded = ConfigurationLoader().load({"one": shared, "two": shared})
    loaded["one"]["count"] = 2
    assert loaded["two"]["count"] == 1
    for _ in range(66):
        shared = {"nested": shared}
    with pytest.raises(ConfigurationError, match="limits"):
        ConfigurationLoader().load(shared)
    with pytest.raises(ConfigurationError, match="limits"):
        ConfigurationLoader().load({"items": [0] * 100_001})
    path = document(tmp_path, "x: " + "[" * 66 + "0" + "]" * 66, ".yaml")
    with pytest.raises(ConfigurationError, match="depth"):
        ConfigurationLoader().load(path)
    path = document(tmp_path, '{"x":' + "[" * 1500 + "0" + "]" * 1500 + "}")
    with pytest.raises(ConfigurationError, match="limits|deeply"):
        ConfigurationLoader().load(path)


def test_mapping_copy_errors_do_not_expose_payloads():
    class Broken(Mapping):
        def __iter__(self):
            raise RuntimeError("SYNTHETIC_PRIVATE_DETAIL")

        def __getitem__(self, key):
            raise AssertionError

        def __len__(self):
            return 1

    with pytest.raises(ConfigurationError, match="copied safely") as captured:
        ConfigurationLoader().load(Broken())
    assert "SYNTHETIC" not in "".join(traceback.format_exception(captured.value))


def test_pure_path_on_native_platform(tmp_path):
    path = document(tmp_path, json.dumps({"count": 1}))
    assert ConfigurationLoader().load(type(path)(path)) == {"count": 1}
    if path.as_posix().startswith("/"):
        assert ConfigurationLoader().load(PurePosixPath(path)) == {"count": 1}
