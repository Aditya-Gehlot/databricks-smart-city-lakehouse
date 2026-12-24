"""Behavioral regressions for the independent Step 1.4 review findings."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum, StrEnum
from types import MappingProxyType

import pytest

from lakehouse_framework.common import (
    ExecutionContext,
    mask_sensitive_values,
    to_json_serializable,
)
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.validators import validate_source_path


class Settings(Enum):
    CONNECTION = {"api_token": "SYNTHETIC_TOKEN_ONLY"}
    NESTED = {"options": {"password": "SYNTHETIC_TOKEN_ONLY"}}
    LIST = [{"api_token": "SYNTHETIC_TOKEN_ONLY"}]
    TUPLE = ({"api_token": "SYNTHETIC_TOKEN_ONLY"},)
    MIXED = {"items": [({"connection": CONNECTION},)]}


class Label(StrEnum):
    READY = "ready"


@pytest.mark.parametrize("setting", list(Settings))
def test_enum_secrets_are_redacted_in_every_diagnostic_surface(setting):
    original = {"connection": setting, "state": Label.READY, "token": b"SYNTHETIC_BYTES"}
    before = repr(original)
    masked = mask_sensitive_values(original)
    serialized = to_json_serializable(masked)
    context = ExecutionContext("review", "diagnostics", metadata=original)
    error = ValidationError("Invalid configuration", context=original)
    for output in (
        masked,
        serialized,
        context.to_dict(),
        error.context,
        repr(context),
        repr(error),
    ):
        assert "SYNTHETIC" not in str(output)
        assert "[REDACTED]" in str(output) or isinstance(output, str)
    assert serialized["state"] == "ready"
    assert json.loads(json.dumps(context.to_dict()))["metadata"] == serialized
    assert repr(original) == before


def test_masking_unwraps_an_enum_inside_a_read_only_mapping():
    value = MappingProxyType({"rows": [({"setting": Settings.CONNECTION},)]})
    masked = mask_sensitive_values(value)
    assert masked == {"rows": [({"setting": {"api_token": "[REDACTED]"}},)]}
    masked["rows"].append("new")
    assert len(value["rows"]) == 1


def test_read_only_mappings_are_owned_at_every_level():
    options = {"count": 1}
    value = MappingProxyType({"options": MappingProxyType(options)})
    first = ExecutionContext("review", "configuration", metadata=value)
    second = ExecutionContext("review", "configuration", metadata=value)
    options["count"] = 2
    assert first.metadata == second.metadata == {"options": {"count": 1}}
    first.metadata["options"]["count"] = 3
    assert second.metadata["options"]["count"] == 1


@pytest.mark.parametrize("payload", [{"count": 1}, [{"count": 1}]])
def test_mutable_enum_payloads_become_owned_metadata(payload):
    class Mutable(Enum):
        OPTIONS = payload

    first = ExecutionContext("review", "configuration", metadata={"options": Mutable.OPTIONS})
    second = ExecutionContext("review", "configuration", metadata={"options": Mutable.OPTIONS})
    expected = to_json_serializable(payload)
    if isinstance(payload, dict):
        payload["count"] = 2
    else:
        payload[0]["count"] = 2
    assert first.metadata["options"] == expected
    assert second.to_dict()["metadata"]["options"] == expected
    assert first.metadata["options"] is not second.metadata["options"]


def test_retained_typed_values_and_masked_output_are_distinct():
    now = datetime(2026, 1, 1, tzinfo=UTC)
    secret = bytearray(b"SYNTHETIC_BYTES")
    metadata = {"options": MappingProxyType({"token": secret}), "values": (now, Decimal("1.20"))}
    context = ExecutionContext("review", "ownership", metadata=metadata)
    secret[0] = 0
    assert context.metadata["options"]["token"] == b"SYNTHETIC_BYTES"
    assert context.metadata["values"] == (now, Decimal("1.20"))
    assert context.to_dict()["metadata"] == {
        "options": {"token": "[REDACTED]"},
        "values": ["2026-01-01T00:00:00.000000Z", "1.20"],
    }


def test_concurrent_contexts_do_not_share_metadata_or_ids():
    metadata = MappingProxyType({"items": [{"count": 1}]})
    with ThreadPoolExecutor(max_workers=8) as executor:
        contexts = list(
            executor.map(
                lambda _: ExecutionContext("review", "concurrency", metadata=metadata), range(64)
            )
        )
    assert len({context.run_id for context in contexts}) == 64
    assert len({context.batch_id for context in contexts}) == 64
    contexts[0].metadata["items"][0]["count"] = 2
    assert all(context.metadata["items"][0]["count"] == 1 for context in contexts[1:])
    assert metadata["items"][0]["count"] == 1


@pytest.mark.parametrize("value", [object(), b"bytes", {1, 2}, MappingProxyType({1: "value"})])
def test_unsupported_metadata_has_a_framework_error(value):
    with pytest.raises(ValidationError):
        ExecutionContext("review", "validation", metadata={"options": value})


def test_shared_and_circular_metadata_is_owned_and_diagnostics_are_finite():
    items = []
    circular_tuple = (items,)
    items.append(circular_tuple)

    class Circular(Enum):
        OPTIONS = {"items": circular_tuple}

    original = {"one": Circular.OPTIONS, "two": Circular.OPTIONS}
    context = ExecutionContext("review", "cycles", metadata=original)
    assert context.metadata["one"] is context.metadata["two"]
    owned_tuple = context.metadata["one"]["items"]
    assert owned_tuple is not circular_tuple
    assert owned_tuple[0][0] is owned_tuple
    assert context.to_dict()["metadata"]["one"] == {"items": [["[CIRCULAR]"]]}


def test_uncopyable_sensitive_payload_raises_safe_framework_error():
    class Uncopyable:
        def __deepcopy__(self, memo):
            raise TypeError("SYNTHETIC_PRIVATE_DETAILS")

        def __repr__(self):
            raise AssertionError("Sensitive objects must never be stringified")

    value = {"token": Uncopyable()}
    assert mask_sensitive_values(value) == {"token": "[REDACTED]"}
    with pytest.raises(ValidationError, match="independently copied") as captured:
        ExecutionContext("review", "copying", metadata=value)
    assert "SYNTHETIC" not in str(captured.value)


@pytest.mark.parametrize("prefix", ["s3://bucket/", "file:///tmp/", "dbfs:/Volumes/a/b/c/"])
@pytest.mark.parametrize(
    "pattern", ["data%2A.csv", "data%3f.csv", "data%5B0-9%5D.csv", "data%7Ba,b%7D.csv"]
)
def test_uri_encoding_is_not_a_glob_escape(prefix, pattern):
    with pytest.raises(ValidationError, match="percent-encoded wildcard"):
        validate_source_path(prefix + pattern)


def test_uri_normalization_errors_remain_framework_errors():
    with pytest.raises(ValidationError, match="invalid URI"):
        validate_source_path("s3://bucket\uff0fdata")


@pytest.mark.parametrize(
    "prefix", ["s3://bucket/", "/Volumes/catalog/schema/volume/", "/tmp/", "C:/data/"]
)
@pytest.mark.parametrize(
    "pattern",
    [
        "data*.csv",
        "data?.csv",
        "data[0-9].csv",
        "data[abc].csv",
        "data[!abc].csv",
        "data[^abc].csv",
        "data{a,b}.csv",
        "{one,two}/data[0-9].csv",
        r"data\[abc\].csv",
        "literal[.csv",
        "literal}.csv",
    ],
)
def test_glob_characters_are_rejected_without_escape_bypasses(prefix, pattern):
    with pytest.raises(ValidationError):
        validate_source_path(prefix + pattern)


@pytest.mark.parametrize("prefix", ["/Volumes/", "dbfs:/Volumes/"])
@pytest.mark.parametrize("position", range(3))
@pytest.mark.parametrize(
    "invalid", ["has.dot", "has space", "has\x00control", "has\x7fdelete", "x" * 256, ""]
)
def test_volume_object_names_are_validated_individually(prefix, position, invalid):
    names = ["catalog", "schema", "volume"]
    names[position] = invalid
    with pytest.raises(ValidationError):
        validate_source_path(prefix + "/".join(names) + "/file.csv")


@pytest.mark.parametrize("prefix", ["/Volumes/", "dbfs:/Volumes/"])
@pytest.mark.parametrize("name", ["x" * 255, "hyphenated-name", "目录"])
def test_valid_volume_names_preserve_file_path_syntax(prefix, name):
    path = prefix + "/".join([name] * 3) + "/nested folder/part.one/data.v2.csv"
    assert validate_source_path(path) == path


@pytest.mark.parametrize(
    "path",
    [
        "/tmp/data (copy),v2.csv",
        "s3://bucket/nested/data.v2.csv",
        "abfss://container@account.dfs.core.windows.net/data.csv",
        r"C:\data\file.csv",
        r"\\server\share\file.csv",
        "/Volumes/cat-a/schema-b/volume-c/data.csv",
    ],
)
def test_ordinary_paths_remain_supported(path):
    assert validate_source_path(path) == path
