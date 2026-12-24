"""Input boundary tests; no Spark, network or file access is necessary."""

from pathlib import Path

import pytest

from lakehouse_framework.common.constants import Environment, FileFormat
from lakehouse_framework.common.exceptions import ValidationError
from lakehouse_framework.common.validators import (
    validate_allowed_value,
    validate_environment,
    validate_file_format,
    validate_non_empty_string,
    validate_non_negative_integer,
    validate_positive_integer,
    validate_required,
    validate_required_keys,
    validate_source_path,
    validate_table_identifier,
)


@pytest.mark.parametrize("value", [0, False, "", [], {}, "value"])
def test_required_preserves_non_none_values(value):
    assert validate_required(value) is value


def test_required_none():
    with pytest.raises(ValidationError, match="source is required"):
        validate_required(None, "source")


@pytest.mark.parametrize("value", [None, "", "   ", "\t\n", 123, False, []])
def test_non_empty_string_rejects_invalid_values(value):
    with pytest.raises(ValidationError, match="non-empty string"):
        validate_non_empty_string(value)


def test_non_empty_string_preserves_input():
    assert validate_non_empty_string(" value ") == " value "


def test_allowed_value():
    assert validate_allowed_value("csv", {"csv", "json"}) == "csv"
    with pytest.raises(ValidationError, match="allowed values"):
        validate_allowed_value("CSV", ("csv", "json"))
    with pytest.raises(ValidationError):
        validate_allowed_value("csv", ())


def test_required_keys_check_presence_without_requiring_values():
    settings = {"source": None, "options": {}}
    assert validate_required_keys(settings, ["source", "options"]) is settings
    assert validate_required_keys({}, []) == {}
    with pytest.raises(ValidationError, match="missing required keys: source"):
        validate_required_keys({}, ["source"])
    with pytest.raises(ValidationError, match="mapping"):
        validate_required_keys([], ["source"])


@pytest.mark.parametrize("allowed", ["csv", b"csv", None, 1])
def test_allowed_values_requires_a_collection_of_choices(allowed):
    with pytest.raises(ValidationError, match="collection"):
        validate_allowed_value("c", allowed)


def test_unhashable_candidate_fails_predictably_against_a_set():
    with pytest.raises(ValidationError, match="allowed values"):
        validate_allowed_value([], {"csv", "json"})


@pytest.mark.parametrize("keys", ["source", b"source", None, 1, [None], [""], ["  "]])
def test_required_key_names_are_validated(keys):
    with pytest.raises(ValidationError):
        validate_required_keys({}, keys)


@pytest.mark.parametrize("value", list(FileFormat) + ["csv", "pdf", "text"])
def test_supported_file_formats(value):
    assert validate_file_format(value) is value


@pytest.mark.parametrize("value", ["CSV", ".csv", " csv", "avro", "binaryFile", None, "", 3])
def test_invalid_file_formats(value):
    with pytest.raises(ValidationError):
        validate_file_format(value)


@pytest.mark.parametrize("validator", [validate_positive_integer, validate_non_negative_integer])
@pytest.mark.parametrize("value", [True, False, -1, 1.0, "1", None, [], float("nan")])
def test_invalid_integers(validator, value):
    with pytest.raises(ValidationError, match="integer"):
        validator(value)


def test_integer_boundaries():
    assert validate_positive_integer(1) == 1
    assert validate_non_negative_integer(0) == 0
    assert validate_non_negative_integer(10**100) == 10**100
    with pytest.raises(ValidationError):
        validate_positive_integer(0)


@pytest.mark.parametrize("value", ["catalog.schema.table", "_catalog.Schema.table_2"])
def test_valid_table_names(value):
    assert validate_table_identifier(value) == value


@pytest.mark.parametrize(
    "value",
    [
        "",
        None,
        "catalog.schema",
        "a.b.c.d",
        "a..c",
        "1a.b.c",
        "a.b.c-d",
        "`a`.b.c",
        "a.b.c;DROP TABLE other",
        " a.b.c",
        "a.b.c\n",
        "café.b.c",
    ],
)
def test_invalid_table_names(value):
    with pytest.raises(ValidationError):
        validate_table_identifier(value)


@pytest.mark.parametrize(
    "value",
    [
        "/Volumes/catalog/schema/volume/file.csv",
        "/Volumes/catalog/schema/volume",
        "dbfs:/Volumes/catalog/schema/volume/file.csv",
        "s3://bucket/path/data.csv",
        "s3a://bucket",
        "gs://bucket/path",
        "abfss://container@account.dfs.core.windows.net/path",
        "abfs://container@account.dfs.core.windows.net/path",
        "wasbs://container@account.blob.core.windows.net/path",
        "wasb://container@account.blob.core.windows.net/path",
        "file:///tmp/data.csv",
        "file://localhost/tmp/data.csv",
        "file:///C:/data/file.csv",
        "/tmp/nonexistent/file.csv",
        "relative/data.csv",
        "../data.csv",
        "./data.csv",
        r"C:\data\file.csv",
        "C:/data/file.csv",
        r"\\server\share\file.csv",
        "folder with spaces/data.csv",
    ],
)
def test_valid_paths_require_no_filesystem_access(value, monkeypatch):
    def unexpected_access(*args, **kwargs):
        raise AssertionError("Validation must not access files")

    monkeypatch.setattr(Path, "exists", unexpected_access)
    monkeypatch.setattr(Path, "stat", unexpected_access)
    assert validate_source_path(value) is value


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "  ",
        " /tmp/file",
        "data\nfile",
        "data\x00file",
        "data\x7ffile",
        "/Volumes",
        "/Volumes/catalog/schema",
        "/Volumes//schema/volume",
        "/Volumes/a/../v",
        r"/Volumes/a/b/c\file.csv",
        "s3://",
        "s3:/bucket/file",
        "https://example.org/file",
        "ftp://host/file",
        "s3://user:password@bucket/file",
        "s3://bucket/file?token=secret",
        "s3://bucket/file#part",
        r"s3://bucket\file",
        "s3://[broken/file",
        "abfss://account/path",
        "file://remote/tmp/file",
        "file://",
        "dbfs:/tmp/file",
        "dbfs:/Volumes/a/b",
        "C:relative.csv",
        "C:/file:stream",
        r"\\server",
        "data/*.csv",
        "data/<file>",
        'data/"file"',
    ],
)
def test_invalid_paths_do_not_echo_input(value):
    with pytest.raises(ValidationError) as captured:
        validate_source_path(value)
    assert "password" not in str(captured.value)
    assert "token=secret" not in str(captured.value)


@pytest.mark.parametrize("value", ["dev", "test", "prod", Environment.DEV])
def test_valid_environments(value):
    assert validate_environment(value) is value


@pytest.mark.parametrize("value", ["DEV", "production", " dev ", "", None, 1])
def test_invalid_environments(value):
    with pytest.raises(ValidationError):
        validate_environment(value)
