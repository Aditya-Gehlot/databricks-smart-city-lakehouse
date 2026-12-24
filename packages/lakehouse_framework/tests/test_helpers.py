"""Reusable helper behavior, including lossy transformations and diagnostics."""

import json
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import PurePosixPath, PureWindowsPath
from uuid import UUID

import pytest

from lakehouse_framework.common import (
    build_table_name,
    format_timestamp,
    generate_batch_id,
    generate_run_id,
    get_file_extension,
    mask_sensitive_values,
    normalize_column_name,
    normalize_column_names,
    to_json_serializable,
    utc_now,
)
from lakehouse_framework.common.constants import FileFormat
from lakehouse_framework.common.exceptions import ValidationError


def test_ids_are_distinct_uuid4_values():
    values = [generate_run_id() for _ in range(20)] + [generate_batch_id() for _ in range(20)]
    assert len(set(values)) == 40
    assert all(UUID(value).version == 4 for value in values)


def test_utc_now_and_timestamp_format():
    before = datetime.now(UTC)
    actual = utc_now()
    assert before <= actual <= datetime.now(UTC)
    assert actual.tzinfo is UTC
    offset_time = datetime(2026, 1, 2, 6, 30, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    assert format_timestamp(offset_time) == "2026-01-02T01:00:00.000000Z"


@pytest.mark.parametrize("value", [datetime(2026, 1, 1), None, "2026-01-01"])
def test_timestamp_rejects_missing_timezone_or_wrong_type(value):
    with pytest.raises(ValidationError, match="timezone-aware"):
        format_timestamp(value)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Customer ID", "customer_id"),
        ("customerID", "customer_id"),
        ("HTTPResponseCode", "http_response_code"),
        ("  __total--amount__ ", "total_amount"),
        ("café Name", "cafe_name"),
        ("123 count", "col_123_count"),
        ("already_normalized", "already_normalized"),
        ("A/B.C", "a_b_c"),
    ],
)
def test_column_normalization(value, expected):
    assert normalize_column_name(value) == expected
    assert normalize_column_name(expected) == expected


@pytest.mark.parametrize("value", [None, "", "   ", "---", "中文", 123])
def test_invalid_column_names(value):
    with pytest.raises(ValidationError):
        normalize_column_name(value)


def test_normalizing_a_schema_preserves_order_and_input():
    names = ["Record ID", "TotalAmount"]
    assert normalize_column_names(names) == ["record_id", "total_amount"]
    assert names == ["Record ID", "TotalAmount"]
    assert normalize_column_names([]) == []


@pytest.mark.parametrize("names", [["a b", "a_b"], ["ID", "id"], ["id", "id"], ["é", "e"]])
def test_colliding_columns_are_rejected(names):
    with pytest.raises(ValidationError, match="duplicate"):
        normalize_column_names(names)


@pytest.mark.parametrize("names", ["column", None, {"a": 1}, b"column"])
def test_schema_requires_sequence(names):
    with pytest.raises(ValidationError, match="sequence"):
        normalize_column_names(names)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("s3://bucket/file.CSV", "csv"),
        ("s3://bucket.name", ""),
        ("abfss://container@account.dfs.core.windows.net/file.json", "json"),
        ("/Volumes/a/b/c/file.PDF", "pdf"),
        (r"C:\folder\file.XML", "xml"),
        (PureWindowsPath("C:/data/file.csv"), "csv"),
        (PurePosixPath("/data/file.parquet"), "parquet"),
        ("file:///data/file%2Ecsv", "csv"),
        ("archive.csv.gz", "gz"),
        (".env", ""),
        ("filename", ""),
        ("folder.csv/", ""),
        ("filename.", ""),
    ],
)
def test_extensions(path, expected):
    assert get_file_extension(path) == expected


def test_build_table_name():
    assert build_table_name("catalog", "schema", "table_1") == "catalog.schema.table_1"


@pytest.mark.parametrize(
    "parts",
    [("a.b", "c", "d"), ("", "b", "c"), ("a", "b", "c;DROP"), (None, "b", "c"), ("a", "b-c", "d")],
)
def test_build_table_name_rejects_unsafe_parts(parts):
    with pytest.raises(ValidationError):
        build_table_name(*parts)


def test_json_conversion_supports_nested_values_without_mutation():
    identifier = UUID("00000000-0000-4000-8000-000000000001")
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    payload = {
        "items": (None, True, 2, 1.5, "text"),
        "format": FileFormat.CSV,
        "date": date(2026, 1, 1),
        "time": timestamp,
        "decimal": Decimal("1.2300"),
        "id": identifier,
        "path": PurePosixPath("/data/file"),
    }
    result = to_json_serializable(payload)
    assert result == {
        "items": [None, True, 2, 1.5, "text"],
        "format": "csv",
        "date": "2026-01-01",
        "time": "2026-01-01T00:00:00.000000Z",
        "decimal": "1.2300",
        "id": str(identifier),
        "path": "/data/file",
    }
    assert json.loads(json.dumps(result, allow_nan=False)) == result
    assert isinstance(payload["items"], tuple)


@pytest.mark.parametrize(
    "value",
    [
        float("nan"),
        float("inf"),
        Decimal("NaN"),
        Decimal("Infinity"),
        b"bytes",
        {1, 2},
        {1: "value"},
        object(),
        datetime(2026, 1, 1),
    ],
)
def test_json_rejects_unsupported_or_ambiguous_values(value):
    with pytest.raises(ValidationError):
        to_json_serializable(value)


def test_json_cycles_are_rejected_but_shared_references_are_valid():
    circular = []
    circular.append(circular)
    with pytest.raises(ValidationError, match="circular"):
        to_json_serializable(circular)
    shared = {"count": 1}
    assert to_json_serializable([shared, shared]) == [{"count": 1}, {"count": 1}]


@pytest.mark.parametrize(
    "key",
    [
        "password",
        "PASSWORD",
        "passwd",
        "pwd",
        "api_key",
        "apiKey",
        "access-token",
        "clientSecret",
        "credentials",
        "Authorization",
        "accessKey",
        "AccountKey",
        "private_key",
        "connection_string",
        "cookie",
        "signature",
        "sas",
        "sig",
        "key",
    ],
)
def test_sensitive_key_variants_are_masked(key):
    assert mask_sensitive_values({key: "sensitive"}) == {key: "[REDACTED]"}


def test_masking_nested_lists_tuples_and_cycles_without_mutation():
    original = {"records": [{"token": "secret", "count": 2}], "options": ({"password": "secret"},)}
    masked = mask_sensitive_values(original)
    assert masked == {
        "records": [{"token": "[REDACTED]", "count": 2}],
        "options": ({"password": "[REDACTED]"},),
    }
    masked["records"][0]["count"] = 9
    assert original["records"][0] == {"token": "secret", "count": 2}
    circular = {}
    circular["self"] = circular
    assert mask_sensitive_values(circular) == {"self": "[CIRCULAR]"}


def test_masking_requires_a_mapping_and_does_not_scrub_free_text():
    with pytest.raises(ValidationError, match="mapping"):
        mask_sensitive_values([])
    assert mask_sensitive_values({"message": "plain text"}) == {"message": "plain text"}
