"""N1/N2 regressions: safe snapshot failures and explicit pathlib semantics."""

import copy
import traceback
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import MappingProxyType

import pytest

from lakehouse_framework.common import ExecutionContext, get_file_extension
from lakehouse_framework.common import execution_context as context_module
from lakehouse_framework.common.exceptions import LakehouseFrameworkError, ValidationError


class CopyFailure(Exception):
    """An ordinary exception from an opaque value's copy protocol."""


@pytest.mark.parametrize(
    "exception_type", [copy.Error, RuntimeError, TypeError, ValueError, RecursionError, CopyFailure]
)
@pytest.mark.parametrize("container", ["direct", "mapping", "list"])
def test_snapshot_failures_have_safe_framework_diagnostics(exception_type, container):
    class Payload:
        def __deepcopy__(self, memo):
            raise exception_type("SYNTHETIC_COPY_DETAIL_ONLY")

        def __repr__(self):
            raise AssertionError("Opaque sensitive values must not be rendered")

    payload = Payload()
    if container == "mapping":
        metadata = {"options": MappingProxyType({"token": payload})}
    elif container == "list":
        metadata = {"options": [{"token": payload}]}
    else:
        metadata = {"token": payload}
    with pytest.raises(LakehouseFrameworkError) as captured:
        ExecutionContext("review", "snapshot", metadata=metadata)
    error = captured.value
    assert isinstance(error, ValidationError)
    assert str(error) == "metadata contains a value that cannot be independently copied."
    assert error.args == (str(error),)
    assert error.error_code is None
    assert error.component is None
    assert error.context == {}
    assert error.__cause__ is None
    assert error.__suppress_context__ is True
    diagnostics = [
        str(error),
        repr(error),
        str(vars(error)),
        "".join(traceback.format_exception(error)),
    ]
    assert all("SYNTHETIC_COPY_DETAIL_ONLY" not in output for output in diagnostics)


@pytest.mark.parametrize("exception_type", [KeyboardInterrupt, SystemExit, GeneratorExit])
def test_process_control_exceptions_propagate_unchanged(exception_type):
    signal = exception_type("control signal")

    class Payload:
        def __deepcopy__(self, memo):
            raise signal

    with pytest.raises(exception_type) as captured:
        ExecutionContext("review", "snapshot", metadata={"token": Payload()})
    assert captured.value is signal


def test_errors_outside_snapshot_boundary_are_not_suppressed(monkeypatch):
    unexpected = RuntimeError("failure before snapshot")

    def fail_masking(value):
        raise unexpected

    monkeypatch.setattr(context_module, "mask_sensitive_values", fail_masking)
    with pytest.raises(RuntimeError) as captured:
        ExecutionContext("review", "validation")
    assert captured.value is unexpected


@pytest.mark.parametrize(
    "path",
    [
        PurePosixPath(r"/tmp/archive.csv\part"),
        PurePosixPath("/tmp/report.CSV\\"),
        PurePosixPath(r"/tmp/folder.csv\extensionless"),
        PurePosixPath("/tmp/REPORT.CSV"),
        PurePosixPath("/tmp/archive.csv.GZ"),
        PurePosixPath("/tmp/.hidden"),
        PurePosixPath("/tmp/extensionless"),
        PurePosixPath("/tmp/literal%2Ecsv"),
        PureWindowsPath(r"C:\data\REPORT.CSV"),
        PureWindowsPath(r"C:\data\archive.csv.GZ"),
        PureWindowsPath(r"\\server\share\REPORT.CSV"),
        PureWindowsPath(r"C:\data\.hidden"),
        PureWindowsPath(r"C:\data\extensionless"),
        Path("relative/REPORT.CSV"),
        Path("relative/archive.csv.GZ"),
        Path("relative/.hidden"),
        Path("relative/extensionless"),
    ],
)
def test_explicit_path_flavor_controls_suffix_without_io(path, monkeypatch):
    def unexpected_io(*args, **kwargs):
        raise AssertionError("Extension extraction must not access the filesystem")

    with monkeypatch.context() as isolated:
        isolated.setattr(Path, "stat", unexpected_io)
        result = get_file_extension(path)
    assert result == path.suffix.lstrip(".").lower()


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/tmp/REPORT.CSV", "csv"),
        ("/tmp/archive.csv.GZ", "gz"),
        ("/tmp/.hidden", ""),
        ("/tmp/extensionless", ""),
        ("/tmp/folder.csv/", ""),
        (r"C:\data\REPORT.CSV", "csv"),
        ("C:/data/REPORT.CSV", "csv"),
        (r"\\server\share\REPORT.CSV", "csv"),
        (r"relative\REPORT.CSV", "csv"),
        (r"/tmp/archive.csv\part", ""),
        ("/tmp/report.CSV\\", ""),
        ("s3://bucket/REPORT.CSV", "csv"),
        ("s3a://bucket", ""),
        ("gs://bucket/archive.csv.GZ", "gz"),
        ("abfss://container@account.dfs.core.windows.net/REPORT.JSON", "json"),
        ("file:///tmp/REPORT%2ECSV", "csv"),
        ("/Volumes/catalog/schema/volume/REPORT.CSV", "csv"),
        ("dbfs:/Volumes/catalog/schema/volume/REPORT.CSV", "csv"),
        ("dbfs:/Volumes/catalog/schema/volume/archive.csv.GZ", "gz"),
    ],
)
def test_string_path_inference_and_existing_uri_behavior(path, expected):
    assert get_file_extension(path) == expected


@pytest.mark.parametrize(
    "path",
    [
        None,
        1,
        b"file.csv",
        "",
        "https://host/file.csv",
        "C:relative.csv",
        "s3://bucket/file?.csv",
        "dbfs:/tmp/file.csv",
        "/Volumes/catalog/schema",
        PurePosixPath("/tmp/data*.csv"),
        PureWindowsPath("C:/data/file?.csv"),
    ],
)
def test_extension_validation_preserves_invalid_input_behavior(path):
    with pytest.raises(ValidationError):
        get_file_extension(path)
