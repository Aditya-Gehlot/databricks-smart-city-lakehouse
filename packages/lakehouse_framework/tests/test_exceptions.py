"""Exception contracts for independent consumers."""

import pytest

from lakehouse_framework.common import exceptions


@pytest.mark.parametrize(
    "name",
    [
        "ConfigurationError",
        "ValidationError",
        "IngestionError",
        "TransformationError",
        "DataQualityError",
        "StorageError",
        "MonitoringError",
    ],
)
def test_framework_errors_can_be_caught_by_base(name):
    error = getattr(exceptions, name)("Operation failed", error_code="E001", component="reader")
    assert isinstance(error, exceptions.LakehouseFrameworkError)
    assert str(error) == "Operation failed"
    assert error.error_code == "E001"
    assert error.component == "reader"


def test_chaining_preserves_original_cause():
    cause = ValueError("Invalid option")
    with pytest.raises(exceptions.ConfigurationError) as captured:
        raise exceptions.ConfigurationError("Cannot configure reader") from cause
    assert captured.value.__cause__ is cause


def test_context_is_masked_detached_and_omitted_from_message():
    metadata = {"password": "do-not-print", "nested": [{"apiToken": "do-not-print"}], "count": 2}
    error = exceptions.IngestionError("Read failed", context=metadata)
    assert error.context == {
        "password": "[REDACTED]",
        "nested": [{"apiToken": "[REDACTED]"}],
        "count": 2,
    }
    error.context["nested"].append("new")
    assert len(metadata["nested"]) == 1
    assert "do-not-print" not in str(error)
    assert "do-not-print" not in repr(error)


def test_error_context_defaults_are_independent():
    first = exceptions.ValidationError("first")
    second = exceptions.ValidationError("second")
    first.context["count"] = 1
    assert second.context == {}
