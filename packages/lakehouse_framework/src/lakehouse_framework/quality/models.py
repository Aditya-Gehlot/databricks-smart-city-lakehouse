"""Owned JSON quality contracts without importing Spark or cloud SDKs."""

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from lakehouse_framework.common.constants import DataQualityAction
from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.quality.registry import BUILTIN_RULES, RULE_SPECS


def owned_json(value):
    try:
        return json.loads(json.dumps(value, allow_nan=False))
    except (TypeError, ValueError):
        raise ConfigurationError("Configuration requires finite JSON values.") from None


def checked_mapping(value, allowed, required=()):
    if not isinstance(value, Mapping) or set(value) - set(allowed) or set(required) - set(value):
        raise ConfigurationError("Configuration has missing or unsupported fields.")
    return owned_json(dict(value))


def column_name(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 255:
        raise ConfigurationError("A non-empty column name is required.")
    return value


def supported_type(value):
    if not isinstance(value, str):
        raise ConfigurationError("A supported atomic Spark type is required.")
    value = value.lower()
    if value in {"string", "int", "bigint", "double", "float", "boolean", "date", "timestamp"}:
        return value
    decimal = re.fullmatch(r"decimal\((\d{1,2}),(\d{1,2})\)", value)
    if decimal and 1 <= int(decimal[1]) <= 38 and 0 <= int(decimal[2]) <= int(decimal[1]):
        return value
    raise ConfigurationError("A supported atomic Spark type is required.")


def _number(value, *, integer=False):
    if (
        isinstance(value, bool)
        or not isinstance(value, int if integer else (int, float))
        or not math.isfinite(value)
    ):
        raise ConfigurationError("A finite numeric rule parameter is required.")


@dataclass(frozen=True, repr=False)
class QualityRule:
    name: str
    type: str
    column: str | None = None
    columns: tuple[str, ...] = ()
    action: str = DataQualityAction.QUARANTINE
    ignore_nulls: bool = True
    max_failures: int | None = None
    max_failure_percentage: float | None = None
    parameters: dict = field(default_factory=dict)

    def __post_init__(self):
        if not isinstance(self.name, str) or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]{0,127}", self.name
        ):
            raise ConfigurationError("Rule names must be identifiers.")
        if not isinstance(self.type, str) or self.type not in RULE_SPECS:
            raise ConfigurationError("Unsupported or unregistered quality rule type.")
        try:
            action = DataQualityAction(self.action.lower())
        except (ValueError, AttributeError):
            raise ConfigurationError("Quality action must be WARN, QUARANTINE or FAIL.") from None
        object.__setattr__(self, "action", action.value)
        if not isinstance(self.ignore_nulls, bool):
            raise ConfigurationError("ignore_nulls must be boolean.")
        if not isinstance(self.columns, (list, tuple)):
            raise ConfigurationError("Rule columns must be a sequence.")
        columns = tuple(column_name(v) for v in self.columns)
        if len(set(columns)) != len(columns):
            raise ConfigurationError("Rule columns cannot repeat.")
        object.__setattr__(self, "columns", columns)
        if self.column is not None:
            column_name(self.column)
        if self.type == "composite_unique":
            if self.column is not None or len(columns) < 2:
                raise ConfigurationError("Composite uniqueness requires at least two columns.")
        elif self.type in BUILTIN_RULES and (self.column is None or columns):
            raise ConfigurationError("This rule requires one column.")
        required, optional = RULE_SPECS[self.type]
        parameters = checked_mapping(self.parameters, required | optional, required)
        for key in ("allow_blank", "strict_schema", "inclusive"):
            if key in parameters and not isinstance(parameters[key], bool):
                raise ConfigurationError("Rule flags must be boolean.")
        if self.type in {"range", "length"}:
            if not {"minimum", "maximum"} & parameters.keys():
                raise ConfigurationError("A range or length bound is required.")
            for key in ("minimum", "maximum"):
                if key in parameters:
                    _number(parameters[key], integer=self.type == "length")
                    if self.type == "length" and parameters[key] < 0:
                        raise ConfigurationError("String length cannot be negative.")
            if parameters.get("minimum", -math.inf) > parameters.get("maximum", math.inf):
                raise ConfigurationError("Rule bounds are reversed.")
        if self.type == "type":
            parameters["data_type"] = supported_type(parameters["data_type"])
        if self.type == "regex":
            if (
                not isinstance(parameters["pattern"], str)
                or not parameters["pattern"]
                or len(parameters["pattern"]) > 1024
            ):
                raise ConfigurationError("A bounded regex pattern is required.")
            try:
                re.compile(parameters["pattern"])
            except re.error:
                raise ConfigurationError("Regex pattern is invalid.") from None
        if self.type == "allowed_values":
            values = parameters["values"]
            if (
                not isinstance(values, list)
                or not values
                or len(values) > 10000
                or any(v is None or not isinstance(v, (str, int, float, bool)) for v in values)
            ):
                raise ConfigurationError(
                    "Allowed values must be a bounded list of non-null scalars."
                )
        if self.type in {"date", "timestamp"} and "format" in parameters:
            if (
                not isinstance(parameters["format"], str)
                or not parameters["format"]
                or len(parameters["format"]) > 128
            ):
                raise ConfigurationError("A bounded datetime format is required.")
        if self.type == "compare":
            column_name(parameters["other_column"])
            if parameters["operator"] not in {"eq", "ne", "gt", "ge", "lt", "le"}:
                raise ConfigurationError("Unsupported comparison operator.")
        if self.type == "reference":
            column_name(parameters["reference_column"])
            column_name(parameters["reference_dataset"])
        if self.max_failures is None and self.max_failure_percentage is None:
            object.__setattr__(self, "max_failures", 0)
        if self.max_failures is not None:
            _number(self.max_failures, integer=True)
            if self.max_failures < 0:
                raise ConfigurationError("Failure thresholds cannot be negative.")
        if self.max_failure_percentage is not None:
            _number(self.max_failure_percentage)
            if not 0 <= self.max_failure_percentage <= 100:
                raise ConfigurationError("Failure percentage must be between zero and 100.")
        object.__setattr__(self, "parameters", parameters)

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, Mapping):
            raise ConfigurationError("Quality rule must be a mapping.")
        value = owned_json(dict(value))
        common = {
            "name",
            "type",
            "column",
            "columns",
            "action",
            "ignore_nulls",
            "max_failures",
            "max_failure_percentage",
        }
        fields = {k: v for k, v in value.items() if k in common}
        if not {"name", "type"}.issubset(fields):
            raise ConfigurationError("Rule name and type are required.")
        fields["parameters"] = {k: v for k, v in value.items() if k not in common}
        return cls(**fields)

    def to_dict(self):
        value = {
            "name": self.name,
            "type": self.type,
            "action": self.action,
            "ignore_nulls": self.ignore_nulls,
            **self.parameters,
        }
        if self.column is not None:
            value["column"] = self.column
        if self.columns:
            value["columns"] = list(self.columns)
        for key in ("max_failures", "max_failure_percentage"):
            if getattr(self, key) is not None:
                value[key] = getattr(self, key)
        return owned_json(value)


@dataclass(frozen=True, repr=False)
class QualityConfig:
    rules: tuple[QualityRule, ...] = ()
    version: str = "1"

    def __post_init__(self):
        if not isinstance(self.version, str) or not self.version.strip() or len(self.version) > 128:
            raise ConfigurationError("Quality version must be a bounded string.")
        if (
            not isinstance(self.rules, (tuple, list))
            or len(self.rules) > 100
            or any(not isinstance(r, QualityRule) for r in self.rules)
        ):
            raise ConfigurationError("Quality configuration requires at most 100 typed rules.")
        rules = tuple(QualityRule.from_dict(rule.to_dict()) for rule in self.rules)
        if len({r.name for r in rules}) != len(rules):
            raise ConfigurationError("Quality rule names cannot repeat.")
        object.__setattr__(self, "rules", rules)

    @classmethod
    def from_dict(cls, value):
        fields = checked_mapping(value, {"rules", "version"})
        rules = fields.get("rules", [])
        if not isinstance(rules, list):
            raise ConfigurationError("Quality rules must be a list.")
        return cls(tuple(QualityRule.from_dict(r) for r in rules), fields.get("version", "1"))

    def to_dict(self):
        return {"version": self.version, "rules": [r.to_dict() for r in self.rules]}
