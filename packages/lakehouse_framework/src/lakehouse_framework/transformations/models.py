"""Closed transformation vocabulary without executable expressions."""

from dataclasses import dataclass, field

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.quality.models import checked_mapping, column_name, supported_type

SPECS = {
    "rename": ({"mapping"}, set()),
    "normalize_columns": (set(), set()),
    "cast": ({"column", "data_type"}, {"invalid_action"}),
    "trim": ({"column"}, set()),
    "case": ({"column", "case"}, set()),
    "null_values": ({"column", "values"}, set()),
    "date": ({"column", "format"}, {"invalid_action"}),
    "timestamp": ({"column", "format"}, {"invalid_action"}),
    "select": ({"columns"}, set()),
    "exclude": ({"columns"}, set()),
    "derive": ({"column", "operation", "columns"}, set()),
}


def business_name(value):
    column_name(value)
    if value.casefold().startswith(("_lh_", "_sl_", "_tf_", "_dq_")):
        raise ConfigurationError("Transformations cannot change reserved metadata.")
    return value


def names(value):
    if not isinstance(value, (list, tuple)) or not value:
        raise ConfigurationError("A non-empty column sequence is required.")
    result = [business_name(v) for v in value]
    if len({n.casefold() for n in result}) != len(result):
        raise ConfigurationError("Column names cannot repeat.")
    return result


@dataclass(frozen=True, repr=False)
class Transformation:
    name: str
    type: str
    parameters: dict = field(default_factory=dict)

    def __post_init__(self):
        column_name(self.name)
        if self.type not in SPECS:
            raise ConfigurationError("Unsupported transformation type.")
        required, optional = SPECS[self.type]
        p = checked_mapping(self.parameters, required | optional, required)
        if "column" in p:
            business_name(p["column"])
        if "columns" in p:
            names(p["columns"])
        if self.type == "rename":
            if not isinstance(p["mapping"], dict) or not p["mapping"]:
                raise ConfigurationError("Renames require a non-empty mapping.")
            names(list(p["mapping"]))
            names(list(p["mapping"].values()))
        if self.type == "cast":
            p["data_type"] = supported_type(p["data_type"])
        if self.type in {"cast", "date", "timestamp"}:
            if p.get("invalid_action", "quarantine") not in {"quarantine", "fail", "null_warn"}:
                raise ConfigurationError("Invalid conversion action.")
        if self.type in {"date", "timestamp"}:
            if not isinstance(p["format"], str) or not 0 < len(p["format"]) <= 128:
                raise ConfigurationError("A bounded date format is required.")
        if self.type == "case" and p["case"] not in {"upper", "lower"}:
            raise ConfigurationError("String case must be upper or lower.")
        if self.type == "null_values" and (
            not isinstance(p["values"], list)
            or not p["values"]
            or any(not isinstance(v, str) for v in p["values"])
        ):
            raise ConfigurationError("Null normalization requires string tokens.")
        if self.type == "derive":
            arities = {
                "add": 2,
                "subtract": 2,
                "multiply": 2,
                "divide": 2,
                "concat": None,
                "coalesce": None,
                "year": 1,
                "month": 1,
            }
            if p["operation"] not in arities or (
                arities[p["operation"]] is not None and len(p["columns"]) != arities[p["operation"]]
            ):
                raise ConfigurationError("Unsupported derivation operation or arity.")
        object.__setattr__(self, "parameters", p)

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ConfigurationError("Transformation must be an object.")
        p = dict(value)
        return cls(p.pop("name", None), p.pop("type", None), p)

    def to_dict(self):
        return {
            "name": self.name,
            "type": self.type,
            **checked_mapping(self.parameters, self.parameters),
        }


@dataclass(frozen=True, repr=False)
class TransformationConfig:
    operations: tuple[Transformation, ...] = ()
    keys: tuple[str, ...] = ()
    order_by: tuple[str, ...] = ()

    def __post_init__(self):
        if not isinstance(self.operations, (list, tuple)) or len(self.operations) > 100:
            raise ConfigurationError("Transformations require a bounded operation sequence.")
        if any(not isinstance(v, Transformation) for v in self.operations):
            raise ConfigurationError("Typed transformation operations are required.")
        ops = tuple(Transformation.from_dict(v.to_dict()) for v in self.operations)
        if len({v.name for v in ops}) != len(ops):
            raise ConfigurationError("Transformation names cannot repeat.")
        object.__setattr__(self, "operations", ops)
        for name in ("keys", "order_by"):
            values = getattr(self, name)
            if not isinstance(values, (list, tuple)):
                raise ConfigurationError("Deduplication columns must be a sequence.")
            if name == "order_by":
                if len(set(values)) != len(values):
                    raise ConfigurationError("Ordering columns cannot repeat.")
                object.__setattr__(self, name, tuple(column_name(v) for v in values))
            else:
                object.__setattr__(self, name, tuple(names(values)) if values else ())
        if bool(self.keys) != bool(self.order_by):
            raise ConfigurationError("Deduplication requires keys and deterministic ordering.")

    @classmethod
    def from_dict(cls, value):
        p = checked_mapping(value, {"operations", "keys", "order_by"})
        if not isinstance(p.get("operations", []), list):
            raise ConfigurationError("Operations must be a list.")
        p["operations"] = tuple(Transformation.from_dict(v) for v in p.get("operations", []))
        return cls(**p)

    def to_dict(self):
        return {
            "operations": [v.to_dict() for v in self.operations],
            "keys": list(self.keys),
            "order_by": list(self.order_by),
        }
