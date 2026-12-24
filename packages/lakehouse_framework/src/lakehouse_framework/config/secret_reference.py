"""External secret addresses; never resolves or retrieves a credential."""

from dataclasses import dataclass
from typing import Any

from lakehouse_framework.common.validators import validate_non_empty_string
from lakehouse_framework.config._values import checked, fields


@dataclass(frozen=True, repr=False)
class SecretReference:
    scope: str
    key: str

    def __post_init__(self) -> None:
        checked(validate_non_empty_string, self.scope, "secret scope")
        checked(validate_non_empty_string, self.key, "secret key")

    def __repr__(self) -> str:
        return "SecretReference()"

    def to_dict(self) -> dict[str, Any]:
        return {"secret_ref": {"scope": self.scope, "key": self.key}}

    @classmethod
    def from_dict(cls, value: Any) -> "SecretReference":
        outer = fields(value, {"secret_ref"}, set(), "authentication")
        inner = fields(outer["secret_ref"], {"scope", "key"}, set(), "secret reference")
        return cls(**inner)
