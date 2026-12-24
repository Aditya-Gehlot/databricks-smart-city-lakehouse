"""Internal masking shared by exceptions and helpers without import cycles."""

import re
from collections.abc import Mapping
from enum import Enum
from typing import Any

REDACTED = "[REDACTED]"
_SENSITIVE_PARTS = (
    "password",
    "passwd",
    "secret",
    "token",
    "credential",
    "authorization",
    "apikey",
    "accesskey",
    "accountkey",
    "privatekey",
    "connectionstring",
    "cookie",
    "signature",
)


def mask_value(value: Any, active: set[int] | None = None) -> Any:
    """Copy nested containers, masking key-labelled secrets and circular links.

    This is key-based redaction, not content inspection. Never put credentials in
    free text, dictionary keys, exception messages or innocuously named fields.
    """
    if not isinstance(value, (Enum, Mapping, list, tuple)):
        return value
    active = set() if active is None else active
    identity = id(value)
    if identity in active:
        return "[CIRCULAR]"
    active.add(identity)
    try:
        if isinstance(value, Enum):
            return mask_value(value.value, active)
        if isinstance(value, Mapping):
            result = {}
            for key, item in value.items():
                normalized = re.sub(r"[^a-z0-9]", "", key.lower()) if isinstance(key, str) else ""
                sensitive = normalized in {"pwd", "key", "sas", "sig"} or any(
                    part in normalized for part in _SENSITIVE_PARTS
                )
                result[key] = REDACTED if sensitive else mask_value(item, active)
            return result
        items = [mask_value(item, active) for item in value]
        return tuple(items) if isinstance(value, tuple) else items
    finally:
        active.remove(identity)
