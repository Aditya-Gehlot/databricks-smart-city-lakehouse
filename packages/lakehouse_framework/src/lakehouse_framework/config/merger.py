"""Ordered deep mapping merge; lists, scalars and explicit null replace values."""

from collections.abc import Mapping
from typing import Any

from lakehouse_framework.config._values import mapping


def merge_configurations(*layers: Mapping[str, Any]) -> dict[str, Any]:
    """Later layers win. Every result owns its values, including unchanged branches."""
    result: dict[str, Any] = {}

    def merge(target: dict[str, Any], incoming: dict[str, Any]) -> None:
        for key, value in incoming.items():
            if isinstance(target.get(key), dict) and isinstance(value, dict):
                merge(target[key], value)
            else:
                target[key] = value

    for layer in layers:
        merge(result, mapping(layer))
    # Recheck structure limits after combining independently valid layers.
    return mapping(result)
