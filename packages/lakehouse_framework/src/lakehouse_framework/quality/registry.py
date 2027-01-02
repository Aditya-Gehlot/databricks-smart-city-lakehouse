"""Explicit trusted-code extension points; configuration never executes code."""

from lakehouse_framework.common.exceptions import ConfigurationError

RULE_SPECS = {
    "not_null": (set(), {"allow_blank"}),
    "type": ({"data_type"}, {"strict_schema"}),
    "range": (set(), {"minimum", "maximum", "inclusive"}),
    "length": (set(), {"minimum", "maximum"}),
    "regex": ({"pattern"}, set()),
    "allowed_values": ({"values"}, set()),
    "date": (set(), {"format"}),
    "timestamp": (set(), {"format"}),
    "unique": (set(), set()),
    "composite_unique": (set(), set()),
    "compare": ({"other_column", "operator"}, set()),
    "reference": ({"reference_dataset", "reference_column"}, set()),
}
BUILTIN_RULES = frozenset(RULE_SPECS)
_CUSTOM = {}


class RuleRegistry:
    """Factories return (row-preserving DataFrame, valid Boolean Column)."""

    def register(self, name, factory, *, required_parameters=(), optional_parameters=()):
        import re

        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
            raise ConfigurationError("Custom rule type must be an identifier.")
        required, optional = set(required_parameters), set(optional_parameters)
        if name in RULE_SPECS or not callable(factory) or required & optional:
            raise ConfigurationError(
                "Rule registration would replace a type or has invalid parameters."
            )
        if any(not isinstance(p, str) or not p for p in required | optional):
            raise ConfigurationError("Rule parameter names must be non-empty strings.")
        RULE_SPECS[name] = (required, optional)
        _CUSTOM[name] = factory

    def build(self, dataframe, rule, references):
        if rule.type in _CUSTOM:
            return _CUSTOM[rule.type](dataframe, rule, references)
        from lakehouse_framework.quality.rules import build_builtin

        return build_builtin(dataframe, rule, references)
