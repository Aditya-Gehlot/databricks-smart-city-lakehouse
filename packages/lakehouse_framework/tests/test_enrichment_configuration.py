import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.modeling.enrichment import EnrichmentConfig


@pytest.mark.parametrize(
    "kwargs",
    [
        {"keys": {}},
        {"columns": {}},
        {"unmatched": "drop"},
        {"null_keys": "match"},
        {"columns": {"label": "_reference_matched"}},
        {"keys": {"a": "id", "b": "id"}},
    ],
)
def test_enrichment_contract_rejects_ambiguous_or_unbounded_policies(kwargs):
    values = {"keys": {"category_id": "id"}, "columns": {"label": "category"}, **kwargs}
    with pytest.raises(ConfigurationError):
        EnrichmentConfig(**values)
