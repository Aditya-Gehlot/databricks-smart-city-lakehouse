import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.modeling.aggregation import Aggregate
from lakehouse_framework.modeling.dimensions import validate_names
from lakehouse_framework.modeling.metrics import Ratio


@pytest.mark.parametrize(
    "name,function,column",
    [
        ("total", "eval", "amount"),
        ("n", "count_rows", "amount"),
        ("n", "sum", None),
    ],
)
def test_aggregate_vocabulary(name, function, column):
    with pytest.raises(ConfigurationError):
        Aggregate(name, function, column)


def test_ratio_and_field_configuration_are_validated():
    with pytest.raises(ConfigurationError):
        Ratio("ratio", "n", "d", float("inf"))
    for names in [[], ["ID", "id"], [""]]:
        with pytest.raises(ConfigurationError):
            validate_names(names)
