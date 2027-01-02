import pytest

from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.modeling.scd import SCDConfig


@pytest.mark.parametrize(
    "keys,attributes,time",
    [
        (["ID", "id"], ["name"], "time"),
        (["id"], ["Effective_Start"], "time"),
        ([], ["name"], "time"),
        (["id", "id"], ["name"], "time"),
        (["id"], ["id"], "time"),
        (["id"], ["name"], "id"),
        (["effective_start"], ["name"], "time"),
        (["id"], ["_scd_hash"], "time"),
    ],
)
def test_scd_roles_are_unambiguous(keys, attributes, time):
    with pytest.raises(ConfigurationError):
        SCDConfig(keys, attributes, time)
