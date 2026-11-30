import pytest

from lakehouse.common.names import check_identifier, fq


def test_fq_with_and_without_catalog():
    assert fq("bank_dev", "gold", "dim_date") == "bank_dev.gold.dim_date"
    assert fq("", "gold", "dim_date") == "gold.dim_date"
    assert fq("bank_dev", "ops") == "bank_dev.ops"


@pytest.mark.parametrize("bad", ["bank_dev; DROP TABLE x", "a.b", "a b", "a`b", "1abc", ""])
def test_fq_rejects_unsafe_names(bad):
    with pytest.raises(ValueError):
        check_identifier(bad)
    with pytest.raises(ValueError):
        fq(bad or "x y", "gold", "t")
