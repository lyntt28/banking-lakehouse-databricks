"""SilverConfig.from_widgets: đọc widget notebook thành cấu hình, không cần Databricks."""

import pytest

from lakehouse.pipelines.silver import SilverConfig


def widgets(**values):
    """Getter giả của dbutils.widgets.get: widget không truyền = trống."""
    names = (
        "catalog as_of_date max_fail_pct expected_lag_days sla_hour daily_from timezone "
        "correction_window_days parallel"
    ).split()
    args = {name: "" for name in names} | values
    return args.__getitem__


def test_blank_widgets_fall_back_to_dataclass_defaults():
    assert SilverConfig.from_widgets(widgets(catalog="bank_dev")) == SilverConfig("bank_dev")


def test_widget_values_are_parsed():
    cfg = SilverConfig.from_widgets(
        widgets(
            catalog=" bank_prod ",
            as_of_date="2026-11-03",
            max_fail_pct="2.5",
            expected_lag_days="1",
            sla_hour="10",
            daily_from="2026-01-01",
            timezone="UTC",
            correction_window_days="7",
            parallel="true",
        )
    )
    assert cfg == SilverConfig(
        catalog="bank_prod",
        as_of_date="2026-11-03",
        max_fail_pct=2.5,
        expected_lag_days=1,
        sla_hour=10,
        daily_from="2026-01-01",
        tz="UTC",
        correction_window_days=7,
        parallel=True,
    )


def test_as_of_date_argument_overrides_the_widget():
    """Notebook daily tự xử lý "latest" rồi truyền ngày đã giải vào."""
    get = widgets(catalog="c", as_of_date="latest")
    assert SilverConfig.from_widgets(get, as_of_date="2026-11-03").as_of_date == "2026-11-03"
    assert SilverConfig.from_widgets(get, as_of_date="").as_of_date == ""


def test_bad_date_is_rejected():
    with pytest.raises(ValueError):
        SilverConfig.from_widgets(widgets(catalog="c", as_of_date="03/11/2026"))
