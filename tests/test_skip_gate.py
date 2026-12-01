from lakehouse.control.calendar import skip_reason


def test_skip_when_expected_day_already_published():
    assert skip_reason("2026-11-30", "2026-11-30")
    assert skip_reason("2026-12-01", "2026-11-30")


def test_run_when_expected_day_not_published():
    assert skip_reason("2026-11-29", "2026-11-30") is None
    assert skip_reason(None, "2026-11-30") is None


def test_never_skip_without_expected_date():
    # dev / test: expected_lag_days = "" -> luôn chạy theo file có sẵn
    assert skip_reason("2026-11-30", None) is None


def test_manual_and_smoke_runs_are_never_skipped():
    assert skip_reason("2026-11-30", "2026-11-30", as_of_date="2026-11-30") is None
    assert skip_reason("2026-11-30", "2026-11-30", require_progress=True) is None
    assert skip_reason("2026-11-30", "2026-11-30", force=True) is None
