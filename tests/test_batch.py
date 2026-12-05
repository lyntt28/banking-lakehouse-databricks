import pytest

from lakehouse.contract import missing_tables, required_tables
from lakehouse.control.calendar import (
    business_dates,
    corrected_days,
    correction_window_start,
    pending_dates,
)
from lakehouse.control.runs import assert_fresh, assert_reset_allowed
from lakehouse.transforms.silver import ORDER


def test_pending_dates_catches_up_after_outage():
    # job dừng 24/11, 25/11: lần chạy 26/11 phải xử lý đủ 3 ngày, đúng thứ tự
    bronze = ["2026-11-26", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-25"]
    assert pending_dates(bronze, "2026-11-23") == ["2026-11-24", "2026-11-25", "2026-11-26"]


def test_pending_dates_first_run_and_explicit_rerun():
    assert pending_dates(["2026-11-02", "2026-11-01"], None) == ["2026-11-01", "2026-11-02"]
    assert pending_dates(["2026-11-02"], "2026-11-02") == []
    assert pending_dates(["2026-11-02"], "2026-11-02", "2026-11-01") == ["2026-11-01"]
    with pytest.raises(ValueError):
        pending_dates([], None, "2026-11-01' OR 1=1")
    assert pending_dates([], None) == []


def test_pending_dates_does_not_skip_a_day_without_files():
    # 25/11 chưa có file: vẫn phải nằm trong danh sách -> Silver dừng ở 25/11 (thiếu file),
    # watermark không nhảy sang 26/11 và bỏ quên 25/11 khi file gửi trễ.
    bronze = ["2026-11-24", "2026-11-26"]
    assert pending_dates(bronze, None) == ["2026-11-24", "2026-11-25", "2026-11-26"]
    assert pending_dates(bronze, "2026-11-24") == ["2026-11-25", "2026-11-26"]
    # file 25/11 về trễ, watermark vẫn ở 24/11 -> xử lý tiếp từ 25/11
    assert pending_dates(bronze + ["2026-11-25"], "2026-11-24") == ["2026-11-25", "2026-11-26"]


def test_pending_dates_respects_holidays():
    assert pending_dates(
        ["2026-11-24", "2026-11-26"], None, holidays=frozenset({"2026-11-25"})
    ) == ["2026-11-24", "2026-11-26"]
    assert business_dates("2026-11-30", "2026-12-02") == ["2026-11-30", "2026-12-01", "2026-12-02"]


def test_missing_required_file_is_detected():
    counts = {t: 10 for t in ORDER}
    assert missing_tables(counts, ORDER) == []
    counts["core_transactions"] = 0
    counts["ref_branches"] = 0  # bảng tham chiếu: không gửi hằng ngày -> bỏ qua
    assert missing_tables(counts, ORDER) == ["core_transactions"]
    assert "ref_targets" not in required_tables(ORDER)


def test_reset_blocked_on_prod():
    assert_reset_allowed("bank_dev")
    assert_reset_allowed("bank_test")
    with pytest.raises(PermissionError):
        assert_reset_allowed("bank_prod")


def test_freshness_gate():
    assert_fresh("2026-11-25", "2026-11-26", 2)
    with pytest.raises(RuntimeError):
        assert_fresh("2026-11-20", "2026-11-26", 2)
    with pytest.raises(RuntimeError):
        assert_fresh(None, "2026-11-26", 2)


def test_correction_window_start_bounds_the_bronze_scan():
    # cửa sổ tính LÙI từ watermark Silver; vượt mốc tháng vẫn đúng
    assert correction_window_start("2026-11-30", 35) == "2026-10-26"
    assert correction_window_start("2026-01-01", 1) == "2025-12-31"
    # 0 = chỉ soi đúng ngày watermark
    assert correction_window_start("2026-11-30", 0) == "2026-11-30"
    with pytest.raises(ValueError, match="correction_window_days"):
        correction_window_start("2026-11-30", -1)
    with pytest.raises(ValueError, match="Ngày không hợp lệ"):
        correction_window_start("30/11/2026", 7)


def test_corrected_days_ignores_dates_outside_the_window():
    """Ghép `correction_window_start` + `corrected_days`: ngày cũ hơn cửa sổ bị loại khỏi
    `silver_done_at` trước khi so, nên không bị báo là correction (xem find_corrections)."""
    loaded = {"2026-09-01": 20, "2026-11-30": 20}
    done = {"2026-09-01": 10, "2026-11-30": 10}
    assert corrected_days(loaded, done) == ["2026-09-01", "2026-11-30"]
    since = correction_window_start("2026-11-30", 35)
    in_window = {d: ts for d, ts in done.items() if d >= since}
    assert corrected_days(loaded, in_window) == ["2026-11-30"]


def test_corrected_days_detects_files_loaded_after_silver_success():
    done = {"2026-11-24": "2026-11-25 01:00", "2026-11-25": "2026-11-26 01:00"}
    loaded = {
        "2026-11-24": "2026-11-25 00:30",  # nạp trước Silver -> bình thường
        "2026-11-25": "2026-11-26 09:00",  # file sửa nạp sau Silver -> correction
        "2026-11-26": "2026-11-27 00:30",
    }  # chưa có Silver -> ngày mới, không phải sửa
    assert corrected_days(loaded, done) == ["2026-11-25"]
    assert corrected_days(loaded, {}) == []


# ---- lịch lịch sử (cuối tháng) vs lịch hằng ngày; ngày dự kiến + SLA
def test_history_month_ends_do_not_require_mid_month_days():
    from lakehouse.control.calendar import daily_start

    hist = ["2025-10-31", "2025-11-30", "2025-12-31", "2026-01-31"]
    daily = ["2026-02-01", "2026-02-02", "2026-02-03"]
    assert daily_start(hist + daily) == "2026-01-31"
    # backfill lịch sử từ đầu: chỉ các ngày cuối tháng, rồi từng ngày
    assert pending_dates(hist + daily, None) == hist + daily
    # đang giữa lịch sử: ngày kế tiếp là cuối tháng sau, không phải 01/12
    assert pending_dates(hist + daily, "2025-11-30") == hist[2:] + daily
    # trong giai đoạn hằng ngày vẫn bắt được ngày thiếu
    assert pending_dates(hist + ["2026-02-01", "2026-02-03"], "2026-01-31") == daily
    # chỉ định rõ ngày bắt đầu hằng ngày
    assert pending_dates(["2026-01-31", "2026-02-02"], None, daily_from="2026-02-01") == [
        "2026-01-31",
        "2026-02-01",
        "2026-02-02",
    ]


def test_expected_until_detects_today_without_any_file():
    # file mới nhất là 25/11, sáng 27/11 phải có file 26/11 -> 26/11 nằm trong danh sách chờ
    assert pending_dates(
        ["2026-11-24", "2026-11-25"], "2026-11-25", expected_until="2026-11-26"
    ) == ["2026-11-26"]
    assert pending_dates(["2026-11-24", "2026-11-25"], "2026-11-25") == []
    assert pending_dates(["2026-11-26"], "2026-11-26", expected_until="2026-11-26") == []


def test_expected_processing_date_and_sla():
    from datetime import datetime

    from lakehouse.control.calendar import expected_processing_date, missing_status, sla_deadline

    assert expected_processing_date(datetime(2026, 11, 27, 6, 30), 1) == "2026-11-26"
    assert sla_deadline("2026-11-26", 1, 9) == datetime(2026, 11, 27, 9, 0)
    assert missing_status("2026-11-26", datetime(2026, 11, 27, 6, 30), 1, 9) == "WAITING"
    assert missing_status("2026-11-26", datetime(2026, 11, 27, 9, 30), 1, 9) == "LATE"
    assert missing_status("2026-11-20", datetime(2026, 11, 27, 6, 30), 1, 9) == "LATE"


def _daily_with_state(monkeypatch, *, silver_wm, corrections, gold_missing, plan=()):
    """daily._run với trạng thái giả (không cần Spark): ghi lại các ngày Silver / Gold chạy.

    `_gold` giả: gọi với 1 ngày -> dựng đúng ngày đó; gọi không có ngày (catch-up) -> dựng
    mọi ngày Gold còn nợ, như `gold.pending_days` thật."""
    from lakehouse.pipelines import daily

    calls = []
    monkeypatch.setattr(daily.silver, "ensure_tables", lambda spark, cfg: None)
    monkeypatch.setattr(daily, "watermark", lambda spark, catalog, layer: silver_wm)
    monkeypatch.setattr(daily, "_plan", lambda spark, cfg, wm: list(plan))
    monkeypatch.setattr(daily, "find_corrections", lambda spark, cfg: corrections)
    monkeypatch.setattr(
        daily.silver, "run", lambda spark, cfg: calls.append(("silver", cfg.as_of_date)) or [1]
    )

    def fake_gold(spark, cfg, day=""):
        days = [day] if day else list(gold_missing)
        calls.extend(("gold", d) for d in days)
        return days

    monkeypatch.setattr(daily, "_gold", fake_gold)
    return daily, calls


def test_gold_catches_up_every_missing_day(monkeypatch):
    """Silver giữ lịch sử theo ngày (ADR-026): ngày Gold thiếu nằm GIỮA các ngày đã publish
    được dựng lại, không còn là lỗi `GoldGap`."""
    from lakehouse.pipelines.silver import SilverConfig

    daily, calls = _daily_with_state(
        monkeypatch,
        silver_wm="2026-11-03",
        corrections=[],
        gold_missing=["2026-11-01", "2026-11-03"],
    )
    assert daily._run(None, SilverConfig(catalog="c")) == ["2026-11-01", "2026-11-03"]
    assert calls == [("gold", "2026-11-01"), ("gold", "2026-11-03")]


def test_recovery_rebuilds_missing_day(monkeypatch):
    from lakehouse.pipelines.silver import SilverConfig

    daily, calls = _daily_with_state(
        monkeypatch, silver_wm="2026-11-03", corrections=[], gold_missing=["2026-11-03"]
    )
    assert daily._run(None, SilverConfig(catalog="c")) == ["2026-11-03"]
    assert calls == [("gold", "2026-11-03")]


def test_correction_reruns_silver_then_rebuilds_that_gold_day(monkeypatch):
    """Ngày sửa: Gold của nó ĐÃ SUCCESS nên không nằm trong `gold_missing` -> phải ép dựng
    lại, nếu không bản sửa sẽ không bao giờ tới dashboard."""
    from lakehouse.pipelines.silver import SilverConfig

    daily, calls = _daily_with_state(
        monkeypatch, silver_wm="2026-11-03", corrections=["2026-11-03"], gold_missing=[]
    )
    assert daily._run(None, SilverConfig(catalog="c")) == ["2026-11-03"]
    assert calls == [("silver", "2026-11-03"), ("gold", "2026-11-03")]


def test_silver_runs_all_days_before_gold(monkeypatch):
    """Không còn xen kẽ: Silver chạy hết các ngày chờ, rồi Gold mới dựng."""
    from lakehouse.pipelines.silver import SilverConfig

    daily, calls = _daily_with_state(
        monkeypatch,
        silver_wm="2026-11-01",
        corrections=[],
        gold_missing=["2026-11-02", "2026-11-03"],
        plan=["2026-11-02", "2026-11-03"],
    )
    assert daily._run(None, SilverConfig(catalog="c")) == ["2026-11-02", "2026-11-03"]
    assert calls == [
        ("silver", "2026-11-02"),
        ("silver", "2026-11-03"),
        ("gold", "2026-11-02"),
        ("gold", "2026-11-03"),
    ]


def test_gold_missing_days_finds_gap_between_published_days(spark):
    """Gold SUCCESS ngày 1 và 3, thiếu ngày 2: watermark Gold (= ngày 3) không thấy, anti-join
    theo từng ngày phải thấy."""
    from lakehouse.control.runs import gold_missing_days

    spark.sql("DROP SCHEMA IF EXISTS ops CASCADE")
    spark.sql("CREATE SCHEMA ops")
    rows = [
        (d, layer, f"{layer}-{d}", "SUCCESS")
        for d in ("2026-11-01", "2026-11-02", "2026-11-03")
        for layer in ("silver", "gold")
        if not (layer == "gold" and d == "2026-11-02")
    ]
    rows.append(("2026-11-02", "gold", "gold-failed", "FAILED"))
    (
        spark.createDataFrame(rows, "as_of_date string, layer string, run_id string, status string")
        .selectExpr("CAST(as_of_date AS DATE) AS as_of_date", "layer", "run_id", "status")
        .write.format("delta")
        .saveAsTable("ops.pipeline_runs")
    )
    try:
        assert gold_missing_days(spark, "") == ["2026-11-02"]
    finally:
        spark.sql("DROP SCHEMA IF EXISTS ops CASCADE")


def test_correction_waiting_does_not_build_gold(monkeypatch):
    """Regression: Silver của ngày sửa trả về WAITING (file sửa chưa đủ) -> KHÔNG dựng Gold từ
    Silver cũ, dừng lần chạy."""
    from lakehouse.pipelines.silver import SilverConfig

    daily, calls = _daily_with_state(
        monkeypatch, silver_wm="2026-11-03", corrections=["2026-11-03"], gold_missing=[]
    )
    monkeypatch.setattr(
        daily.silver, "run", lambda spark, cfg: calls.append(("silver", cfg.as_of_date)) and []
    )
    assert daily._run(None, SilverConfig(catalog="c")) == []
    assert calls == [("silver", "2026-11-03")]  # không có ("gold", ...)


def test_silver_failure_on_a_later_day_still_builds_gold_for_the_earlier_ones(monkeypatch):
    """Regression (bỏ vòng lặp xen kẽ): Silver ngày D1 xong, ngày D2 lỗi (thiếu file / DQ /
    hạ tầng) -> Gold D1 vẫn phải dựng trong LẦN CHẠY NÀY rồi mới raise.

    Vòng lặp xen kẽ cũ dựng Gold ngay sau mỗi ngày Silver, nên một ngày đã qua đủ 2 gate
    không bao giờ phải chờ lần chạy sau. "Silver hết rồi mới Gold" làm mất tính chất đó nếu
    không bắt lỗi."""
    from lakehouse.pipelines.silver import SilverConfig, SourceFilesMissing

    daily, calls = _daily_with_state(
        monkeypatch,
        silver_wm=None,
        corrections=[],
        gold_missing=["2026-11-01"],
        plan=["2026-11-01", "2026-11-02"],
    )

    def silver_run(spark, cfg):
        calls.append(("silver", cfg.as_of_date))
        if cfg.as_of_date == "2026-11-02":
            raise SourceFilesMissing("thiếu file nguồn (giả lập)")
        return [cfg.as_of_date]

    monkeypatch.setattr(daily.silver, "run", silver_run)
    with pytest.raises(SourceFilesMissing):
        daily._run(None, SilverConfig(catalog="c"))
    assert calls == [
        ("silver", "2026-11-01"),
        ("silver", "2026-11-02"),
        ("gold", "2026-11-01"),
    ]


def test_gold_catchup_error_does_not_mask_the_silver_failure(monkeypatch):
    """Lỗi khi dựng Gold bù ở nhánh lỗi chỉ được ghi log: người vận hành phải thấy lỗi Silver
    gốc (thiếu file), không phải lỗi phát sinh lúc dựng bù."""
    from lakehouse.pipelines.silver import SilverConfig, SourceFilesMissing

    daily, calls = _daily_with_state(
        monkeypatch,
        silver_wm=None,
        corrections=[],
        gold_missing=["2026-11-01"],
        plan=["2026-11-01", "2026-11-02"],
    )

    def silver_run(spark, cfg):
        calls.append(("silver", cfg.as_of_date))
        if cfg.as_of_date == "2026-11-02":
            raise SourceFilesMissing("thiếu file nguồn (giả lập)")
        return [cfg.as_of_date]

    def gold_boom(spark, cfg, day=""):
        raise OSError("storage timeout (giả lập)")

    monkeypatch.setattr(daily.silver, "run", silver_run)
    monkeypatch.setattr(daily, "_gold", gold_boom)
    with pytest.raises(SourceFilesMissing):  # KHÔNG phải OSError
        daily._run(None, SilverConfig(catalog="c"))


def test_silver_waiting_still_builds_gold_for_days_already_done(monkeypatch):
    """Ngày mới chưa có file (WAITING) không được chặn Gold của các ngày Silver đã xong."""
    from lakehouse.pipelines.silver import SilverConfig

    daily, calls = _daily_with_state(
        monkeypatch,
        silver_wm="2026-11-01",
        corrections=[],
        gold_missing=["2026-11-01"],
        plan=["2026-11-02"],
    )
    monkeypatch.setattr(
        daily.silver, "run", lambda spark, cfg: calls.append(("silver", cfg.as_of_date)) and []
    )
    assert daily._run(None, SilverConfig(catalog="c")) == ["2026-11-01"]
    assert calls == [("silver", "2026-11-02"), ("gold", "2026-11-01")]


def test_retry_only_infrastructure_errors():
    from lakehouse.pipelines import daily
    from lakehouse.pipelines.silver import DQGateFailed

    waits, attempts = [], []

    def flaky():
        attempts.append(1)
        if len(attempts) == 1:
            raise OSError("storage timeout")
        return ["2026-11-03"]

    assert daily.run_with_retries(flaky, attempts=2, wait_s=5, sleep=waits.append) == ["2026-11-03"]
    assert waits == [5]

    def dq_fail():
        attempts.append(1)
        raise DQGateFailed("vượt ngưỡng")

    attempts.clear()
    with pytest.raises(DQGateFailed):
        daily.run_with_retries(dq_fail, attempts=3, wait_s=5, sleep=waits.append)
    assert len(attempts) == 1  # lỗi nghiệp vụ: không thử lại

    def always_down():
        raise OSError("down")

    with pytest.raises(OSError):
        daily.run_with_retries(always_down, attempts=2, wait_s=1, sleep=lambda s: None)
