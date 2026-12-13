"""Chạy Silver -> Gold XEN KẼ từng ngày.

Vì sao không chạy hết Silver rồi mới Gold: các bảng Silver dạng snapshot (core_accounts,
card_master, ...) được MERGE theo khóa, chỉ giữ trạng thái MỚI NHẤT. Gold của ngày D phải được
dựng ngay sau Silver ngày D, trước khi Silver ngày D+1 ghi đè. Job bị gián đoạn nhiều ngày ->
lần chạy sau xử lý D, D+1, ... mỗi ngày đủ Silver + Gold.

Mỗi lần chạy (`_run`), theo thứ tự:
    1. plan             - các ngày chờ xử lý sau watermark Silver
    2. correction       - nguồn gửi lại file cho ngày = watermark Silver: chạy lại Silver rồi Gold
                          ngày đó. Ngày < watermark: dừng với CorrectionNeedsReplay (runbook).
                          Chỉ soi trong cửa sổ `correction_window_days` ngày lùi từ watermark
                          (ADR-023); cũ hơn thì người vận hành replay, job không tự thấy
    3. gold catch-up    - Silver đã xong mà Gold chưa (Gold lỗi gate / hạ tầng lần trước)
Trước bước 2 và 3: Gold thiếu ngày nào CŨ HƠN watermark Silver (so từng ngày, không chỉ
watermark) -> dừng với GoldGap, kể cả khi đang có correction.
    4. ngày mới         - mỗi ngày: Silver rồi Gold; Silver WAITING (file chưa về) -> dừng
"""

from __future__ import annotations

import time
from dataclasses import replace

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.common.ops_log import log
from lakehouse.control.calendar import (
    corrected_days,
    correction_window_start,
    pending_dates,
)
from lakehouse.control.lock import writer_lock
from lakehouse.control.runs import gold_missing_days, watermark
from lakehouse.pipelines import gold, silver
from lakehouse.transforms.silver import ORDER, TABLES


class CorrectionNeedsReplay(RuntimeError):
    """File sửa cho ngày cũ hơn watermark Silver: phải replay từ ngày đó, không tự xử lý."""


class GoldGap(RuntimeError):
    """Silver đã SUCCESS nhiều ngày mà Gold chưa dựng: các ngày giữa không dựng lại được nữa."""


class NoProgress(RuntimeError):
    """Smoke test: job xanh nhưng không xử lý ngày nào -> không chứng minh được gì."""


# ---------------------------------------------------------------- quy tắc (thuần Python)
def assert_no_gold_gap(gold_missing: list[str], silver_watermark: str) -> None:
    """Gold chỉ dựng được ngày = watermark Silver. Thiếu thêm ngày cũ hơn -> báo lỗi rõ ràng,
    không âm thầm bỏ qua (thường do chạy riêng notebook Silver nhiều ngày)."""
    older = [d for d in gold_missing if d < silver_watermark]
    if older:
        raise GoldGap(
            f"Gold thiếu {older} nhưng Silver đã ở {silver_watermark}: phải replay "
            "từ ngày đó (docs/incident_runbook.md mục 6)"
        )


def assert_correction_replayable(corrections: list[str], silver_watermark: str | None) -> None:
    too_old = [d for d in corrections if silver_watermark and d < silver_watermark]
    if too_old:
        raise CorrectionNeedsReplay(
            f"Nguồn gửi file sửa cho {too_old} nhưng Silver đã ở {silver_watermark}: phải replay "
            "từ ngày đó (docs/incident_runbook.md mục 6), job không tự ghi đè quá khứ"
        )


def resolve_as_of(value: str, silver_watermark: str | None) -> str:
    """`latest` = chạy lại ngày Silver mới nhất (idempotent): smoke test luôn đi qua đủ
    Silver -> gate -> publish Gold, kể cả khi không có file mới."""
    if value != "latest":
        return value
    if not silver_watermark:
        raise NoProgress(
            "as_of_date=latest nhưng chưa có ngày Silver SUCCESS nào: nạp dữ liệu "
            "và chạy job lần đầu trước khi smoke test"
        )
    return silver_watermark


def assert_progress(days: list[str]) -> None:
    if not days:
        raise NoProgress(
            "require_progress=true nhưng job không xử lý ngày nào "
            "(không có ngày chờ / file chưa về)"
        )


# ---------------------------------------------------------------- đọc trạng thái
def find_corrections(spark: SparkSession, cfg: silver.SilverConfig) -> list[str]:
    """Ngày Silver SUCCESS mà Bronze nhận thêm file sau thời điểm đó (nguồn gửi file sửa).

    Chỉ xét cửa sổ `cfg.correction_window_days` ngày lùi từ watermark Silver, ở CẢ hai phía:
    `ops.pipeline_runs` và `_as_of_date` của Bronze. Quét mọi ngày Bronze mỗi lần chạy làm chi
    phí tăng theo số ngày đã nạp, mà correction cũ hơn watermark dù sao cũng chỉ sửa được bằng
    replay (xem `correction_window_start`, ADR-023).
    """
    runs = cfg.t("ops", "pipeline_runs")
    done = {
        str(r[0]): r[1]
        for r in spark.sql(
            f"SELECT as_of_date, max(finished_at) FROM {runs} WHERE layer = 'silver' "
            "AND status = 'SUCCESS' GROUP BY as_of_date"
        ).collect()
    }
    if not done:
        return []
    since = correction_window_start(max(done), cfg.correction_window_days)
    done = {d: ts for d, ts in done.items() if d >= since}
    if not done:
        return []
    loads = None
    for name in ORDER:
        df = (
            spark.table(cfg.t("bronze", TABLES[name].bronze))
            .filter(F.col("_as_of_date") >= F.lit(since).cast("date"))
            .groupBy("_as_of_date")
            .agg(F.max("_load_ts").alias("ts"))
        )
        loads = df if loads is None else loads.unionByName(df)
    last = {str(r[0]): r[1] for r in loads.groupBy("_as_of_date").agg(F.max("ts")).collect()}
    return corrected_days(last, done)


def _plan(spark: SparkSession, cfg: silver.SilverConfig, silver_wm: str | None) -> list[str]:
    return pending_dates(
        silver.bronze_dates(spark, cfg),
        silver_wm,
        daily_from=cfg.daily_from or None,
        expected_until=cfg.expected_until(),
    )


# ---------------------------------------------------------------- thử lại lỗi hạ tầng
def business_errors() -> tuple[type[BaseException], ...]:
    """Lỗi nghiệp vụ / dữ liệu: chạy lại ngay cũng ra đúng lỗi đó -> KHÔNG thử lại, dừng + email.
    Mọi lỗi khác (mạng, storage timeout, cluster) coi là hạ tầng -> được thử lại."""
    from lakehouse.control.lock import LockLost, WriterBusy

    return (
        CorrectionNeedsReplay,
        GoldGap,
        NoProgress,
        silver.SourceFilesMissing,
        silver.DQGateFailed,
        silver.ReconciliationFailed,
        silver.OutOfOrder,
        gold.GateFailed,
        gold.NotReproducible,
        gold.PublishMismatch,
        gold.ServingViewsInvalid,
        WriterBusy,
        LockLost,
        ValueError,
        PermissionError,
    )


def run_with_retries(
    runner, attempts: int = 2, wait_s: float = 120.0, sleep=time.sleep
) -> list[str]:
    """Chạy `runner()`; lỗi hạ tầng -> đợi `wait_s` rồi chạy lại (tối đa `attempts` lần).
    An toàn vì pipeline idempotent: lần trước lỗi đã rollback phần chưa kích hoạt, lần sau
    tính lại ngày chờ từ watermark."""
    for attempt in range(1, attempts + 1):
        try:
            return runner()
        except business_errors():
            raise
        except Exception as e:  # noqa: BLE001
            if attempt == attempts:
                raise
            log("daily_retry", attempt=attempt, error=f"{type(e).__name__}: {e}"[:500])
            sleep(wait_s)
    return []


# ---------------------------------------------------------------- 1 lần chạy
def run(spark: SparkSession, cfg: silver.SilverConfig) -> list[str]:
    # 1 khoá cho cả lần chạy: job bảo trì / backfill / chạy tay không chen giữa Silver và Gold
    with writer_lock(spark, cfg.catalog, "daily"):
        return _run(spark, cfg)


def _gold(spark: SparkSession, cfg: silver.SilverConfig, day: str) -> list[str]:
    return gold.run(
        spark, gold.GoldConfig(catalog=cfg.catalog, as_of_date=day, parallel=cfg.parallel)
    )


def _run(spark: SparkSession, cfg: silver.SilverConfig) -> list[str]:
    """Trả về MỌI ngày đã dựng xong Gold trong lần chạy này: ngày sửa (correction), ngày Gold
    còn nợ (recovery) và các ngày mới. Smoke test dựa vào danh sách này để biết job có làm gì."""
    silver.ensure_tables(spark, cfg)
    done: list[str] = []
    if cfg.as_of_date:  # chạy đúng 1 ngày (rerun / smoke test)
        days = [cfg.as_of_date]
    else:
        silver_wm = watermark(spark, cfg.catalog, "silver")
        days = _plan(spark, cfg, silver_wm)
        corrections = find_corrections(spark, cfg)
        assert_correction_replayable(corrections, silver_wm)
        gold_missing = gold_missing_days(spark, cfg.catalog)
        if silver_wm:
            # trước correction lẫn recovery: ngày Gold thiếu cũ hơn watermark không tự bù được
            assert_no_gold_gap(gold_missing, silver_wm)
        if silver_wm in corrections:
            # file sửa cho ngày mới nhất: xử lý lại Silver trước, rồi mới dựng Gold
            log("daily_correction", catalog=cfg.catalog, as_of_date=silver_wm)
            if not silver.run(spark, replace(cfg, as_of_date=silver_wm)):
                # Silver WAITING (file sửa chưa về đủ): KHÔNG dựng Gold từ Silver cũ; lần chạy
                # sau vẫn thấy correction (file mới hơn lần Silver SUCCESS) và làm lại
                log("daily_correction_waiting", catalog=cfg.catalog, as_of_date=silver_wm)
                return done
            done += _gold(spark, cfg, silver_wm)
        elif silver_wm in gold_missing:
            # Gold còn nợ ngày mà Silver đã xong và không có file mới -> dựng lại từ Silver
            done += _gold(spark, cfg, silver_wm)
    log("daily_pending", catalog=cfg.catalog, days=days)
    for d in days:
        if not silver.run(spark, replace(cfg, as_of_date=d)):
            break  # WAITING: file chưa về, chưa tới hạn SLA -> dừng, lần chạy sau làm tiếp
        _gold(spark, cfg, d)
        done.append(d)
    return done
