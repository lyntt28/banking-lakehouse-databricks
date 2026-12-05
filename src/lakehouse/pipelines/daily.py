"""Chạy Silver cho mọi ngày chờ, rồi Gold cho mọi ngày Silver đã xong mà Gold còn nợ.

Không còn xen kẽ từng ngày: mọi bảng Silver giữ lịch sử theo ngày (snapshot theo ngày, SCD2,
hay insert-only - ADR-026), nên Gold của ngày D dựng được từ Silver bất kể Silver đã tiến tới
ngày nào. Silver vẫn chạy theo thứ tự ngày TĂNG DẦN (core_customers SCD2, ref_branches /
ref_products MERGE - xem `silver.OutOfOrder`).

Mỗi lần chạy (`_run`), theo thứ tự:
    1. correction - nguồn gửi lại file cho ngày = watermark Silver: chạy lại Silver ngày đó
                    trước các ngày mới. Ngày < watermark: dừng với CorrectionNeedsReplay
                    (SCD2 + bảng tham chiếu không ghi được vào quá khứ -> replay, runbook).
                    Chỉ soi trong cửa sổ `correction_window_days` ngày lùi từ watermark
                    (ADR-026); cũ hơn thì người vận hành replay, job không tự thấy
    2. plan       - các ngày chờ xử lý sau watermark Silver
    3. silver     - từng ngày theo thứ tự; WAITING (file chưa về) -> dừng ở ngày đó
    4. gold       - MỌI ngày Silver SUCCESS mà Gold chưa SUCCESS, kể cả ngày thiếu nằm GIỮA
                    các ngày đã publish (trước đây là lỗi `GoldGap`)
Bước 4 chạy cả khi bước 3 lỗi ở một ngày SAU: ngày đã qua đủ 2 gate thì Gold của nó vẫn được
dựng trong lần chạy này, rồi lỗi Silver mới được raise.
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
from lakehouse.control.runs import watermark
from lakehouse.pipelines import gold, silver
from lakehouse.transforms.silver import ORDER, TABLES


class CorrectionNeedsReplay(RuntimeError):
    """File sửa cho ngày cũ hơn watermark Silver: phải replay từ ngày đó, không tự xử lý.

    Ba bảng snapshot thực thể đã giữ lịch sử theo ngày (ADR-026) nên GHI LẠI được ngày cũ,
    nhưng chạy lại Silver của ngày đó vẫn bị `silver.OutOfOrder` chặn vì core_customers
    (SCD2) và ref_branches / ref_products (MERGE) không ghi được vào quá khứ."""


class NoProgress(RuntimeError):
    """Smoke test: job xanh nhưng không xử lý ngày nào -> không chứng minh được gì."""


# ---------------------------------------------------------------- quy tắc (thuần Python)
def assert_correction_replayable(corrections: list[str], silver_watermark: str | None) -> None:
    too_old = [d for d in corrections if silver_watermark and d < silver_watermark]
    if too_old:
        raise CorrectionNeedsReplay(
            f"Nguồn gửi file sửa cho {too_old} nhưng Silver đã ở {silver_watermark}: phải replay "
            "từ ngày đó (docs/incident_runbook.md mục 6). Chạy lại Silver ngày cũ bị chặn vì "
            "core_customers (SCD2) và ref_branches / ref_products (MERGE) không ghi được vào "
            "quá khứ - xem silver.OutOfOrder"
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
    replay (xem `correction_window_start`, ADR-026).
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
        NoProgress,
        silver.SourceFilesMissing,
        silver.DQGateFailed,
        silver.ReconciliationFailed,
        silver.OutOfOrder,
        gold.GateFailed,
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


def _gold(spark: SparkSession, cfg: silver.SilverConfig, day: str = "") -> list[str]:
    """Gold cho `day`, hoặc (day rỗng) cho MỌI ngày Silver SUCCESS mà Gold chưa SUCCESS."""
    return gold.run(
        spark, gold.GoldConfig(catalog=cfg.catalog, as_of_date=day, parallel=cfg.parallel)
    )


def _silver_days(spark: SparkSession, cfg: silver.SilverConfig) -> tuple[list[str], str | None]:
    """(ngày Silver cần chạy theo thứ tự tăng dần, ngày có file sửa nếu có).

    Ngày sửa (= watermark Silver) chạy trước các ngày mới: Gold của nó đã publish nên phải
    dựng lại từ Silver vừa sửa, `_run` ép dựng riêng."""
    silver_wm = watermark(spark, cfg.catalog, "silver")
    corrections = find_corrections(spark, cfg)
    assert_correction_replayable(corrections, silver_wm)
    days = _plan(spark, cfg, silver_wm)
    if silver_wm in corrections:
        log("daily_correction", catalog=cfg.catalog, as_of_date=silver_wm)
        return [silver_wm, *days], silver_wm
    return days, None


def _gold_phase(
    spark: SparkSession, cfg: silver.SilverConfig, reran: list[str], correction: str | None
) -> list[str]:
    """Gold của lần chạy: ngày sửa trước (Gold của nó đã SUCCESS nên KHÔNG nằm trong
    `gold_missing_days` -> phải ép dựng lại, nếu không bản sửa không bao giờ tới dashboard),
    rồi mọi ngày Silver đã xong mà Gold còn nợ."""
    done: list[str] = []
    if correction and correction in reran:
        done += _gold(spark, cfg, correction)
    done += [d for d in _gold(spark, cfg) if d not in done]
    return done


def _run(spark: SparkSession, cfg: silver.SilverConfig) -> list[str]:
    """Trả về MỌI ngày đã dựng xong Gold trong lần chạy này (ngày sửa, ngày Gold còn nợ và
    các ngày mới). Smoke test dựa vào danh sách này để biết job có làm gì."""
    silver.ensure_tables(spark, cfg)
    if cfg.as_of_date:  # chạy đúng 1 ngày (rerun / smoke test)
        if not silver.run(spark, cfg):
            log("daily_silver_waiting", catalog=cfg.catalog, as_of_date=cfg.as_of_date)
            return []
        return _gold(spark, cfg, cfg.as_of_date)

    days, correction = _silver_days(spark, cfg)
    log("daily_pending", catalog=cfg.catalog, days=days)
    reran: list[str] = []
    try:
        for d in days:
            if not silver.run(spark, replace(cfg, as_of_date=d)):
                # WAITING: file chưa về, chưa tới hạn SLA -> dừng ở ngày đó; Gold vẫn dựng cho
                # các ngày Silver đã xong, lần chạy sau làm tiếp. Ngày sửa chưa chạy lại được
                # Silver -> không ép dựng lại Gold của nó (không publish từ Silver chưa sửa).
                log("daily_silver_waiting", catalog=cfg.catalog, as_of_date=d)
                break
            reran.append(d)
    except Exception:
        # Silver của ngày SAU lỗi (thiếu file, DQ, hạ tầng): Gold của các ngày Silver ĐÃ xong
        # vẫn phải dựng trong lần chạy này - vòng lặp xen kẽ cũ dựng Gold ngay sau mỗi ngày,
        # và một ngày đã qua đủ 2 gate thì không có lý do gì để dashboard phải chờ lần chạy
        # sau. Lỗi khi dựng bù chỉ ghi log, KHÔNG che lỗi Silver gốc (lần chạy sau bù tiếp,
        # xem `gold_missing_days`).
        if reran:
            try:
                _gold_phase(spark, cfg, reran, correction)
            except Exception as e:  # noqa: BLE001
                log(
                    "daily_gold_catchup_failed",
                    catalog=cfg.catalog,
                    error=f"{type(e).__name__}: {e}"[:500],
                )
        raise
    return _gold_phase(spark, cfg, reran, correction)
