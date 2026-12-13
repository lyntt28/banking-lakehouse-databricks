"""Pipeline Gold: star schema + mart, có gate đối soát TRƯỚC khi publish.

Mỗi ngày dữ liệu (`build_and_publish`, các bước ở pipelines/gold_steps.py):
    1. build    - dim / fact / mart cần cho đối soát -> `gold_stage` (bản ứng viên)
    2. gate     - đối soát Silver = Gold, KPI thẻ vs file nguồn, tiền gửi vs deposit_summary.
                  Lệch -> GateFailed, bảng `gold` KHÔNG bị ghi (dashboard thấy batch cũ)
    3. publish  - ghi THÊM dòng của batch (batch_id = run_id) vào `gold`, vô hình với người đọc
    4. activate - 1 dòng vào `ops.published_batches` (1 commit = nguyên tử)
Sau khi kích hoạt (`_after_activation`):
    5. cleanup  - dọn dòng batch cũ (lỗi chỉ ghi log: người đọc không thấy batch cũ)
    6. views    - tạo / kiểm tra view gold_serving có định nghĩa đổi (lỗi -> FAILED)

Lỗi TRƯỚC kích hoạt: RESTORE các bảng đã ghi. Lỗi SAU kích hoạt: KHÔNG rollback (con trỏ đã
trỏ batch mới; RESTORE sẽ làm view trỏ vào batch không còn dữ liệu), run báo FAILED.

Ngày cần dựng = ngày Silver SUCCESS mà Gold chưa SUCCESS (hoặc đúng `as_of_date`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from pyspark.sql import SparkSession

from lakehouse.common.dates import check_date
from lakehouse.common.money import as_money
from lakehouse.common.names import fq
from lakehouse.common.ops_log import StepRecorder, log
from lakehouse.common.parallel import run_branches
from lakehouse.control import serving
from lakehouse.control.gold_tables import PUBLISHED_TABLES
from lakehouse.control.lock import ensure_held, writer_lock
from lakehouse.control.rollback import rollback_after_failure
from lakehouse.control.runs import ensure_ops_tables, record_run, record_versions, watermark
from lakehouse.pipelines import gold_steps as steps
from lakehouse.pipelines.gold_steps import GateChecks, GateFailed, gate_errors

# Xuất lại cho người gọi: GateChecks / GateFailed / gate_errors (gold_steps), as_money (money).
__all__ = [
    "PUBLISHED_TABLES",
    "GateChecks",
    "GateFailed",
    "GoldConfig",
    "NotReproducible",
    "PublishMismatch",
    "PublishState",
    "ServingViewsInvalid",
    "as_money",
    "assert_reproducible",
    "build_and_publish",
    "gate_errors",
    "pending_days",
    "run",
    "run_day",
]


@dataclass(frozen=True)
class GoldConfig:
    catalog: str
    as_of_date: str = ""
    # publish 3 nhánh loan / card / deposit song song. MẶC ĐỊNH TẮT: trên Spark local (metastore
    # nhúng) ghi Delta đồng thời đọc ra bảng schema rỗng (integration test); bật sau khi đã
    # kiểm chứng trên Databricks / Unity Catalog.
    parallel: bool = False

    def t(self, schema: str, table: str) -> str:
        return fq(self.catalog, schema, table)


class ServingViewsInvalid(RuntimeError):
    """Batch đã kích hoạt nhưng view gold_serving thiếu / không truy vấn được."""


class PublishMismatch(RuntimeError):
    """Nhánh publish ghi lệch danh mục control/gold_tables.py (thiếu hoặc thừa bảng). Lỗi code,
    không phải hạ tầng: chạy lại vẫn lệch -> không retry, sửa code rồi chạy lại."""


class NotReproducible(RuntimeError):
    """Silver không ở đúng trạng thái của ngày cần dựng Gold -> dựng ra sẽ sai ngày."""


@dataclass
class PublishState:
    """Trạng thái publish, để `run` biết lỗi xảy ra trước hay sau khi kích hoạt batch."""

    activated: bool = False


# ---------------------------------------------------------------- quy tắc (thuần Python)
def assert_reproducible(day: str, silver_watermark: str | None) -> None:
    """Gold ngày D chỉ dựng được khi Silver đang ở ĐÚNG ngày D.

    Silver giữ snapshot mới nhất (tài khoản, thẻ... MERGE theo khoá), nên Gold luôn đọc trạng
    thái của ngày watermark Silver (= ngày Silver SUCCESS mới nhất):
    - D < watermark: Silver đã tiến qua D, không còn trạng thái của D.
    - D > watermark hoặc chưa có watermark: Silver chưa xử lý D; dựng Gold lúc này sẽ gắn nhãn
      D cho dữ liệu của ngày khác (gate không phát hiện được vì 2 bên đọc cùng dữ liệu sai).
    """
    if silver_watermark is None or day > silver_watermark:
        raise NotReproducible(
            f"Không dựng Gold {day}: Silver chưa SUCCESS ngày này (Silver đang ở "
            f"{silver_watermark or 'chưa có ngày nào'}). Chạy Silver ngày {day} trước"
        )
    if day < silver_watermark:
        raise NotReproducible(
            f"Không dựng Gold {day}: Silver đã ở {silver_watermark}. Dựng lại ngày cũ = replay "
            "Silver + Gold từ ngày đó (dev/test: 05_backfill reset=true), xem docs/runbook.md"
        )


def serving_view_errors(
    expected: list[str], present: list[str], broken: dict[str, str]
) -> list[str]:
    errors = [f"thiếu view gold_serving.{t}" for t in expected if t not in present]
    errors += [f"view gold_serving.{t} lỗi: {e}" for t, e in broken.items()]
    return errors


def publish_mismatch(written: list[str]) -> list[str]:
    """Bảng khai báo trong control/gold_tables.py mà nhánh publish không ghi (hoặc ngược lại)
    -> chặn kích hoạt: batch thiếu bảng sẽ làm view của bảng đó lùi về batch cũ."""
    return sorted(set(PUBLISHED_TABLES) ^ set(written))


def pending_days(spark: SparkSession, cfg: GoldConfig) -> list[str]:
    if cfg.as_of_date:
        return [check_date(cfg.as_of_date)]
    wm = watermark(spark, cfg.catalog, "gold")
    cond = f"AND as_of_date > DATE'{check_date(wm)}'" if wm else ""
    return [
        str(r[0])
        for r in spark.sql(
            f"SELECT DISTINCT as_of_date FROM {cfg.t('ops', 'pipeline_runs')} "
            f"WHERE layer = 'silver' AND status = 'SUCCESS' {cond} ORDER BY as_of_date"
        ).collect()
    ]


# ---------------------------------------------------------------- 1 ngày: build -> activate
def build_and_publish(
    spark: SparkSession,
    cfg: GoldConfig,
    day_s: str,
    rec: StepRecorder,
    state: PublishState | None = None,
) -> dict:
    state = state if state is not None else PublishState()
    ctx = steps.DayContext(spark, cfg.catalog, day_s, rec.run_id)

    with rec.step("gold:build_stage") as s:
        st = steps.build_stage(ctx)
        s.rows_in, s.rows_out = st.n_loans, st.n_fact_loan

    with rec.step("gold:gate"):
        checks = steps.run_gate(ctx, st)
        log("gold_gate", as_of_date=day_s, run_id=rec.run_id, **checks.as_dict())

    with rec.step("gold:publish") as s:
        ensure_held(spark, cfg.catalog)  # mất khoá ghi -> dừng trước khi ghi Gold
        record_versions(
            spark,
            cfg.catalog,
            rec.run_id,
            day_s,
            "gold",
            [cfg.t("gold", t) for t in PUBLISHED_TABLES],
        )
        steps.publish_dims(ctx, st)
        # 3 nhánh ghi bảng khác nhau -> chạy song song được. Lần đầu (bảng Gold chưa có) chạy
        # tuần tự: tạo bảng đồng thời trên metastore dễ đụng nhau (bảng mới schema rỗng).
        all_exist = all(ctx.gold_exists(t) for t in PUBLISHED_TABLES)
        run_branches(
            {name: (lambda fn=fn: fn(ctx, st)) for name, fn in steps.BRANCHES.items()},
            parallel=cfg.parallel and all_exist,
        )
        if mismatch := publish_mismatch(ctx.written):
            raise PublishMismatch(f"Publish lệch danh mục control/gold_tables.py: {mismatch}")
        s.rows_out = st.n_fact_loan

        ensure_held(spark, cfg.catalog)  # mất khoá giữa chừng -> KHÔNG kích hoạt (rollback)
        # Câu lệnh CUỐI của bước publish; mọi lỗi sau đây không được rollback Gold.
        steps.activate(ctx, checks)
        state.activated = True
    return checks


def refresh_serving_views(spark: SparkSession, cfg: GoldConfig) -> list[str]:
    """Tạo lại view gold_serving có định nghĩa đổi rồi kiểm tra các view đó truy vấn được.
    Trả về các view đã tạo lại."""
    expected = [t for t in PUBLISHED_TABLES if spark.catalog.tableExists(cfg.t("gold", t))]
    views = serving.create_serving_views(spark, cfg.catalog)
    broken = {}
    for t in views.changed:
        try:
            spark.sql(f"SELECT * FROM {cfg.t('gold_serving', t)} LIMIT 0").collect()
        except Exception as e:  # noqa: BLE001
            broken[t] = f"{type(e).__name__}: {e}"
    errors = serving_view_errors(expected, views.present, broken)
    if errors:
        raise ServingViewsInvalid("; ".join(errors))
    return views.changed


def _after_activation(spark: SparkSession, cfg: GoldConfig, day: str, rec: StepRecorder) -> None:
    """Dọn batch cũ + view. Lỗi dọn dẹp không làm sai dữ liệu người đọc thấy -> chỉ ghi log
    (lần chạy sau dọn tiếp); lỗi view -> raise (người đọc có thể không thấy cột / bảng mới).
    Cả 2 bước ghi vào ops.task_runs như mọi bước khác."""
    try:
        with rec.step("gold:cleanup") as s:
            s.rows_out = len(serving.cleanup_after_activation(spark, cfg.catalog, day, rec.run_id))
    except Exception as e:  # noqa: BLE001
        log("gold_cleanup_failed", as_of_date=day, run_id=rec.run_id, error=str(e))
    with rec.step("gold:serving_views") as s:
        s.rows_out = len(refresh_serving_views(spark, cfg))


def _record_failure(
    spark: SparkSession,
    cfg: GoldConfig,
    day: str,
    rec: StepRecorder,
    msg: str,
    event: str,
    **fields,
) -> None:
    rec.flush(spark, cfg.t("ops", "task_runs"))
    record_run(spark, cfg.catalog, day, "gold", rec.run_id, "FAILED", msg)
    log(event, as_of_date=day, run_id=rec.run_id, **fields)


def run_day(spark: SparkSession, cfg: GoldConfig, day: str) -> None:
    """1 ngày Gold: build -> activate, rồi dọn + view; ghi RUNNING / SUCCESS / FAILED."""
    rec = StepRecorder(str(uuid.uuid4()), day, "gold")
    record_run(spark, cfg.catalog, day, "gold", rec.run_id, "RUNNING")
    state = PublishState()
    try:
        build_and_publish(spark, cfg, day, rec, state)
    except Exception as e:
        # commit kích hoạt có thể đã thành công dù client nhận lỗi (vd mất kết nối lúc commit)
        # -> hỏi lại con trỏ, không tin riêng biến state.activated
        activated = state.activated or serving.is_activated(spark, cfg.catalog, rec.run_id)
        msg = f"{type(e).__name__}: {e}" + rollback_after_failure(
            spark, cfg.catalog, "gold", day, rec.run_id, activated
        )
        _record_failure(spark, cfg, day, rec, msg, "gold_failed", activated=activated, error=str(e))
        raise
    try:
        _after_activation(spark, cfg, day, rec)
    except Exception as e:
        msg = (
            f"{type(e).__name__}: {e} | batch ĐÃ kích hoạt, view gold_serving cần sửa "
            "rồi chạy 03_gold/02_dashboard_views"
        )
        _record_failure(spark, cfg, day, rec, msg, "gold_serving_views_failed", error=str(e))
        raise
    rec.flush(spark, cfg.t("ops", "task_runs"))
    record_run(spark, cfg.catalog, day, "gold", rec.run_id, "SUCCESS")
    log("gold_published", as_of_date=day, run_id=rec.run_id)


# ---------------------------------------------------------------- điểm vào
def run(spark: SparkSession, cfg: GoldConfig) -> list[str]:
    with writer_lock(spark, cfg.catalog, "gold"):
        return _run(spark, cfg)


def _run(spark: SparkSession, cfg: GoldConfig) -> list[str]:
    ensure_ops_tables(spark, cfg.catalog)
    for schema in ("gold", "gold_stage"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(cfg.catalog, schema)}")
    days = pending_days(spark, cfg)
    log("gold_pending", catalog=cfg.catalog, days=days)
    silver_wm = watermark(spark, cfg.catalog, "silver")
    done = []
    for day in days:
        assert_reproducible(day, silver_wm)
        run_day(spark, cfg, day)
        done.append(day)
    return done
