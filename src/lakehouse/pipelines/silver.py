"""Pipeline Silver: bronze -> ép kiểu, khử trùng, DQ gate, MERGE / SCD2.

Notebook `src/02_silver/01_silver_transform.py` chỉ đọc widget rồi gọi `run()`. Mọi logic ở đây
import và test được trên Spark + Delta local (tests/integration).

Mỗi ngày dữ liệu (`process_day`):
    1. check_manifest - bảng bắt buộc thiếu / chưa đủ file -> SourceFilesMissing (ops.file_manifest)
    2. check_tables   - từng bảng theo tầng khoá ngoại (`dependency_levels`): ép kiểu, DQ, ghi
                        bản ứng viên vào silver_stage
    3. record_dq      - ghi ops.dq_results + ops.dq_quarantine của CẢ ngày (2 commit, không phải
                        2 commit / bảng)
    4. gate           - ngưỡng DQ từng rule + tổng kiểm soát (dư nợ vay bị cách ly) + đối soát
                        số dòng; lệch -> dừng, bảng silver chưa
                        bị đụng (bảng thứ 5 lỗi thì 4 bảng trước vẫn nguyên bản cũ)
    5. publish        - silver_stage -> silver (lưu version trước khi ghi; lỗi giữa chừng ->
                        RESTORE mọi bảng đã ghi, như Gold)
Trạng thái: ops.pipeline_runs (RUNNING/SUCCESS/FAILED/WAITING) + ops.task_runs (từng bước).
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.common.dates import DEFAULT_TZ, check_date
from lakehouse.common.delta_io import merge_upsert, overwrite, overwrite_date, scd2_upsert
from lakehouse.common.frames import union_all
from lakehouse.common.names import fq
from lakehouse.common.ops_log import StepRecorder, log
from lakehouse.contract import (
    incomplete_tables,
    manifest_status,
    missing_file_groups,
    missing_tables,
    required_tables,
)
from lakehouse.control.calendar import expected_processing_date, missing_status, pending_dates
from lakehouse.control.lock import ensure_held, writer_lock
from lakehouse.control.rollback import rollback_after_failure
from lakehouse.control.runs import ensure_ops_tables, record_run, record_versions, watermark
from lakehouse.transforms.dq import breached_rules, dq_summary
from lakehouse.transforms.silver import SilverResult, prepare_silver, quarantine_records
from lakehouse.transforms.silver_tables import CUSTOMER_TRACKED, ORDER, TABLES, SilverTable


@dataclass(frozen=True)
class SilverConfig:
    catalog: str
    as_of_date: str = ""  # trống = mọi ngày sau watermark
    max_fail_pct: float = 5.0
    # lịch: trước daily_from chỉ đòi snapshot cuối tháng (lịch sử); trống = tự suy ra
    daily_from: str = ""
    # ngày dự kiến + SLA: None = tắt (dev/test chạy theo file có sẵn). Prod: 1 = sáng nay phải
    # có file của hôm qua; thiếu trước sla_hour (giờ địa phương, xem `tz`) -> WAITING,
    # quá giờ -> FAILED
    expected_lag_days: int | None = None
    sla_hour: int = 9
    now: str = ""  # giờ hiện tại (ISO, giờ địa phương) - chỉ để test; trống = giờ thật
    # múi giờ nghiệp vụ: quyết định "hôm nay" cho ngày dự kiến + hạn SLA. Đến từ tham số job
    # `timezone` (biến bundle `timezone`), không hardcode trong logic.
    tz: str = DEFAULT_TZ

    @classmethod
    def from_widgets(cls, get: Callable[[str], str], as_of_date: str | None = None) -> SilverConfig:
        """Dựng cấu hình từ widget notebook (`dbutils.widgets.get`), test được không cần
        Databricks. Widget trống -> giá trị mặc định của dataclass này, nên mặc định (sla_hour,
        tz, ...) chỉ khai báo một chỗ. `as_of_date`: truyền khi notebook đã
        tự xử lý widget đó (vd giá trị "latest" của smoke test)."""

        def text(name: str) -> str:
            return get(name).strip()

        def number(name: str, cast: Callable[[str], float | int]) -> float | int | None:
            value = text(name)
            return cast(value) if value else None

        as_of = text("as_of_date") if as_of_date is None else as_of_date
        optional = {
            "max_fail_pct": number("max_fail_pct", float),
            "sla_hour": number("sla_hour", int),
            "tz": text("timezone") or None,
        }
        return cls(
            catalog=text("catalog"),
            as_of_date=check_date(as_of) if as_of else "",
            expected_lag_days=number("expected_lag_days", int),
            daily_from=text("daily_from"),
            **{k: v for k, v in optional.items() if v is not None},
        )

    def now_local(self) -> datetime:
        if self.now:
            return datetime.fromisoformat(self.now)
        return datetime.now(ZoneInfo(self.tz)).replace(tzinfo=None)

    def expected_until(self) -> str | None:
        if self.expected_lag_days is None:
            return None
        return expected_processing_date(self.now_local(), self.expected_lag_days)

    def t(self, schema: str, table: str) -> str:
        return fq(self.catalog, schema, table)


class OutOfOrder(RuntimeError):
    """Chạy lại ngày cũ hơn watermark: MERGE snapshot ngày cũ sẽ ghi đè trạng thái mới hơn."""


class SourceFilesMissing(RuntimeError):
    """Ngày chưa đủ file nguồn bắt buộc (thiếu bảng hoặc thiếu nhóm file): dừng, chờ file về
    rồi chạy lại. Watermark không tiến."""


class DQGateFailed(RuntimeError):
    """Một rule DQ vượt ngưỡng (`max_fail_pct` hoặc rule critical): không ghi Silver ngày này.
    Xem ops.dq_quarantine / ops.dq_results, sửa nguồn rồi chạy lại."""


class ControlTotalFailed(DQGateFailed):
    """Phần tổng kiểm soát (vd dư nợ vay) bị cách ly vượt `max_fail_pct` % tổng của file nguồn:
    không ghi Silver ngày này, dù số DÒNG lỗi còn dưới ngưỡng. Xử lý như DQGateFailed."""


def control_total_breach(
    name: str, source: float, quarantined: float, max_fail_pct: float
) -> str | None:
    """Mô tả vi phạm nếu phần bị cách ly vượt ngưỡng, None nếu đạt. Nguồn tổng 0 -> đạt."""
    pct = quarantined / source * 100 if source else 0.0
    if pct <= max_fail_pct:
        return None
    return (
        f"{name}: tổng kiểm soát bị cách ly {quarantined:,.2f} / {source:,.2f} "
        f"= {pct:.2f}% > {max_fail_pct}%"
    )


class ReconciliationFailed(RuntimeError):
    """Số dòng không khớp: bronze != valid + quarantine + trùng / bản cũ đã bỏ. Lỗi logic, không
    phải lỗi dữ liệu nguồn: dừng và điều tra trước khi chạy lại."""


DQ_RESULTS_DDL = """CREATE TABLE IF NOT EXISTS {table} (
    run_id STRING, run_ts TIMESTAMP, table_name STRING, rule_name STRING, severity STRING,
    total_rows BIGINT, failed_rows BIGINT, fail_pct DOUBLE, status STRING) USING DELTA"""

# as_of_date: ghi đè đúng ngày bằng replaceWhere (1 commit / ngày) thay cho DELETE theo
# `_source_file LIKE ...` (quét cả bảng) + append cho từng bảng.
DQ_QUARANTINE_DDL = """CREATE TABLE IF NOT EXISTS {table} (
    run_id STRING, table_name STRING, failed_rules ARRAY<STRING>, record_json STRING,
    _source_file STRING, quarantined_at TIMESTAMP, as_of_date DATE) USING DELTA"""


def ensure_tables(spark: SparkSession, cfg: SilverConfig) -> None:
    ensure_ops_tables(spark, cfg.catalog)
    for schema in ("silver", "silver_stage"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(cfg.catalog, schema)}")
    spark.sql(DQ_RESULTS_DDL.format(table=cfg.t("ops", "dq_results")))
    quarantine = cfg.t("ops", "dq_quarantine")
    spark.sql(DQ_QUARANTINE_DDL.format(table=quarantine))
    if "as_of_date" not in spark.table(quarantine).columns:
        # bảng tạo trước khi có cột as_of_date: thêm cột, suy ngày từ thư mục file nguồn (1 lần)
        spark.sql(f"ALTER TABLE {quarantine} ADD COLUMNS (as_of_date DATE)")
        spark.sql(
            f"UPDATE {quarantine} SET as_of_date = to_date(regexp_extract("
            "_source_file, 'as_of_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1))"
        )


def bronze_dates(spark: SparkSession, cfg: SilverConfig) -> list[str]:
    """Các ngày dữ liệu đã có mặt trong Bronze, lấy từ MỌI bảng bắt buộc trong 1 Spark job.

    Chỉ đọc `loans` (cách cũ) thì một ngày mà nguồn gửi các bảng khác nhưng thiếu loans sẽ
    không vào kế hoạch: prod còn được `expected_until` che, còn dev / test (không có ngày dự
    kiến) bỏ qua ngày đó im lặng - đúng cái `pending_dates` sinh ra để tránh. Bảng Bronze chưa
    tồn tại (nguồn chưa gửi lần nào) được bỏ qua; `_as_of_date` NULL (file đặt sai thư mục)
    không phải một ngày dữ liệu.
    """
    names = [
        n
        for n in required_tables(ORDER)
        if spark.catalog.tableExists(cfg.t("bronze", TABLES[n].bronze))
    ]
    if not names:
        return []
    dates = union_all(
        spark.table(cfg.t("bronze", TABLES[n].bronze)).select("_as_of_date") for n in names
    ).distinct()
    return sorted({str(r[0]) for r in dates.collect() if r[0] is not None})


# ---------------------------------------------------------------- quy tắc (thuần Python)
def dependency_levels(order: list[str], tables: dict[str, SilverTable]) -> list[list[str]]:
    """Nhóm bảng theo tầng khoá ngoại: tầng 0 không có FK, bảng có FK tới bảng tầng k nằm ở
    tầng k+1, nên bảng tham chiếu luôn được kiểm tra trước bảng con. Giữ thứ tự `order`.

    Ví dụ: core_customers (không FK) -> tầng 0; core_accounts (FK customer_id) -> tầng 1;
    core_transactions (FK account_id) -> tầng 2. Kết quả [[core_customers, ...],
    [core_accounts, ...], [core_transactions, ...]].
    """
    # Bước 1: tầng của từng bảng, đi theo thứ tự `order` (bảng cha phải đứng trước)
    level: dict[str, int] = {}
    for name in order:
        fk = tables[name].fk  # (cột FK, bảng cha) hoặc None
        if not fk:
            level[name] = 0
            continue
        parent = fk[1]
        if parent not in level:
            raise ValueError(f"{name}: bảng tham chiếu {parent} phải đứng trước trong ORDER")
        level[name] = level[parent] + 1

    # Bước 2: gom bảng theo tầng, trong mỗi tầng giữ thứ tự `order`
    levels = []
    for k in range(max(level.values()) + 1):
        levels.append([name for name in order if level[name] == k])
    return levels


def reconciliation_ok(n_bronze: int, n_valid: int, n_quarantine: int, res: SilverResult) -> bool:
    """bronze = silver + quarantine + trùng hoàn toàn + dòng của file bị thay thế.

    Ví dụ bronze 1.000 = silver 980 + quarantine 12 + trùng 3 + file cũ 5 -> True.
    Lệch nghĩa là có dòng "biến mất" không rõ lý do -> dừng ngày.
    """
    return n_bronze == n_valid + n_quarantine + res.exact_dupes + res.superseded


# ---------------------------------------------------------------- 1) manifest
def bronze_for_day(spark: SparkSession, cfg: SilverConfig, day: str) -> dict[str, DataFrame]:
    """{bảng Silver: dòng Bronze của ngày `day`} cho mọi bảng trong ORDER (chưa đọc dữ liệu,
    chỉ là kế hoạch đọc)."""
    day_col = F.lit(day).cast("date")
    bronze = {}
    for name in ORDER:
        bronze_table = spark.table(cfg.t("bronze", TABLES[name].bronze))
        bronze[name] = bronze_table.filter(F.col("_as_of_date") == day_col)
    return bronze


def build_manifest(spark: SparkSession, bronze: dict[str, DataFrame], day: str) -> DataFrame:
    """Danh sách file nguồn của ngày, 1 dòng / bảng (ghi ops.file_manifest).

    Cột: as_of_date, table_name, required (bảng bắt buộc phải có file), status (theo data
    contract, xem manifest_status), file_count, rows, source_files, first_loaded_at (file đầu
    tiên nạp lúc nào), checked_at.
    Ví dụ accounts có 2 file (06:00 400 dòng, 09:00 410 dòng) -> file_count 2, rows 810,
    first_loaded_at 06:00.
    """
    rows = []
    for name, df in bronze.items():
        # 1 dòng / file: số dòng + thời điểm nạp sớm nhất. Vài file / bảng -> collect nhỏ
        per_file = df.groupBy("_source_file").agg(
            F.count("*").alias("n"), F.min("_load_ts").alias("ts")
        )
        stats = per_file.collect()

        files = sorted(r["_source_file"] for r in stats)
        n_rows = sum(r["n"] for r in stats)
        load_times = [r["ts"] for r in stats if r["ts"] is not None]
        first_loaded_at = min(load_times) if load_times else None

        rows.append(
            (
                day,
                name,
                name in required_tables(ORDER),
                manifest_status(name, files, ORDER),
                len(files),
                n_rows,
                files,
                first_loaded_at,
            )
        )
    manifest = spark.createDataFrame(
        rows,
        "as_of_date string, table_name string, required boolean, status string, "
        "file_count long, rows long, source_files array<string>, "
        "first_loaded_at timestamp",
    )
    manifest = manifest.withColumn("as_of_date", F.col("as_of_date").cast("date"))
    return manifest.withColumn("checked_at", F.current_timestamp())


def check_manifest(
    spark: SparkSession, cfg: SilverConfig, bronze: dict[str, DataFrame], day: str
) -> dict[str, int]:
    """Ghi ops.file_manifest; thiếu / chưa đủ file -> SourceFilesMissing. Trả về số dòng
    bronze của từng bảng, vd {"core_accounts": 810, "card_kpi_source": 0, ...}."""
    manifest = build_manifest(spark, bronze, day)
    overwrite_date(manifest, cfg.t("ops", "file_manifest"), "as_of_date", day)
    rows = manifest.collect()  # 1 dòng / bảng

    # 1. bảng bắt buộc không có dòng nào -> chờ file
    counts = {r.table_name: r.rows for r in rows}
    if missing := missing_tables(counts, ORDER):
        raise SourceFilesMissing(f"{day}: thiếu file nguồn {missing} (chờ file về)")

    # 2. bảng nhiều file / ngày (vd 9 file KPI thẻ) mới có một phần -> chờ đủ
    files = {r.table_name: r.source_files for r in rows}
    statuses = {r.table_name: r.status for r in rows}
    partial = {}
    for table in incomplete_tables(statuses):
        partial[table] = missing_file_groups(table, files[table])
    if partial:
        raise SourceFilesMissing(
            f"{day}: file nguồn chưa đủ theo data contract {partial} (chờ nguồn gửi đủ)"
        )
    return counts


# ---------------------------------------------------------------- 2) kiểm tra từng bảng
@dataclass(frozen=True)
class TableCheck:
    name: str
    n_bronze: int
    n_valid: int  # số dòng đã ghi vào silver_stage
    result: SilverResult
    summary: DataFrame  # kết quả từng rule DQ (DataFrame nhỏ, dữ liệu đã ở driver)


def _ref_keys(
    spark: SparkSession, cfg: SilverConfig, table: str, checked: dict[str, TableCheck]
) -> DataFrame:
    """Khóa tham chiếu cho FK = khóa đã có ở silver + khóa xuất hiện trong lô hôm nay.

    Ví dụ kiểm tra core_accounts: customer_id hợp lệ = KH đã có trong silver.core_customers
    + KH mới trong file core_customers hôm nay (kể cả dòng bị quarantine vì lỗi khác, xem
    SilverResult.known_keys).
    """
    key_col = TABLES[table].key[0]
    target = cfg.t("silver", table)

    keys = None
    if table in checked:  # bảng cha đã kiểm tra trong lần chạy này
        keys = checked[table].result.known_keys(key_col)
    if spark.catalog.tableExists(target):
        existing = spark.table(target).select(key_col)
        keys = existing if keys is None else keys.unionByName(existing)
    return keys.distinct()


def check_table(
    spark: SparkSession,
    cfg: SilverConfig,
    name: str,
    bronze: DataFrame,
    n_bronze: int,
    checked: dict[str, TableCheck],
) -> TableCheck:
    """Ép kiểu + DQ 1 bảng, ghi bản ứng viên vào silver_stage (đóng băng kết quả).

    Silver thật chưa bị đụng: chỉ ghi ở bước publish, sau khi gate của cả ngày qua.
    """
    spec = TABLES[name]
    # 1. khóa của bảng cha nếu bảng có FK
    ref = _ref_keys(spark, cfg, spec.fk[1], checked) if spec.fk else None
    # 2. toàn bộ logic Silver (transforms/silver.py: prepare_silver)
    res = prepare_silver(bronze, spec, ref, total=n_bronze)
    # 3. đếm vi phạm từng rule (trên bản trước DQ)
    summary = dq_summary(res.checked, spec.dq_rules, name)
    # 4. ghi bản valid vào silver_stage rồi đếm từ bảng đã ghi
    stage = cfg.t("silver_stage", name)
    overwrite(res.valid, stage)
    n_valid = spark.table(stage).count()
    return TableCheck(name, n_bronze, n_valid, res, summary)


def check_tables(
    spark: SparkSession,
    cfg: SilverConfig,
    bronze: dict[str, DataFrame],
    counts: dict[str, int],
    rec: StepRecorder,
    checked: dict[str, TableCheck],
) -> None:
    """Kiểm tra mọi bảng có dữ liệu trong ngày, theo tầng khoá ngoại. Kết quả điền vào
    `checked` (cả khi 1 bảng lỗi giữa chừng, các bảng đã xong vẫn có mặt)."""
    for level in dependency_levels(ORDER, TABLES):
        for name in level:
            if counts[name] == 0:
                log("table_not_sent", table=name, as_of_date=rec.as_of_date, run_id=rec.run_id)
                continue
            with rec.step(f"silver:{name}") as s:
                s.rows_in = counts[name]
                tc = check_table(spark, cfg, name, bronze[name], counts[name], checked)
                s.rows_out = tc.n_valid
            checked[name] = tc


# ---------------------------------------------------------------- 3) ghi kết quả DQ
def record_dq(
    spark: SparkSession, cfg: SilverConfig, day: str, run_id: str, checked: dict[str, TableCheck]
) -> dict[str, int]:
    """Ghi kết quả rule + bản ghi cách ly của cả ngày (thay bản của lần chạy trước cùng ngày).
    Trả về số dòng cách ly từng bảng, đếm từ bảng đã ghi, vd {"core_accounts": 12}."""
    if not checked:
        return {}
    tables = [checked[n] for n in ORDER if n in checked]

    # 1. kết quả rule: append (giữ lịch sử mọi lần chạy, phân biệt bằng run_id)
    summaries = union_all(tc.summary for tc in tables)
    dq_results = summaries.select(
        F.lit(run_id).alias("run_id"), F.current_timestamp().alias("run_ts"), "*"
    )
    dq_results.write.format("delta").mode("append").saveAsTable(cfg.t("ops", "dq_results"))

    # 2. bản ghi cách ly: thay cả ngày (chạy lại ngày -> không nhân đôi)
    quarantine = union_all(
        quarantine_records(tc.result.quarantine, tc.name, run_id) for tc in tables
    )
    quarantine = quarantine.withColumn("as_of_date", F.lit(day).cast("date"))
    target = cfg.t("ops", "dq_quarantine")
    overwrite_date(quarantine, target, "as_of_date", day)

    # 3. đếm từ bảng vừa ghi (của lần chạy này), bảng không có dòng cách ly -> 0
    this_run = spark.table(target).filter(
        (F.col("as_of_date") == F.lit(day).cast("date")) & (F.col("run_id") == run_id)
    )
    per_table = this_run.groupBy("table_name").agg(F.count("*").alias("n")).collect()
    n_quarantine = {r.table_name: r.n for r in per_table}
    return {tc.name: n_quarantine.get(tc.name, 0) for tc in tables}


# ---------------------------------------------------------------- 4) gate
def check_control_total(
    cfg: SilverConfig, day: str, run_id: str, name: str, res: SilverResult
) -> None:
    """Bảng có `control_total` (dư nợ vay): log phần tiền bị cách ly, dừng nếu vượt ngưỡng."""
    expr = TABLES[name].control_total
    if not expr:
        return
    source, quarantined = res.control_totals(expr)
    if quarantined:
        log(
            "control_total_quarantined",
            table=name,
            as_of_date=day,
            run_id=run_id,
            source=source,
            quarantined=quarantined,
        )
    breach = control_total_breach(name, source, quarantined, cfg.max_fail_pct)
    if breach:
        raise ControlTotalFailed(f"DQ gate: {breach} (run_id={run_id}, xem ops.dq_quarantine)")


def gate(
    cfg: SilverConfig,
    day: str,
    run_id: str,
    checked: dict[str, TableCheck],
    n_quarantine: dict[str, int],
) -> list[tuple]:
    """Ngưỡng DQ từng rule, tổng kiểm soát rồi đối soát số dòng, theo thứ tự ORDER (lỗi đầu
    tiên dừng ngày).
    Trả về báo cáo (bảng, bronze, silver, quarantine, trùng, khớp)."""
    report = []
    for name in (n for n in ORDER if n in checked):
        tc = checked[name]
        res = tc.result
        breached = breached_rules(tc.summary, TABLES[name].dq_rules, cfg.max_fail_pct)
        if breached:
            raise DQGateFailed(
                f"DQ gate: {name} vượt ngưỡng: {'; '.join(breached)} "
                f"(run_id={run_id}, xem ops.dq_results)"
            )
        check_control_total(cfg, day, run_id, name, res)
        n_quar = n_quarantine[name]
        ok = reconciliation_ok(tc.n_bronze, tc.n_valid, n_quar, res)
        report.append((name, tc.n_bronze, tc.n_valid, n_quar, res.exact_dupes, ok))
        if res.superseded:
            log("file_superseded", table=name, as_of_date=day, run_id=run_id, rows=res.superseded)
        if not ok:
            raise ReconciliationFailed(
                f"Đối soát lệch {name}: bronze={tc.n_bronze} silver={tc.n_valid} "
                f"quarantine={n_quar} dupes={res.exact_dupes} superseded={res.superseded}"
            )
    return report


# ---------------------------------------------------------------- 5) publish
def write_silver(valid: DataFrame, spec: SilverTable, target: str, day: str) -> None:
    """Ghi 1 bảng Silver theo `write_mode` của bảng (xem transforms/silver_tables.py)."""
    if spec.write_mode == "scd2":
        scd2_upsert(valid, target, spec.key[0], CUSTOMER_TRACKED, day)
    elif spec.write_mode == "replace_day":
        overwrite_date(valid, target, spec.key[0], day)
    elif spec.write_mode in ("merge", "append"):
        merge_upsert(valid, target, spec.key, insert_only=spec.write_mode == "append")
    else:  # SilverTable đã kiểm tra write_mode; nhánh này chặn code thêm mode mà quên ở đây
        raise ValueError(f"{spec.name}: write_mode {spec.write_mode!r} chưa được hỗ trợ")


def publish(
    spark: SparkSession, cfg: SilverConfig, day: str, run_id: str, tables: list[str]
) -> None:
    """silver_stage -> silver. Lưu version Delta trước khi ghi để RESTORE được nếu lỗi hạ tầng
    giữa chừng (ops.publish_versions, incident runbook)."""
    ensure_held(spark, cfg.catalog)  # mất khoá ghi -> dừng trước khi ghi Silver
    record_versions(spark, cfg.catalog, run_id, day, "silver", [cfg.t("silver", n) for n in tables])
    for name in tables:
        write_silver(
            spark.table(cfg.t("silver_stage", name)), TABLES[name], cfg.t("silver", name), day
        )


# ---------------------------------------------------------------- 1 ngày
def process_day(spark: SparkSession, cfg: SilverConfig, day: str, rec: StepRecorder) -> list:
    bronze = bronze_for_day(spark, cfg, day)
    with rec.step("file_manifest") as s:
        counts = check_manifest(spark, cfg, bronze, day)
        s.rows_in = sum(counts.values())

    checked: dict[str, TableCheck] = {}
    try:
        check_tables(spark, cfg, bronze, counts, rec, checked)
    finally:
        # ghi kết quả DQ kể cả khi 1 bảng lỗi giữa chừng: để điều tra (ops.dq_results)
        with rec.step("silver:record_dq") as s:
            n_quarantine = record_dq(spark, cfg, day, rec.run_id, checked)
            s.rows_out = sum(n_quarantine.values())

    with rec.step("silver:gate"):
        report = gate(cfg, day, rec.run_id, checked, n_quarantine)

    with rec.step("silver:publish") as s:
        staged = [n for n in ORDER if n in checked]
        publish(spark, cfg, day, rec.run_id, staged)
        s.rows_out = len(staged)
    return report


def _record_end(
    spark: SparkSession,
    cfg: SilverConfig,
    day: str,
    rec: StepRecorder,
    status: str,
    message: str = "",
) -> None:
    rec.flush(spark, cfg.t("ops", "task_runs"))
    record_run(spark, cfg.catalog, day, "silver", rec.run_id, status, message)


def run_day(spark: SparkSession, cfg: SilverConfig, day: str) -> bool:
    """1 ngày Silver. True = SUCCESS; False = WAITING (file chưa về, chưa tới hạn SLA).
    Lỗi khác -> FAILED (rollback phần đã publish) và raise."""
    rec = StepRecorder(str(uuid.uuid4()), day, "silver")
    record_run(spark, cfg.catalog, day, "silver", rec.run_id, "RUNNING")
    try:
        process_day(spark, cfg, day, rec)
    except SourceFilesMissing as e:
        if (
            cfg.expected_lag_days is not None
            and missing_status(day, cfg.now_local(), cfg.expected_lag_days, cfg.sla_hour)
            == "WAITING"
        ):
            # chưa tới hạn SLA: chờ file về, không báo lỗi; lần chạy sau xử lý tiếp
            _record_end(spark, cfg, day, rec, "WAITING", str(e))
            log("silver_waiting", as_of_date=day, run_id=rec.run_id, error=str(e))
            return False
        _record_end(spark, cfg, day, rec, "FAILED", f"{type(e).__name__}: {e}")
        log("silver_failed", as_of_date=day, run_id=rec.run_id, error=str(e))
        raise
    except Exception as e:
        # lỗi giữa bước publish (bảng thứ N MERGE xong, bảng N+1 lỗi): đưa mọi bảng đã ghi về
        # version trước publish -> Silver không trộn ngày mới / cũ giữa các bảng.
        # Chỉ RESTORE khi còn giữ khoá ghi (safe_rollback).
        msg = f"{type(e).__name__}: {e}" + rollback_after_failure(
            spark, cfg.catalog, "silver", day, rec.run_id
        )
        _record_end(spark, cfg, day, rec, "FAILED", msg)
        log("silver_failed", as_of_date=day, run_id=rec.run_id, error=str(e))
        raise
    _record_end(spark, cfg, day, rec, "SUCCESS")
    log("silver_success", as_of_date=day, run_id=rec.run_id)
    return True


# ---------------------------------------------------------------- điểm vào
def run(spark: SparkSession, cfg: SilverConfig) -> list[str]:
    """Xử lý các ngày chờ, tăng dần. Trả về danh sách ngày đã SUCCESS. Lỗi -> raise."""
    with writer_lock(spark, cfg.catalog, "silver"):
        return _run(spark, cfg)


def _run(spark: SparkSession, cfg: SilverConfig) -> list[str]:
    ensure_tables(spark, cfg)
    dates = bronze_dates(spark, cfg)
    wm = watermark(spark, cfg.catalog, "silver")
    if cfg.as_of_date and wm and cfg.as_of_date < wm:
        raise OutOfOrder(
            f"Silver đã ở {wm}: không chạy lại {cfg.as_of_date} (sẽ ghi đè snapshot "
            "mới bằng snapshot cũ). Dựng lại = replay từ ngày đó, xem runbook"
        )
    days = pending_dates(
        dates,
        wm,
        cfg.as_of_date or None,
        daily_from=cfg.daily_from or None,
        expected_until=cfg.expected_until(),
    )
    log("silver_pending", catalog=cfg.catalog, days=days)
    done = []
    for day in days:
        if not run_day(spark, cfg, day):
            break  # WAITING: dừng ở ngày thiếu file, không nhảy qua
        done.append(day)  # ngày sau chỉ chạy khi ngày trước SUCCESS (SCD2 cần đúng thứ tự)
    return done
