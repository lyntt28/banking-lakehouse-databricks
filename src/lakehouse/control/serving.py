"""Publish Gold nguyên tử theo batch: dữ liệu ghi THÊM kèm `batch_id`, người đọc chỉ thấy batch
đã được kích hoạt trong con trỏ `ops.published_batches`.

Vấn đề cũ: publish ghi đè lần lượt từng bảng Gold (danh mục ở control/gold_tables.py) -> trong
lúc ghi, dashboard có thể thấy bảng mới / bảng cũ lẫn lộn; khi nguồn gửi file sửa cho ngày ĐÃ
publish, lọc theo as_of_date không phân biệt được bản cũ / bản mới.

Cách làm:
    1. Mỗi lần publish có batch_id (= run_id Gold). Mọi bảng Gold ghi THÊM dòng của batch đó
       (append / MERGE insert-only) -> không đụng tới dòng đang được đọc.
    2. Kích hoạt = 1 dòng append vào `ops.published_batches` (1 commit Delta = nguyên tử).
       Batch đang dùng của ngày D = dòng `published_at` mới nhất của D.
    3. Người đọc (dashboard, view, ML) đọc schema `gold_serving`: view lọc đúng batch đang dùng.
    4. Sau khi kích hoạt mới dọn: xoá batch lỗi + batch cũ hơn batch đang dùng ngay trước. Giữ
       batch ngay trước để truy vấn đang chạy với con trỏ cũ vẫn đọc đủ (Delta không chụp
       snapshot nhiều bảng cùng lúc, xem serving_view_body).

Batch lỗi giữa chừng: chưa kích hoạt -> vô hình với người đọc; rollback (RESTORE) vẫn dọn nó.

Giới hạn: Delta nguyên tử theo TỪNG bảng. 1 truy vấn join nhiều view gold_serving đúng lúc kích
hoạt có thể lấy batch mới của bảng này + batch trước của bảng kia (cùng ngày). Xem ADR-012.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.common.dates import check_date
from lakehouse.common.delta_io import list_tables, merge_upsert
from lakehouse.common.names import fq
from lakehouse.control.gold_tables import TABLE_KIND

BATCH_COL = "batch_id"
# Dòng đánh dấu "batch này đã ghi vào bảng" (bảng daily / snapshot), ghi CÙNG commit với dữ liệu.
# Batch hợp lệ nhưng 0 dòng (vd: ngày không có thẻ quá hạn) vẫn có mặt trong snapshot bảng ->
# view không lùi về batch cũ. View / candidate luôn loại dòng này ra.
MARKER_COL = "_batch_marker"
HIDDEN_COLS = {BATCH_COL, MARKER_COL}
LEGACY_BATCH = "legacy"

# Loại batch của từng bảng: control/gold_tables.py (snapshot | daily | append).


def _pointer(catalog: str) -> str:
    return fq(catalog, "ops", "published_batches")


def active_by_date_sql(catalog: str) -> str:
    """(as_of_date, batch_id) đang dùng: dòng kích hoạt mới nhất của mỗi ngày."""
    return (
        f"SELECT as_of_date, max_by(run_id, published_at) AS batch_id "
        f"FROM {_pointer(catalog)} GROUP BY as_of_date"
    )


# Batch "mới nhất" của bảng snapshot = batch của NGÀY DỮ LIỆU lớn nhất, rồi mới đến lần publish
# mới nhất của ngày đó. KHÔNG phải `published_at` lớn nhất: từ ADR-026 Gold dựng lại được một ngày
# CŨ, nên lần publish mới nhất không còn chắc là ngày dữ liệu mới nhất - sắp theo published_at sẽ
# làm dashboard lùi về trạng thái ngày cũ (dim_card, dim_customer, cust_mart_360, ...).
_SNAPSHOT_ORDER = "struct(as_of_date, published_at)"


def latest_batch_sql(catalog: str) -> str:
    return f"(SELECT max_by(run_id, {_SNAPSHOT_ORDER}) FROM {_pointer(catalog)})"


def serving_view_body(catalog: str, table: str, columns: list[str]) -> str:
    """SELECT của view đọc batch đang dùng của bảng Gold (bỏ cột batch_id).

    Đọc đồng thời: 1 truy vấn đọc 2 bảng Delta (bảng Gold + con trỏ) nhưng Delta KHÔNG chụp 2
    bảng cùng thời điểm. Nếu chỉ join "batch mới nhất trong con trỏ" thì có thể ra RỖNG:
    con trỏ đã trỏ batch mới mà snapshot bảng Gold chưa có nó (hoặc ngược lại batch cũ vừa bị
    dọn). Vì vậy view chọn batch kích hoạt mới nhất CÓ MẶT trong chính snapshot bảng Gold đang
    đọc, và `cleanup_superseded` giữ lại batch đang dùng ngay trước -> luôn thấy trọn 1 batch."""
    src = fq(catalog, "gold", table)
    ptr = _pointer(catalog)
    cols = ", ".join(f"s.`{c}`" for c in columns if c not in HIDDEN_COLS)
    data_only = f" AND NOT coalesce(s.{MARKER_COL}, false)" if MARKER_COL in columns else ""
    kind = TABLE_KIND[table]
    if kind == "daily":
        active = (
            f"SELECT p.as_of_date, max_by(p.run_id, p.published_at) AS batch_id "
            f"FROM {ptr} p JOIN (SELECT DISTINCT as_of_date, {BATCH_COL} FROM {src}) b "
            f"ON p.as_of_date = b.as_of_date AND p.run_id = b.{BATCH_COL} "
            "GROUP BY p.as_of_date"
        )
        body = (
            f"SELECT {cols} FROM {src} s JOIN ({active}) a "
            f"ON s.as_of_date = a.as_of_date AND s.{BATCH_COL} = a.batch_id{data_only}"
        )
    elif kind == "snapshot":
        latest = (
            f"(SELECT max_by(run_id, {_SNAPSHOT_ORDER}) FROM {ptr} WHERE run_id IN "
            f"(SELECT DISTINCT {BATCH_COL} FROM {src}))"
        )
        body = f"SELECT {cols} FROM {src} s WHERE s.{BATCH_COL} = {latest}{data_only}"
    else:
        body = (
            f"SELECT {cols} FROM {src} s WHERE s.{BATCH_COL} IN "
            f"(SELECT run_id FROM {_pointer(catalog)})"
        )
    return body


# Chỉ CREATE lại view khi định nghĩa đổi (cột mới, code đổi) hoặc view bị thiếu. Hash định nghĩa
# của mọi view lưu ở ops.serving_views -> mỗi ngày chỉ 1 truy vấn đọc hash + 2 lệnh SHOW TABLES,
# không hỏi metastore từng view (trên serverless mỗi lần hỏi ~1 giây, x ~26 view).
VIEW_HASH_PROP = "lakehouse.sql_hash"  # vẫn ghi vào view để tra cứu bằng SHOW TBLPROPERTIES
VIEW_STATE_TABLE = "serving_views"
VIEW_STATE_DDL = """CREATE TABLE IF NOT EXISTS {table} (
    view_name STRING, sql_hash STRING, updated_at TIMESTAMP) USING DELTA"""


def _sql_hash(sql: str) -> str:
    return hashlib.sha256(sql.encode()).hexdigest()[:16]


def views_to_refresh(
    wanted: dict[str, str], existing: set[str], known_hashes: dict[str, str]
) -> list[str]:
    """View cần tạo lại: chưa có, hoặc hash định nghĩa khác lần tạo trước (thuần Python)."""
    return [
        name
        for name, body in wanted.items()
        if name not in existing or known_hashes.get(name) != _sql_hash(body)
    ]


@dataclass(frozen=True)
class ViewRefresh:
    present: list[str]  # bảng Gold đã có view gold_serving
    changed: list[str]  # view vừa được tạo / thay (cần kiểm tra lại)


def create_serving_views(spark, catalog: str) -> ViewRefresh:
    """Tạo / cập nhật view gold_serving.* có định nghĩa đổi (chạy sau publish: bảng mới có thể
    thêm cột) + view lịch báo cáo của từng dashboard."""
    serving = fq(catalog, "gold_serving")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {serving}")
    state = fq(catalog, "ops", VIEW_STATE_TABLE)
    spark.sql(VIEW_STATE_DDL.format(table=state))
    known = {r.view_name: r.sql_hash for r in spark.table(state).collect()}

    gold_tables = set(list_tables(spark, fq(catalog, "gold")))
    wanted: dict[str, str] = {}
    for t in TABLE_KIND:
        if t in gold_tables:
            wanted[t] = serving_view_body(catalog, t, spark.table(fq(catalog, "gold", t)).columns)
    for name, table in CALENDARS.items():
        if table in wanted:
            wanted[name] = calendar_view_body(catalog, name)

    changed = views_to_refresh(wanted, set(list_tables(spark, serving)), known)
    for name in changed:
        spark.sql(
            f"CREATE OR REPLACE VIEW {fq(catalog, 'gold_serving', name)} "
            f"TBLPROPERTIES ('{VIEW_HASH_PROP}' = '{_sql_hash(wanted[name])}') "
            f"AS {wanted[name]}"
        )
    if changed:  # 1 commit cho mọi view vừa tạo lại
        rows = [(n, _sql_hash(wanted[n])) for n in changed]
        merge_upsert(
            spark.createDataFrame(rows, "view_name string, sql_hash string").withColumn(
                "updated_at", F.current_timestamp()
            ),
            state,
            ["view_name"],
        )
    return ViewRefresh([t for t in TABLE_KIND if t in wanted], changed)


def ensure_batch_column(spark, catalog: str, table: str) -> None:
    """Bảng cũ (trước nâng cấp) chưa có batch_id: thêm cột và gán batch đang dùng hiện tại
    (theo ngày với bảng daily, batch mới nhất với bảng còn lại) để view không mất dữ liệu."""
    target = fq(catalog, "gold", table)
    if not spark.catalog.tableExists(target) or BATCH_COL in spark.table(target).columns:
        return
    spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({BATCH_COL} STRING)")
    ptr = _pointer(catalog)
    has_ptr = spark.catalog.tableExists(ptr) and spark.table(ptr).limit(1).count() > 0
    if not has_ptr:  # chưa từng publish: tạo dòng kích hoạt 'legacy' cho dữ liệu sẵn có
        spark.sql(f"UPDATE {target} SET {BATCH_COL} = '{LEGACY_BATCH}'")
        return
    if TABLE_KIND[table] == "daily":
        spark.sql(
            f"MERGE INTO {target} t USING ({active_by_date_sql(catalog)}) a "
            f"ON t.as_of_date = a.as_of_date WHEN MATCHED THEN UPDATE SET "
            f"t.{BATCH_COL} = a.batch_id"
        )
    else:
        latest = spark.sql(latest_batch_sql(catalog)[1:-1]).first()[0]
        spark.sql(f"UPDATE {target} SET {BATCH_COL} = '{latest}'")


def with_marker(df: DataFrame, kind: str, day_s: str | None) -> DataFrame:
    """Dữ liệu của batch + 1 dòng đánh dấu (mọi cột NULL trừ as_of_date / marker)."""
    spark = df.sparkSession
    if kind == "daily" and not day_s:
        raise ValueError("Bảng daily cần ngày của batch để ghi dòng đánh dấu")
    marker = spark.range(1).select(
        *[
            (
                F.lit(day_s).cast(f.dataType)
                if kind == "daily" and f.name == "as_of_date"
                else F.lit(None).cast(f.dataType)
            ).alias(f.name)
            for f in df.schema
        ]
    )
    return df.withColumn(MARKER_COL, F.lit(False)).unionByName(
        marker.withColumn(MARKER_COL, F.lit(True))
    )


def write_batch(
    df: DataFrame,
    catalog: str,
    table: str,
    batch_id: str,
    key: list[str] | None = None,
    day_s: str | None = None,
) -> None:
    """Ghi THÊM dòng của batch (không xoá / ghi đè dòng đang được đọc). Bảng daily / snapshot
    ghi kèm dòng đánh dấu trong cùng commit (xem MARKER_COL)."""
    spark = df.sparkSession
    target = fq(catalog, "gold", table)
    ensure_batch_column(spark, catalog, table)
    if TABLE_KIND[table] != "append":
        df = with_marker(df, TABLE_KIND[table], day_s)
    df = df.withColumn(BATCH_COL, F.lit(batch_id))
    if not spark.catalog.tableExists(target):
        df.write.format("delta").saveAsTable(target)
    elif TABLE_KIND[table] == "append":
        merge_upsert(df, target, key or [], insert_only=True)
    else:
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)


def candidate(spark, catalog: str, table: str, day_s: str, batch_id: str) -> DataFrame:
    """Bảng như SAU khi batch này được kích hoạt (dùng để dựng mart luỹ kế trước khi kích hoạt):
    dòng của batch này cho ngày `day_s` + dòng đang dùng của các ngày khác."""
    target = fq(catalog, "gold", table)
    t = spark.table(target)
    if MARKER_COL in t.columns:
        t = t.filter(~F.coalesce(F.col(MARKER_COL), F.lit(False))).drop(MARKER_COL)
    kind = TABLE_KIND[table]
    if kind == "snapshot":
        return t.filter(F.col(BATCH_COL) == batch_id).drop(BATCH_COL)
    if kind == "append":
        active = spark.sql(f"SELECT run_id FROM {_pointer(catalog)}")
        return (
            t.join(active, t[BATCH_COL] == active.run_id, "left")
            .filter((F.col(BATCH_COL) == batch_id) | F.col("run_id").isNotNull())
            .drop("run_id", BATCH_COL)
        )
    day = F.lit(day_s).cast("date")
    active = (
        spark.sql(active_by_date_sql(catalog))
        .withColumnRenamed("as_of_date", "_d")
        .withColumnRenamed("batch_id", "_b")
    )
    j = t.join(active, (t.as_of_date == active._d) & (t[BATCH_COL] == active._b), "left")
    keep = ((F.col("as_of_date") == day) & (F.col(BATCH_COL) == batch_id)) | (
        (F.col("as_of_date") != day) & F.col("_b").isNotNull()
    )
    return j.filter(keep).drop("_d", "_b", BATCH_COL)


def is_activated(spark, catalog: str, batch_id: str) -> bool:
    """Batch đã có trong con trỏ chưa (đọc lại sau lỗi: commit có thể đã thành công)."""
    ptr = _pointer(catalog)
    if not spark.catalog.tableExists(ptr):
        return False
    return spark.sql(f"SELECT 1 FROM {ptr} WHERE run_id = '{batch_id}' LIMIT 1").first() is not None


KEEP_BATCHES = 2  # batch đang dùng + batch đang dùng ngay trước (cho truy vấn đang chạy)


def kept_batches(spark, catalog: str, batch_id: str, day_s: str | None = None) -> set[str]:
    """Batch được giữ: KEEP_BATCHES batch kích hoạt mới nhất (của ngày `day_s`, hoặc toàn bảng
    nếu None) + batch vừa kích hoạt.

    Thứ tự phải GIỐNG `serving_view_body`, nếu không `cleanup_superseded` sẽ xoá đúng batch mà
    view đang đọc: trong 1 ngày (bảng daily) là `published_at`; toàn bảng (bảng snapshot) là
    ngày dữ liệu trước, rồi `published_at` (xem `_SNAPSHOT_ORDER`)."""
    where = f"WHERE as_of_date = DATE'{check_date(day_s)}' " if day_s else ""
    order = "published_at DESC" if day_s else "as_of_date DESC, published_at DESC"
    rows = spark.sql(
        f"SELECT run_id FROM {_pointer(catalog)} {where}ORDER BY {order} LIMIT {KEEP_BATCHES}"
    ).collect()
    return {r.run_id for r in rows} | {batch_id}


def stale_batches_of_day(spark, catalog: str, day_s: str, keep: set[str]) -> set[str]:
    """Batch của ngày `day_s` có thể còn dòng trong bảng daily mà không được giữ: mọi lần chạy
    Gold của ngày đó (kể cả lỗi) + batch từng kích hoạt (kể cả 'legacy'), trừ `keep`.
    Rỗng (ngày publish lần đầu, không lỗi) -> bảng daily không có gì để dọn."""
    day = check_date(day_s)
    runs = fq(catalog, "ops", "pipeline_runs")
    sql = f"SELECT run_id FROM {_pointer(catalog)} WHERE as_of_date = DATE'{day}'"
    if spark.catalog.tableExists(runs):
        sql += f" UNION SELECT run_id FROM {runs} WHERE layer = 'gold' AND as_of_date = DATE'{day}'"
    return {r.run_id for r in spark.sql(sql).collect()} - keep


def cleanup_superseded(
    spark, catalog: str, table: str, day_s: str, batch_id: str, keep: set[str] | None = None
) -> None:
    """Sau khi kích hoạt: xoá batch lỗi (chưa từng kích hoạt) và batch cũ hơn batch đang dùng
    ngay trước. Giữ batch ngay trước: truy vấn đang chạy có thể vẫn đọc con trỏ cũ (xem
    serving_view_body); lần publish sau sẽ dọn nó. `batch_id` (batch vừa kích hoạt) luôn được
    giữ. `keep` tính sẵn (cleanup_after_activation) để không truy vấn con trỏ cho từng bảng."""
    target = fq(catalog, "gold", table)
    kind = TABLE_KIND[table]
    if kind == "append" or not spark.catalog.tableExists(target):
        return  # append: fact bất biến, dòng của batch cũ vẫn là dữ liệu đúng -> giữ
    if keep is None:
        keep = kept_batches(spark, catalog, batch_id, day_s if kind == "daily" else None)
    keep_sql = ", ".join(f"'{b}'" for b in sorted(keep))
    scope = f"as_of_date = DATE'{check_date(day_s)}' AND " if kind == "daily" else ""
    spark.sql(f"DELETE FROM {target} WHERE {scope}{BATCH_COL} NOT IN ({keep_sql})")


def cleanup_after_activation(spark, catalog: str, day_s: str, batch_id: str) -> list[str]:
    """Dọn batch cũ của mọi bảng Gold sau khi kích hoạt. Trả về các bảng đã chạy DELETE.

    - snapshot: batch mới thay cả bảng -> luôn dọn batch cũ.
    - daily: chỉ dọn khi ngày đó có batch cũ / batch lỗi (`stale_batches_of_day`); ngày publish
      lần đầu (trường hợp hằng ngày) không phải chạy DELETE nào.
    - append: không dọn."""
    keep_all = kept_batches(spark, catalog, batch_id)
    keep_day = kept_batches(spark, catalog, batch_id, day_s)
    daily_stale = bool(stale_batches_of_day(spark, catalog, day_s, keep_day))
    cleaned = []
    for t, kind in TABLE_KIND.items():
        if kind == "snapshot" or (kind == "daily" and daily_stale):
            cleanup_superseded(
                spark, catalog, t, day_s, batch_id, keep_all if kind == "snapshot" else keep_day
            )
            cleaned.append(t)
    return cleaned


# ---------------------------------------------------------------- reporting calendar (Overdue)
OVERDUE_CALENDAR = "overdue_report_calendar"
DEPOSIT_CALENDAR = "deposit_report_calendar"
CARD_CALENDAR = "card_report_calendar"
# view lịch báo cáo -> bảng Gold quyết định "ngày đã publish" của dashboard đó
CALENDARS = {
    OVERDUE_CALENDAR: "card_mart_overdue_daily",
    DEPOSIT_CALENDAR: "dep_mart_trend",
    CARD_CALENDAR: "card_mart_kpi_daily",
}


def published_dates_sql(catalog: str, table: str) -> str:
    """Ngày có batch ĐÃ KÍCH HOẠT và có mặt trong snapshot bảng Gold (cùng điều kiện với
    `serving_view_body` daily) -> chỉ ngày publish thành công, không phải mọi ngày ở landing /
    Bronze. Chỉ đọc 2 cột (as_of_date, batch_id) của bảng Gold + con trỏ (nhỏ)."""
    src = fq(catalog, "gold", table)
    return (
        f"SELECT DISTINCT p.as_of_date FROM {_pointer(catalog)} p "
        f"JOIN (SELECT DISTINCT as_of_date, {BATCH_COL} FROM {src}) b "
        f"ON p.as_of_date = b.as_of_date AND p.run_id = b.{BATCH_COL}"
    )


def report_calendar_body(dates_sql: str) -> str:
    """Lịch báo cáo từ danh sách ngày có dữ liệu (`dates_sql` trả cột as_of_date).

    Mỗi report_date (ngày đã publish) kèm ngày so sánh THỰC TẾ (NULL = không có dữ liệu kỳ đó,
    không giả định bằng 0):
      previous_date       : ngày có dữ liệu liền trước (D-1; trên lịch sử chỉ có cuối tháng thì
                            đây là snapshot trước đó, dashboard hiển thị ngày thật)
      previous_month_date : ngày cuối có dữ liệu TRONG tháng trước (M-1)
      previous_year_date  : ngày cuối có dữ liệu TRONG năm trước (Y-1)
      is_month_last       : report_date là ngày cuối có dữ liệu của tháng đó
    Không bao giờ chọn ngày > report_date. Lịch nhỏ (vài trăm dòng) -> self join rẻ."""
    return f"""
WITH d AS ({dates_sql})
SELECT c.as_of_date AS report_date,
       date_trunc('MONTH', c.as_of_date) AS month_start,
       max(CASE WHEN p.as_of_date < c.as_of_date THEN p.as_of_date END) AS previous_date,
       max(CASE WHEN p.as_of_date <= last_day(add_months(c.as_of_date, -1))
                 AND p.as_of_date > last_day(add_months(c.as_of_date, -2))
                THEN p.as_of_date END) AS previous_month_date,
       max(CASE WHEN year(p.as_of_date) = year(c.as_of_date) - 1
                THEN p.as_of_date END) AS previous_year_date,
       c.as_of_date = max(c.as_of_date) OVER (PARTITION BY date_trunc('MONTH', c.as_of_date))
           AS is_month_last
FROM d c JOIN d p ON p.as_of_date <= c.as_of_date
GROUP BY c.as_of_date""".strip()


def calendar_view_body(catalog: str, name: str) -> str:
    return report_calendar_body(published_dates_sql(catalog, CALENDARS[name]))
