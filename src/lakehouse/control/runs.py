"""Bảng vận hành `ops.*` và trạng thái chạy của từng ngày dữ liệu.

`ops.pipeline_runs` (1 dòng / ngày dữ liệu / layer / lần chạy, append-only để audit):
    as_of_date, layer (silver|gold), run_id, status (RUNNING|SUCCESS|FAILED|WAITING),
    started_at, finished_at, message
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import functions as F

from lakehouse.common.dates import check_date
from lakehouse.common.names import fq

PIPELINE_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  as_of_date DATE,
  layer STRING,
  run_id STRING,
  status STRING,
  started_at TIMESTAMP,
  finished_at TIMESTAMP,
  message STRING
) USING DELTA
"""

PUBLISHED_BATCHES_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  as_of_date DATE,
  run_id STRING,
  published_at TIMESTAMP,
  checks STRING
) USING DELTA
"""

# Mỗi lần chạy 1 bước (task) của 1 ngày: thời gian, số dòng vào/ra, lỗi -> dashboard vận hành
TASK_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  run_id STRING,
  as_of_date DATE,
  layer STRING,
  step STRING,
  status STRING,
  rows_in BIGINT,
  rows_out BIGINT,
  duration_s DOUBLE,
  error STRING,
  logged_at TIMESTAMP
) USING DELTA
"""

# File nguồn theo ngày: có về chưa, mấy file, bao nhiêu dòng, nạp lúc nào
FILE_MANIFEST_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  as_of_date DATE,
  table_name STRING,
  required BOOLEAN,
  status STRING,
  file_count BIGINT,
  rows BIGINT,
  source_files ARRAY<STRING>,
  first_loaded_at TIMESTAMP,
  checked_at TIMESTAMP
) USING DELTA
"""

# Version Delta của từng bảng NGAY TRƯỚC khi publish -> RESTORE TABLE ... TO VERSION AS OF
PUBLISH_VERSIONS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  run_id STRING,
  as_of_date DATE,
  layer STRING,
  table_name STRING,
  version_before BIGINT,
  captured_at TIMESTAMP
) USING DELTA
"""

OPS_DDL = {
    "publish_versions": PUBLISH_VERSIONS_DDL,
    "pipeline_runs": PIPELINE_RUNS_DDL,
    "published_batches": PUBLISHED_BATCHES_DDL,
    "task_runs": TASK_RUNS_DDL,
    "file_manifest": FILE_MANIFEST_DDL,
}


def ensure_ops_tables(spark, catalog: str) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, 'ops')}")
    for name, ddl in OPS_DDL.items():
        spark.sql(ddl.format(table=fq(catalog, "ops", name)))


def run_row(as_of_date: str, layer: str, run_id: str, status: str, message: str = "") -> tuple:
    return (check_date(as_of_date), layer, run_id, status, message)


def record_run(
    spark, catalog: str, as_of_date: str, layer: str, run_id: str, status: str, message: str = ""
) -> None:
    """Ghi 1 dòng trạng thái (append-only, giữ lịch sử mọi lần chạy để audit)."""
    df = spark.createDataFrame(
        [run_row(as_of_date, layer, run_id, status, message[:2000])],
        "as_of_date string, layer string, run_id string, status string, message string",
    )
    (
        df.select(
            F.col("as_of_date").cast("date"),
            "layer",
            "run_id",
            "status",
            F.current_timestamp().alias("started_at"),
            F.when(F.col("status") != "RUNNING", F.current_timestamp())
            .cast("timestamp")
            .alias("finished_at"),
            "message",
        )
        .write.format("delta")
        .mode("append")
        .saveAsTable(fq(catalog, "ops", "pipeline_runs"))
    )


# Bảng dùng để suy ra watermark lần đầu nâng cấp (đã có dữ liệu nhưng chưa có pipeline_runs)
BOOTSTRAP = {
    "silver": ("silver.loan_snapshots", "as_of_date"),
    "gold": ("gold.loan_mart_overdue_daily", "as_of_date"),
}


def gold_missing_days(spark, catalog: str) -> list[str]:
    """Ngày Silver SUCCESS mà Gold CHƯA từng SUCCESS (anti-join trên ops.pipeline_runs).

    So từng ngày chứ không so watermark: watermark Gold lớn nhất không thấy được ngày thiếu nằm
    GIỮA các ngày đã publish (vd chạy tay notebook Gold cho ngày sau khi ngày trước lỗi)."""
    t = fq(catalog, "ops", "pipeline_runs")
    if not spark.catalog.tableExists(t):
        return []
    return [
        str(r[0])
        for r in spark.sql(
            f"SELECT DISTINCT s.as_of_date FROM {t} s LEFT ANTI JOIN "
            f"(SELECT as_of_date FROM {t} WHERE layer = 'gold' AND status = 'SUCCESS') g "
            "ON s.as_of_date = g.as_of_date "
            "WHERE s.layer = 'silver' AND s.status = 'SUCCESS' ORDER BY s.as_of_date"
        ).collect()
    ]


def watermark(spark, catalog: str, layer: str) -> str | None:
    if layer not in BOOTSTRAP:
        raise ValueError(f"layer không hợp lệ: {layer}")
    t = fq(catalog, "ops", "pipeline_runs")
    if spark.catalog.tableExists(t):
        v = spark.sql(
            f"SELECT max(as_of_date) FROM {t} WHERE layer = '{layer}' AND status = 'SUCCESS'"
        ).first()[0]
        if v:
            return str(v)
    table, col = BOOTSTRAP[layer]
    full = fq(catalog, *table.split("."))
    if spark.catalog.tableExists(full):
        v = spark.sql(f"SELECT max({col}) FROM {full}").first()[0]
        return str(v) if v else None
    return None


def assert_reset_allowed(catalog: str) -> None:
    """reset (drop Silver/Gold) chỉ cho dev/test. Prod phải backfill qua staging + gate."""
    if catalog.lower().endswith("_prod") or catalog.lower() == "prod":
        raise PermissionError(
            f"reset=true bị cấm trên {catalog}: dùng backfill thường "
            "(staging -> gate -> publish), xem docs/runbook.md"
        )


def assert_fresh(latest_published, today: str, max_age_days: int) -> None:
    """Batch Gold mới nhất phải trong max_age_days ngày (ML không chạy trên data cũ)."""
    if latest_published is None:
        raise RuntimeError("Chưa có batch Gold nào được publish (ops.published_batches rỗng)")
    age = (
        date.fromisoformat(check_date(today))
        - date.fromisoformat(check_date(str(latest_published)))
    ).days
    if age > max_age_days:
        raise RuntimeError(
            f"Gold cũ {age} ngày (batch mới nhất {latest_published}) > "
            f"{max_age_days}: job daily lỗi/trễ? Dừng để không dùng dữ liệu cũ"
        )


def table_version(spark, table: str) -> int | None:
    """Version Delta hiện tại; None nếu bảng chưa tồn tại (publish lần đầu)."""
    if not spark.catalog.tableExists(table):
        return None
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]


def record_versions(
    spark, catalog: str, run_id: str, as_of_date: str, layer: str, tables: list[str]
) -> None:
    rows = [(run_id, check_date(as_of_date), layer, t, table_version(spark, t)) for t in tables]
    if not rows:
        return
    (
        spark.createDataFrame(
            rows,
            "run_id string, as_of_date string, layer string, "
            "table_name string, version_before long",
        )
        .withColumn("as_of_date", F.col("as_of_date").cast("date"))
        .withColumn("captured_at", F.current_timestamp())
        .write.format("delta")
        .mode("append")
        .saveAsTable(fq(catalog, "ops", "publish_versions"))
    )
