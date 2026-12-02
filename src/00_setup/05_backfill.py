# Databricks notebook source
# MAGIC %md
# MAGIC # 00.5 - Backfill Silver + Gold
# MAGIC Gọi `02_silver/00_daily_silver_gold` 1 lần: xử lý mọi ngày sau watermark
# MAGIC (`ops.pipeline_runs`), mỗi ngày Silver rồi Gold.
# MAGIC - `reset=true` (CHỈ dev/test): xoá bảng Silver + Gold + trạng thái batch rồi dựng lại từ đầu.
# MAGIC   Bị chặn trên catalog prod: prod dùng quy trình staging -> gate -> publish (docs/runbook.md),
# MAGIC   không drop bảng mà người dùng đang đọc. Sau reset phải chạy lại governance (mask/filter
# MAGIC   gắn trên bảng bị drop sẽ mất).
# MAGIC   CHẠY VỚI `max_retries = 0`: task fail giữa chừng mà job retry thì lần chạy lại sẽ
# MAGIC   reset lần nữa, xoá sạch tiến độ. Muốn chạy tiếp sau khi fail: `reset=false`
# MAGIC   (chạy tiếp từ watermark của `ops.pipeline_runs`).

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.dropdown("reset", "false", ["false", "true"])
catalog = dbutils.widgets.get("catalog")
reset = dbutils.widgets.get("reset") == "true"

# COMMAND ----------

import os
import sys
from pathlib import Path

src_dir = str(Path(os.getcwd()).parents[0])
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from lakehouse.common.delta_io import list_tables  # noqa: E402
from lakehouse.control.lock import writer_lock  # noqa: E402
from lakehouse.control.runs import assert_reset_allowed  # noqa: E402

if reset:
    assert_reset_allowed(catalog)
    # job khác đang ghi -> WriterBusy: không drop bảng đang được ghi
    with writer_lock(spark, catalog, "backfill_reset"):
        for schema in ["silver", "silver_stage", "gold", "gold_stage", "gold_serving"]:
            if not spark.catalog.databaseExists(f"{catalog}.{schema}"):
                continue
            for t in list_tables(spark, f"{catalog}.{schema}"):
                spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.`{t}`")
                print(f"dropped {catalog}.{schema}.{t}")
        for t in ["pipeline_runs", "published_batches", "publish_versions"]:
            spark.sql(f"DROP TABLE IF EXISTS {catalog}.ops.{t}")

# COMMAND ----------

# Silver + Gold xen kẽ từng ngày (bắt buộc: Silver snapshot là MERGE, xem lakehouse/pipelines/daily.py)
# timeout 0 = KHÔNG giới hạn: backfill nhiều tháng (mỗi mốc cuối tháng mang trọn 1 tháng giao
# dịch) chạy lâu hơn mọi mốc cố định; hết timeout -> task fail -> job retry chạy lại reset và
# xoá sạch tiến độ. Muốn chặn thời gian thì đặt timeout ở cấp job, đừng đặt ở đây.
dbutils.notebook.run(
    "../02_silver/00_daily_silver_gold", 0, {"catalog": catalog, "as_of_date": ""}
)
display(spark.table(f"{catalog}.ops.pipeline_runs").orderBy("as_of_date", "layer", "started_at"))
