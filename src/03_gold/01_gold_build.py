# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold: star schema + mart cho dashboard
# MAGIC Notebook mỏng: gọi `lakehouse.pipelines.gold.run` (logic + test ở `src/lakehouse/pipelines`).
# MAGIC - Dimension: `dim_date`, `dim_branch`, `dim_product`, `dim_customer` (SCD2).
# MAGIC - Fact: `loan_fact_daily`, `core_fact_transaction`. Mart: xem `docs/gold_dashboards.md`.
# MAGIC - **Gate trước publish**: mart đối soát ghi vào `gold_stage`, đối soát (dư nợ Silver–Gold,
# MAGIC   KPI thẻ, tiền gửi deposit_summary) chạy trên bản stage; lệch -> dừng, bảng `gold` giữ nguyên.
# MAGIC   Đạt -> publish + `ops.published_batches`.
# MAGIC - `as_of_date` trống = mọi ngày Silver SUCCESS mà Gold chưa SUCCESS.

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.text("as_of_date", "")

# COMMAND ----------

import os
import sys
from pathlib import Path

src_dir = str(Path(os.getcwd()).parents[0])
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from lakehouse.admin.governance import assert_pipeline_identity
from lakehouse.common.dates import check_date
from lakehouse.pipelines.gold import GoldConfig, run

as_of = dbutils.widgets.get("as_of_date").strip()
cfg = GoldConfig(
    catalog=dbutils.widgets.get("catalog"), as_of_date=check_date(as_of) if as_of else ""
)
assert_pipeline_identity(spark, cfg.catalog)  # governance bật -> phải thấy PII
days = run(spark, cfg)

# COMMAND ----------

if days:
    display(
        spark.table(f"{cfg.catalog}.gold_serving.loan_mart_npl_daily")
        .orderBy("as_of_date", ascending=False)
        .limit(10)
    )
