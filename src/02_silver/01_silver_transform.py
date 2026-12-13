# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: bronze -> ép kiểu, khử trùng, DQ gate, MERGE / SCD2
# MAGIC Notebook mỏng: đọc tham số rồi gọi `lakehouse.pipelines.silver.run` (logic + test ở `src/lakehouse/pipelines`).
# MAGIC - `as_of_date` trống = mọi ngày bronze sau watermark (`ops.pipeline_runs`), tăng dần.
# MAGIC - Thiếu file bảng bắt buộc / DQ gate / đối soát lệch -> task FAILED (xem `ops.task_runs`,
# MAGIC   `ops.file_manifest`, `ops.dq_results`, dashboard *Lakehouse Operations Monitor*).

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.text("as_of_date", "")
dbutils.widgets.text("max_fail_pct", "5")
dbutils.widgets.text("expected_lag_days", "")  # "" = tắt ngày dự kiến / SLA
dbutils.widgets.text("sla_hour", "9")
dbutils.widgets.text("daily_from", "")  # "" = tự suy ra
dbutils.widgets.text("timezone", "Asia/Ho_Chi_Minh")  # múi giờ nghiệp vụ ("hôm nay")
# trống = mặc định SilverConfig (35 ngày, tuần tự)
dbutils.widgets.text("correction_window_days", "")
dbutils.widgets.text("parallel", "false")

# COMMAND ----------

import os
import sys
from pathlib import Path

src_dir = str(Path(os.getcwd()).parents[0])
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from lakehouse.admin.governance import assert_pipeline_identity
from lakehouse.pipelines.silver import SilverConfig, run

cfg = SilverConfig.from_widgets(dbutils.widgets.get)
assert_pipeline_identity(spark, cfg.catalog)  # governance bật -> phải thấy PII
days = run(spark, cfg)
print("processed:", days)
