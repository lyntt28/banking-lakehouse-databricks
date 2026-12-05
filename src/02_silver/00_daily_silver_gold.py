# Databricks notebook source
# MAGIC %md
# MAGIC # 02.0 - Daily: Silver mọi ngày chờ, rồi Gold mọi ngày còn nợ (task chính của job hằng ngày)
# MAGIC - `as_of_date` trống: Silver cho mọi ngày bronze sau watermark (thứ tự ngày tăng dần),
# MAGIC   rồi Gold (gate + publish) cho mọi ngày Silver đã SUCCESS mà Gold chưa SUCCESS.
# MAGIC - Không còn xen kẽ từng ngày: Silver giữ snapshot theo ngày (ADR-026).
# MAGIC - Gold lần trước fail gate / thiếu ngày ở giữa -> tự dựng lại.
# MAGIC - Notebook `01_silver_transform` / `03_gold/01_gold_build` vẫn dùng được để chạy riêng 1 ngày.

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.text("as_of_date", "")
dbutils.widgets.text("max_fail_pct", "5")
dbutils.widgets.text("expected_lag_days", "")  # "" = tắt ngày dự kiến / SLA
dbutils.widgets.text("sla_hour", "9")
dbutils.widgets.text("daily_from", "")  # "" = tự suy ra
# múi giờ nghiệp vụ: quyết định "hôm nay" cho ngày dự kiến + hạn SLA
dbutils.widgets.text("timezone", "Asia/Ho_Chi_Minh")
# cửa sổ soi file sửa (ngày lùi từ watermark Silver); cũ hơn -> replay tay, xem ADR-026
dbutils.widgets.text("correction_window_days", "35")
# smoke test CD: true = không xử lý ngày nào thì FAIL (job xanh phải chứng minh có xử lý)
dbutils.widgets.text("require_progress", "false")
# true = kiểm tra các bảng Silver cùng tầng + 3 nhánh Gold song song (mặc định tắt, xem
# SilverConfig.parallel)
dbutils.widgets.text("parallel", "false")

# COMMAND ----------

import os
import sys
from pathlib import Path

src_dir = str(Path(os.getcwd()).parents[0])
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from lakehouse.admin.governance import assert_pipeline_identity
from lakehouse.common.dates import DEFAULT_TZ, check_date
from lakehouse.control.runs import watermark
from lakehouse.pipelines import daily
from lakehouse.pipelines.silver import SilverConfig

as_of = dbutils.widgets.get("as_of_date").strip()
if as_of == "latest":  # smoke test: chạy lại ngày Silver mới nhất
    as_of = daily.resolve_as_of(as_of, watermark(spark, dbutils.widgets.get("catalog"), "silver"))
cfg = SilverConfig(
    catalog=dbutils.widgets.get("catalog"),
    as_of_date=check_date(as_of) if as_of else "",
    max_fail_pct=float(dbutils.widgets.get("max_fail_pct")),
    expected_lag_days=(
        int(lag) if (lag := dbutils.widgets.get("expected_lag_days").strip()) else None
    ),
    sla_hour=int(dbutils.widgets.get("sla_hour") or 9),
    daily_from=dbutils.widgets.get("daily_from").strip(),
    tz=dbutils.widgets.get("timezone").strip() or DEFAULT_TZ,
    correction_window_days=int(dbutils.widgets.get("correction_window_days") or 35),
    parallel=dbutils.widgets.get("parallel").strip() == "true",
)
assert_pipeline_identity(spark, cfg.catalog)
# lỗi hạ tầng (mạng, storage) -> tự thử lại 1 lần sau 2 phút; lỗi DQ / đối soát / thiếu file
# -> dừng ngay (job không retry: chạy lại cũng ra lỗi đó)
days = daily.run_with_retries(lambda: daily.run(spark, cfg))
if dbutils.widgets.get("require_progress").strip() == "true":
    daily.assert_progress(days)
print("processed:", days)
