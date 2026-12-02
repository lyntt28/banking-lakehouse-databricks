# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Giám sát: dữ liệu có tươi không, DQ có tăng đột biến không
# MAGIC Job riêng `banking_monitor_daily`, độc lập với job daily (job daily không chạy thì không task
# MAGIC nào bên trong nó cảnh báo được). Chỉ ĐỌC `ops.*`. Có vấn đề -> raise -> job FAILED -> email.
# MAGIC - freshness: batch Gold mới nhất cũ hơn `max_gold_age_days` ngày.
# MAGIC - dq_spike: tỷ lệ lỗi rule DQ mới nhất > 2x trung vị 7 lần trước (và >= 0.5%).
# MAGIC Logic: `src/lakehouse/control/monitor.py` (test: `tests/test_monitor.py`).

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.text("max_gold_age_days", "2")
dbutils.widgets.text("timezone", "Asia/Ho_Chi_Minh")  # múi giờ nghiệp vụ ("hôm nay")
catalog = dbutils.widgets.get("catalog")
max_gold_age_days = int(dbutils.widgets.get("max_gold_age_days"))

# COMMAND ----------

import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

src_dir = str(Path(os.getcwd()).parents[0])
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from lakehouse.common.dates import DEFAULT_TZ  # noqa: E402
from lakehouse.common.ops_log import log  # noqa: E402
from lakehouse.control.monitor import check_all  # noqa: E402

# Giờ địa phương theo múi giờ nghiệp vụ, KHÔNG dùng current_date() của Spark: session timezone
# trên serverless mặc định là UTC -> "hôm nay" lệch với lịch mà pipeline dùng.
tz = dbutils.widgets.get("timezone").strip() or DEFAULT_TZ
today = datetime.now(ZoneInfo(tz)).date().isoformat()
issues = check_all(spark, catalog, today, max_gold_age_days)
log("monitor", catalog=catalog, today=today, issues=[str(i) for i in issues])
if issues:
    raise RuntimeError(f"{len(issues)} vấn đề giám sát:\n" + "\n".join(str(i) for i in issues))
print("OK: Gold đủ mới, không có rule DQ tăng đột biến")
