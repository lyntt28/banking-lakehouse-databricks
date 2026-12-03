# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Gate: lần chạy này có việc không? (tiết kiệm compute)
# MAGIC Prod chạy mỗi giờ 06:30 -> 10:30 để đợi file. Gold của ngày dự kiến đã publish -> đặt task
# MAGIC value `has_work=false`, task điều kiện `has_work` bỏ qua phần còn lại của job (trạng thái
# MAGIC Excluded, job vẫn SUCCESS). Chỉ đọc `ops.published_batches`.
# MAGIC Logic: `lakehouse.control.calendar.skip_reason` (test: `tests/test_skip_gate.py`).

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.text("as_of_date", "")
dbutils.widgets.text("expected_lag_days", "")
dbutils.widgets.text("require_progress", "false")
dbutils.widgets.text("force", "false")
dbutils.widgets.text("timezone", "Asia/Ho_Chi_Minh")  # múi giờ nghiệp vụ ("hôm nay")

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
from lakehouse.control.calendar import expected_processing_date, skip_reason  # noqa: E402
from lakehouse.control.monitor import latest_published_date  # noqa: E402

catalog = dbutils.widgets.get("catalog")
lag = dbutils.widgets.get("expected_lag_days").strip()
tz = dbutils.widgets.get("timezone").strip() or DEFAULT_TZ
expected = expected_processing_date(datetime.now(ZoneInfo(tz)), int(lag)) if lag else None
published = latest_published_date(spark, catalog) if expected else None
reason = skip_reason(
    published,
    expected,
    as_of_date=dbutils.widgets.get("as_of_date").strip(),
    require_progress=dbutils.widgets.get("require_progress").strip() == "true",
    force=dbutils.widgets.get("force").strip() == "true",
)
log(
    "skip_gate",
    catalog=catalog,
    expected_date=expected,
    latest_published=published,
    has_work=reason is None,
    reason=reason,
)
dbutils.jobs.taskValues.set(key="has_work", value="false" if reason else "true")
print("SKIP:" if reason else "RUN", reason or "")
