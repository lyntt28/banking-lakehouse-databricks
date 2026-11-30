# Databricks notebook source
# MAGIC %md
# MAGIC # 03.3 - Mô tả bảng / cột trong Unity Catalog (COMMENT)
# MAGIC Nguồn: `docs/data_dictionary.md` (bảng Gold / Ops, cột dùng chung) + spec Silver.
# MAGIC Chỉ ghi khi mô tả khác bản đang có -> chạy hằng ngày, ngày thường không ALTER gì.
# MAGIC Logic: `src/lakehouse/admin/table_docs.py` (test: `tests/test_table_docs.py`).

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
catalog = dbutils.widgets.get("catalog")
dry_run = dbutils.widgets.get("dry_run") == "true"

# COMMAND ----------

import os
import sys
from pathlib import Path

repo_root = Path(os.getcwd()).parents[1]          # notebook nằm ở <repo>/src/03_gold
if str(repo_root / "src") not in sys.path:
    sys.path.insert(0, str(repo_root / "src"))

from lakehouse.admin.table_docs import apply  # noqa: E402

md = (repo_root / "docs" / "data_dictionary.md").read_text(encoding="utf-8")
statements = apply(spark, catalog, md, dry_run=dry_run)
for sql in statements:
    print(sql)
print(f"{len(statements)} câu {'(dry run, chưa chạy)' if dry_run else 'đã chạy'}")
