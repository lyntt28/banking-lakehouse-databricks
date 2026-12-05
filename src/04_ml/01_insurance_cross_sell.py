# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - ML: bán chéo bảo hiểm (propensity) - feature table, train, MLflow, chấm điểm
# MAGIC 1. Feature 1 dòng / KH cá nhân / ngày từ Silver -> `gold.ins_feature_customer`.
# MAGIC 2. Nhãn: `label_mode=holder` (đang có HĐ INFORCE) hoặc `future` (mua mới trong
# MAGIC    `horizon_days` sau as_of; cần lịch sử, chọn as_of cũ hơn ngày mới nhất >= horizon).
# MAGIC 3. Train HistGradientBoosting, log MLflow (ROC-AUC, PR-AUC, lift top 10%) cho 2 cách đánh
# MAGIC    giá: chia ngẫu nhiên cùng ngày và out-of-time (train snapshot cũ -> chấm ngày mới, `oot_*`),
# MAGIC    đăng ký model Unity Catalog `<catalog>.gold.ins_propensity_model`.
# MAGIC 4. Chấm điểm KH CHƯA có HĐ -> `gold.ins_propensity_scores` (danh sách cho telesale).

# COMMAND ----------

# MAGIC %pip install -q scikit-learn==1.5.2 "mlflow-skinny[databricks]"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "bank_dev")
dbutils.widgets.text("as_of_date", "")
dbutils.widgets.dropdown("label_mode", "holder", ["holder", "future"])
dbutils.widgets.text("horizon_days", "90")
dbutils.widgets.dropdown("register", "true", ["true", "false"])
dbutils.widgets.text("max_gold_age_days", "2")
catalog = dbutils.widgets.get("catalog")
as_of_date = dbutils.widgets.get("as_of_date").strip()
label_mode = dbutils.widgets.get("label_mode")
horizon = int(dbutils.widgets.get("horizon_days"))
register = dbutils.widgets.get("register") == "true"
max_gold_age_days = int(dbutils.widgets.get("max_gold_age_days"))

# COMMAND ----------

import os
import sys
from datetime import date, timedelta
from pathlib import Path

src_dir = str(Path(os.getcwd()).parents[0])
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

import mlflow  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.admin.governance import assert_pipeline_identity  # noqa: E402
from lakehouse.common.dates import check_date  # noqa: E402
from lakehouse.common.delta_io import overwrite_date  # noqa: E402
from lakehouse.control.runs import assert_fresh  # noqa: E402
from lakehouse.transforms.gold import snapshot_as_of  # noqa: E402
from lakehouse.transforms.ml_features import (
    NUMERIC_FEATURES,
    build_customer_features,
    build_labels,
    evaluate_out_of_time,
    out_of_time_train_date,
    train_model,
    training_set,
)

S, G = f"{catalog}.silver", f"{catalog}.gold"


def silver_as_of(table: str, keys: list[str], d: str):
    """Snapshot Silver theo ngày (ADR-026) -> 1 dòng / thực thể tại ngày `d`. KHÔNG đọc cả
    bảng: feature là tổng hợp theo KH, nhiều ngày snapshot sẽ cộng trùng, và nhìn thấy ngày
    sau `d` là rò rỉ dữ liệu tương lai vào feature / nhãn."""
    return snapshot_as_of(spark.table(f"{S}.{table}"), keys, d)


def label_policies(d: str):
    """Hợp đồng dùng để sinh nhãn tại ngày `d`.

    `holder`: biết tại `d`. `future`: nhãn = HĐ mua trong (d, d + horizon] nên phải đọc
    snapshot BIẾT tại `d + horizon` (snapshot ngày `d` chưa có các HĐ đó)."""
    if label_mode != "future":
        return silver_as_of("ins_policies", ["policy_id"], d)
    end = (date.fromisoformat(d) + timedelta(days=horizon)).isoformat()
    return silver_as_of("ins_policies", ["policy_id"], end)


if not as_of_date:
    # Chỉ dùng ngày đã qua gate Gold; job daily lỗi / trễ -> dừng thay vì train trên dữ liệu cũ
    latest = spark.sql(f"SELECT max(as_of_date) FROM {catalog}.ops.published_batches").first()[0]
    assert_fresh(latest, str(spark.sql("SELECT current_date()").first()[0]), max_gold_age_days)
    as_of_date = str(latest)
assert_pipeline_identity(spark, catalog)
as_of_date = check_date(as_of_date)
day = F.lit(as_of_date).cast("date")
print(f"as_of_date={as_of_date} label_mode={label_mode}")

# COMMAND ----------

# 1) Feature table (point-in-time: phiên bản KH có hiệu lực tại as_of)
customers = spark.table(f"{S}.core_customers").filter(
    (F.col("valid_from") <= day) & (F.col("valid_to").isNull() | (F.col("valid_to") >= day))
)
feats = build_customer_features(
    as_of_date,
    customers,
    silver_as_of("core_accounts", ["account_id"], as_of_date),
    spark.table(f"{S}.loan_snapshots"),  # build_customer_features tự lọc as_of_date
    silver_as_of("card_master", ["card_no"], as_of_date),
    spark.table(f"{S}.card_transactions_hist"),
    spark.table(f"{S}.ref_fx_rates")
    .filter(F.col("rate_date") <= day)
    .groupBy("currencycd")
    .agg(F.max_by("rate_to_vnd", "rate_date").alias("rate_to_vnd")),
)
overwrite_date(feats, f"{G}.ins_feature_customer", "as_of_date", as_of_date)
feats = spark.table(f"{G}.ins_feature_customer").filter(F.col("as_of_date") == day)

# COMMAND ----------

# 2) Train + MLflow
labels = build_labels(label_policies(as_of_date), as_of_date, label_mode, horizon)
pdf = training_set(
    feats, labels, silver_as_of("ins_policies", ["policy_id"], as_of_date), as_of_date, label_mode
).toPandas()
print(f"{len(pdf):,} KH, tỷ lệ nhãn 1 = {pdf['label'].mean():.3%}")

mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/insurance_cross_sell")
# Out-of-time: train trên snapshot feature CŨ đã lưu (point-in-time), chấm trên ngày as_of.
# Cửa sổ nhãn của tập train phải kết thúc trước as_of (gap = horizon ở mode future).
saved = [
    str(r[0])
    for r in spark.table(f"{G}.ins_feature_customer").select("as_of_date").distinct().collect()
]
oot_date = out_of_time_train_date(as_of_date, saved, horizon if label_mode == "future" else 0)
oot_metrics = {}
if oot_date:
    old_feats = spark.table(f"{G}.ins_feature_customer").filter(
        F.col("as_of_date") == F.lit(oot_date).cast("date")
    )
    old_pdf = training_set(
        old_feats,
        build_labels(label_policies(oot_date), oot_date, label_mode, horizon),
        silver_as_of("ins_policies", ["policy_id"], oot_date),
        oot_date,
        label_mode,
    ).toPandas()
    oot_metrics = {f"oot_{k}": v for k, v in evaluate_out_of_time(old_pdf, pdf).items()}
else:
    print("Chưa có snapshot feature đủ cũ -> bỏ qua out-of-time (chạy job vài tuần để có)")

with mlflow.start_run(run_name=f"hgb_{label_mode}_{as_of_date}") as run:
    model, metrics = train_model(pdf)  # model dùng để chấm điểm: train trên ngày mới nhất
    mlflow.log_params(
        {
            "as_of_date": as_of_date,
            "label_mode": label_mode,
            "horizon_days": horizon,
            "n_features": len(NUMERIC_FEATURES),
            "oot_train_date": oot_date or "none",
        }
    )
    mlflow.log_metrics({**metrics, **oot_metrics})
    sample = pdf[NUMERIC_FEATURES].astype(float).head(5)
    mlflow.sklearn.log_model(
        model,
        "model",
        input_example=sample,
        registered_model_name=f"{G}.ins_propensity_model" if register else None,
    )
print(metrics)
print(oot_metrics or "out-of-time: chưa có")

# COMMAND ----------

# 3) Chấm điểm KH chưa có hợp đồng hiệu lực -> danh sách ưu tiên cho telesale
holders = build_labels(
    silver_as_of("ins_policies", ["policy_id"], as_of_date), as_of_date, "holder"
).select("customer_id")
cand = feats.join(holders, "customer_id", "left_anti").toPandas()
cand["score"] = model.predict_proba(cand[NUMERIC_FEATURES].astype(float))[:, 1]
scores = (
    spark.createDataFrame(cand[["customer_id", "segment", "province", "score"]])
    .withColumn("as_of_date", day)
    .withColumn("score_decile", F.ntile(10).over(Window.orderBy(F.desc("score"))))
    .withColumn("model_run_id", F.lit(run.info.run_id))
)
overwrite_date(scores, f"{G}.ins_propensity_scores", "as_of_date", as_of_date)
display(
    spark.table(f"{G}.ins_propensity_scores")
    .filter(F.col("as_of_date") == day)
    .orderBy(F.desc("score"))
    .limit(20)
)
