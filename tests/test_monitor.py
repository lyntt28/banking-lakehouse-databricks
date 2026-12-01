"""Job giám sát (control/monitor.py): quyết định có cảnh báo hay không."""

import pytest
from pyspark.sql import functions as F

from lakehouse.control.monitor import (
    DqRun,
    check_all,
    dq_spike_issues,
    freshness_issues,
)


def test_freshness_ok_within_allowed_age():
    assert freshness_issues("2026-11-29", "2026-11-30", 1) == []


def test_freshness_flags_stale_gold_and_empty_pointer():
    [issue] = freshness_issues("2026-11-27", "2026-11-30", 1)
    assert issue.check == "freshness" and "cũ 3 ngày" in issue.detail
    [empty] = freshness_issues(None, "2026-11-30", 1)
    assert "chưa có batch" in empty.detail


def _runs(rule, pcts, table="core_accounts"):
    return [DqRun(table, rule, f"2026-11-{i + 1:02d} 07:00:00", p) for i, p in enumerate(pcts)]


def test_dq_spike_flags_rule_far_above_its_baseline():
    [issue] = dq_spike_issues(_runs("balance_not_negative", [0.4, 0.5, 0.6, 0.5, 2.1]))
    assert issue.check == "dq_spike" and "core_accounts.balance_not_negative" in issue.detail


@pytest.mark.parametrize(
    "pcts",
    [
        [0.4, 0.5, 0.6, 0.5, 0.9],  # tăng nhưng chưa gấp đôi trung vị
        [0.0, 0.0, 0.0, 0.0, 0.3],  # "gấp vô hạn" nhưng dưới min_pct -> không báo
        [0.1, 3.0],  # chưa đủ 3 lần trước để có mốc
    ],
)
def test_dq_spike_ignores_noise(pcts):
    assert dq_spike_issues(_runs("r", pcts)) == []


def test_dq_spike_only_latest_run_counts():
    """Đột biến ở lần giữa nhưng lần mới nhất đã về bình thường -> không báo nữa."""
    assert dq_spike_issues(_runs("r", [0.5, 0.5, 0.5, 4.0, 0.5])) == []


def test_check_all_reads_ops_tables(spark):
    spark.sql("DROP SCHEMA IF EXISTS ops CASCADE")
    spark.sql("CREATE SCHEMA ops")
    try:
        (
            spark.createDataFrame([("2026-11-28", "b1")], "as_of_date string, run_id string")
            .withColumn("as_of_date", F.col("as_of_date").cast("date"))
            .write.format("delta")
            .saveAsTable("ops.published_batches")
        )
        rows = [
            ("core_accounts", "balance_not_negative", f"run{i}", p)
            for i, p in enumerate([0.5, 0.5, 0.5, 3.0])
        ]
        (
            spark.createDataFrame(
                rows, "table_name string, rule_name string, run_id string, fail_pct double"
            )
            .withColumn(
                "run_ts",
                F.current_timestamp()
                - F.expr("INTERVAL 1 DAYS")
                + F.make_interval(secs=F.monotonically_increasing_id().cast("int")),
            )
            .write.format("delta")
            .saveAsTable("ops.dq_results")
        )
        issues = check_all(spark, "", "2026-11-30", max_age_days=1)
        assert sorted(i.check for i in issues) == ["dq_spike", "freshness"]
        assert check_all(spark, "", "2026-11-29", max_age_days=1) == [
            i for i in issues if i.check == "dq_spike"
        ]
    finally:
        spark.sql("DROP SCHEMA IF EXISTS ops CASCADE")
