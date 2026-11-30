"""Mỗi view dashboard phải chạy được trên đúng schema của mart (dựng từ dữ liệu sinh 1 ngày)."""

import pytest
from pyspark.sql import functions as F

from lakehouse.bi.dashboard_views import VIEWS, view_statements
from lakehouse.transforms import gold as g
from lakehouse.transforms import gold_cards as gc
from lakehouse.transforms import gold_deposit as gd

AS_OF = "2026-11-01"


@pytest.fixture(scope="module")
def marts(spark, results):
    r = {t: x.valid for t, x in results.items()}
    cust = r["core_customers"].withColumn("valid_from", F.lit(AS_OF).cast("date")) \
        .withColumn("valid_to", F.lit(None).cast("date")).withColumn("is_current", F.lit(True))
    dim_customer = g.build_dim_customer(cust)
    dim_product = g.build_dim_product(r["ref_products"])
    fact_loan = g.build_fact_loan_daily(r["loan_snapshots"], dim_customer)
    overdue = g.build_mart_loan_overdue_daily(fact_loan, dim_product)
    card_daily = gc.build_mart_card_kpi_daily(r["card_master"], r["card_transactions_hist"],
                                              r["card_statements_hist"], AS_OF)
    trend = gd.build_mart_deposit_trend(r["core_accounts"], dim_product, r["ref_fx_rates"],
                                        r["ref_branches"], AS_OF)
    m = {
        "dim_branch": g.build_dim_branch(r["ref_branches"]),
        "loan_mart_overdue_daily": overdue,
        "loan_mart_npl_daily": g.build_mart_npl_daily(overdue),
        "card_mart_kpi_daily": card_daily,
        "card_mart_spend_mix": gc.build_mart_card_spend_mix(r["card_transactions_hist"], AS_OF),
        "card_mart_kpi_monthly": gc.build_mart_card_kpi_monthly(
            card_daily, AS_OF, using_mtd=gc.using_members_by_month(
                r["card_transactions_hist"], r["card_master"])),
        "dep_mart_trend": trend,
        "dep_mart_monthly": gd.build_mart_deposit_monthly(trend, AS_OF),
        "dep_mart_by_tenor": gd.build_mart_deposit_by_tenor(r["core_accounts"], dim_product,
                                                                r["ref_fx_rates"], AS_OF),
        "dep_mart_casa_customer": gd.build_mart_casa_customer(r["core_accounts"], dim_product,
                                                          dim_customer, AS_OF),
        "dep_mart_new_accounts": gd.build_mart_deposit_new_accounts(r["core_accounts"])
        .withColumn("as_of_date", F.lit(AS_OF).cast("date")),
        "ref_targets": r["ref_targets"],
        # batch Gold đang phục vụ (view đọc ngày từ đây, không lấy max ngày của từng mart)
        "published_batches": spark.createDataFrame([(AS_OF,)], "d string")
        .select(F.col("d").cast("date").alias("as_of_date")),
    }
    for name, df in m.items():
        # chốt dữ liệu (cắt lineage): trên Databricks mart là bảng thật; ở test DataFrame lười
        # bị nhân lên mỗi lần CTE tham chiếu -> plan khổng lồ, hết heap
        df = df.localCheckpoint()
        m[name] = df
        df.createOrReplaceTempView(name)
    return m


def _local(sql: str) -> str:
    for schema in ("gold_serving", "gold", "silver", "ops"):
        sql = sql.replace("{catalog}." + schema + ".", "")
    return sql


@pytest.mark.parametrize("view", VIEWS, ids=[v[2] for v in VIEWS])
def test_view_runs_and_returns_rows(spark, marts, view):
    dash, order, name, desc, sql = view
    rows = spark.sql(_local(sql)).collect()
    assert rows, f"{name} ({desc}) trả về 0 dòng"


def test_views_read_published_batch_not_latest_mart_date():
    """Publish lỗi giữa chừng / chưa publish: mart có thể đã có ngày mới hơn batch đã publish.
    View không được tự lấy max(as_of_date) của mart (sẽ trộn ngày cũ / mới giữa các visual)."""
    import re

    for _, _, name, _, sql in VIEWS:
        assert not re.search(r"max\(as_of_date\) FROM \{catalog\}\.gold\.", sql), name


def test_three_dashboards_in_order():
    by = {}
    for dash, order, *_ in VIEWS:
        by.setdefault(dash, []).append(order)
    assert set(by) == {"card", "overdue", "deposit"}
    assert all(sorted(v) == list(range(1, len(v) + 1)) for v in by.values())


def test_view_statements_qualified():
    sql = view_statements("bank_dev")
    assert len(sql) == len(VIEWS)
    assert all(s.startswith("CREATE OR REPLACE VIEW bank_dev.gold.v_") for s in sql)
    assert not any("{catalog}" in s for s in sql)


def test_card_kpi_view_values(spark, marts):
    sql = next(v[4] for v in VIEWS if v[2] == "v_card_kpi_cards")
    r = spark.sql(_local(sql)).first()
    total = marts["card_mart_kpi_daily"].agg(F.sum("eop_members")).first()[0]
    assert r.customer_base == total
    assert r.new_vs_month_target_pct is not None   # có chỉ tiêu tháng 11/2026


def test_deposit_table_shares_sum_to_100(spark, marts):
    sql = next(v[4] for v in VIEWS if v[2] == "v_deposit_account_group_table")
    rows = spark.sql(_local(sql)).collect()
    assert sum(float(r.share_pct) for r in rows) == pytest.approx(100)
    assert {r.group_class for r in rows} == {"1-CASA", "2-TD", "3-ISA"}
