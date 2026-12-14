"""Silver: test trên dữ liệu sinh bởi data_generator (đọc như Bronze: mọi cột string)."""

import pytest
from pyspark.sql import functions as F

from lakehouse.common.delta_io import merge_condition
from lakehouse.pipelines.silver import control_total_breach
from lakehouse.transforms.dq import breached_rules, dq_summary
from lakehouse.transforms.silver import (
    add_dup_key_count,
    latest_delivery,
    prepare_silver,
    quarantine_records,
)
from lakehouse.transforms.silver_tables import CUSTOMERS, ORDER, TABLES

AS_OF = "2026-11-01"


@pytest.mark.parametrize("table", ORDER)
def test_row_counts_reconcile(bronze, results, table):
    r = results[table]
    assert (
        bronze[table].count()
        == r.valid.count() + r.quarantine.count() + r.exact_dupes + r.superseded
    )


@pytest.mark.parametrize("table", ORDER)
def test_valid_keys_unique_and_not_null(results, table):
    key = TABLES[table].key
    v = results[table].valid
    if table == "card_overdue_source":  # grain chưa xác nhận duy nhất: dòng cùng khóa hợp lệ
        key = ["report_dt", "mng_br", "del_grp"]
        assert v.filter(" OR ".join(f"`{k}` IS NULL" for k in key)).count() == 0
        return
    assert v.filter(" OR ".join(f"`{k}` IS NULL" for k in key)).count() == 0
    assert v.groupBy(*key).count().filter("count > 1").count() == 0


@pytest.mark.parametrize("table", ORDER)
def test_valid_has_no_helper_columns(results, table):
    cols = results[table].valid.columns
    assert not [c for c in cols if c.startswith(("_raw_", "_dup_", "_fk_", "_failed"))]


def test_injected_errors_are_quarantined(results):
    def rules(t):
        return {
            r
            for row in results[t].quarantine.select(F.explode("_failed_rules")).collect()
            for r in row
        }

    assert "balance_not_negative" in rules("loan_snapshots")
    # lỗi thuộc tính của khoản vay KHÔNG cách ly (dư nợ vẫn đúng) -> giữ dòng kèm cờ
    assert not {"start_before_maturity", "debt_group_in_range"} & rules("loan_snapshots")
    assert {"customer_exists"} <= rules("core_accounts")
    assert {"amount_positive", "account_exists"} <= rules("core_transactions")
    assert "customer_id_not_null" in rules("core_customers")


def test_loans_valid_business_rules(results):
    v = results["loan_snapshots"].valid
    assert v.filter("ducuoi < 0 OR ducuoi IS NULL").count() == 0
    # debt_group tính lại từ DPD, is_npl = nhóm 3-5
    assert v.filter("is_npl <> (debt_group >= 3)").count() == 0
    assert v.filter("songay_nqh >= 90 AND debt_group < 3").count() == 0
    assert dict(v.dtypes)["as_of_date"] == "date"


def test_generated_data_passes_every_rule_threshold(results):
    """Dữ liệu sinh ra (có lỗi cài sẵn) không chạm ngưỡng dừng của rule nào, kể cả rule
    critical 0% và tổng kiểm soát dư nợ -> pipeline dev không dừng vô cớ."""
    for t in ORDER:
        s = dq_summary(results[t].checked, TABLES[t].dq_rules, t)
        assert breached_rules(s, TABLES[t].dq_rules, max_fail_pct=5.0) == [], t
        if TABLES[t].control_total:
            source, quarantined = results[t].control_totals(TABLES[t].control_total)
            assert control_total_breach(t, source, quarantined, 5.0) is None, t


def test_loan_attribute_errors_keep_balance_with_flag(results):
    """Khoản vay sai ngày giải ngân / nhom_no nguồn vẫn vào Silver (dư nợ không rơi khỏi báo
    cáo), có cờ `dq_warnings` để tra lại. Chỉ dư nợ âm / thiếu mới bị cách ly."""
    v = results["loan_snapshots"].valid
    assert "dq_warnings" in v.columns
    flagged = v.filter("datestart > datemat OR nhom_no NOT BETWEEN 1 AND 5")
    assert flagged.count() > 0
    assert (
        flagged.filter(
            "NOT (array_contains(dq_warnings, 'start_before_maturity') "
            "OR array_contains(dq_warnings, 'debt_group_in_range'))"
        ).count()
        == 0
    )
    assert v.filter("size(dq_warnings) = 0").count() > 0  # dòng sạch: mảng rỗng, không NULL
    assert v.filter("dq_warnings IS NULL").count() == 0


def test_loan_control_total_counts_quarantined_balance(results):
    """Tổng kiểm soát = |dư nợ VND| của file nguồn và của phần bị cách ly (dư nợ âm tính theo
    trị tuyệt đối). Nguồn = Silver + cách ly khi không có dòng trùng bị bỏ."""
    r = results["loan_snapshots"]
    expr = TABLES["loan_snapshots"].control_total
    source, quarantined = r.control_totals(expr)
    in_silver = float(r.valid.agg(F.sum(F.abs(F.expr(expr)))).first()[0])
    assert quarantined > 0
    assert source == pytest.approx(in_silver + quarantined)


def test_control_total_breach_threshold():
    assert control_total_breach("loans", 1_000.0, 50.0, 5.0) is None  # đúng 5%: đạt
    assert control_total_breach("loans", 0.0, 0.0, 5.0) is None  # không có dư nợ
    msg = control_total_breach("loans", 1_000.0, 51.0, 5.0)
    assert msg is not None and "5.10% > 5.0%" in msg


def test_unknown_source_column_is_quarantined_and_stops(bronze):
    """Nguồn thêm / đổi tên cột -> Auto Loader đưa vào _rescued_data. Silver phải bắt được
    (quarantine + vượt ngưỡng 0%), không lặng lẽ bỏ cột."""
    t = next(n for n in ORDER if TABLES[n].fk is None)
    first = bronze[t].limit(1).withColumn("_rescued_data", F.lit('{"new_col": "x"}'))
    rest = bronze[t].subtract(bronze[t].limit(1))
    if "_rescued_data" not in rest.columns:
        rest = rest.withColumn("_rescued_data", F.lit(None).cast("string"))
    res = prepare_silver(rest.unionByName(first), TABLES[t])
    bad = res.quarantine.filter(F.array_contains("_failed_rules", "no_unknown_source_columns"))
    assert bad.count() == 1
    assert "_rescued_data" not in res.valid.columns
    s = dq_summary(res.checked, TABLES[t].dq_rules, t)
    assert any(
        b.startswith("no_unknown_source_columns") for b in breached_rules(s, TABLES[t].dq_rules)
    )


def test_bad_formats_become_null_not_errors(spark):
    df = spark.createDataFrame(
        [("1", "CN", "1990-01-31", AS_OF), ("2", "CN", "01/31/1990", AS_OF)],
        "customer_id string, cust_type string, dob string, _as_of_date string",
    ).withColumn("_as_of_date", F.to_date("_as_of_date"))
    for c in CUSTOMERS.cast:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    r = prepare_silver(df, CUSTOMERS)
    assert [x.customer_id for x in r.valid.collect()] == ["2"]
    q = r.quarantine.first()
    assert q.customer_id == "1" and q._failed_rules == ["dob_valid_format"]


def test_dup_key_count_ignores_null_keys(spark):
    df = spark.createDataFrame([("a",), ("a",), (None,), (None,), ("b",)], "k string")
    got = {(r.k, r._dup_key_count) for r in add_dup_key_count(df, ["k"]).collect()}
    assert got == {("a", 2), (None, 1), ("b", 1)}


def test_quarantine_records_shape(results):
    q = quarantine_records(results["loan_snapshots"].quarantine, "loans", "run-1")
    assert q.columns == [
        "run_id",
        "table_name",
        "failed_rules",
        "record_json",
        "_source_file",
        "quarantined_at",
    ]
    assert q.filter("record_json LIKE '%acctnbr%'").count() == q.count() > 0


def test_merge_condition():
    assert (
        merge_condition(["as_of_date", "acctnbr"])
        == "t.`as_of_date` = s.`as_of_date` AND t.`acctnbr` = s.`acctnbr`"
    )


def test_correction_file_replaces_earlier_delivery(spark):
    """File gửi lại cùng ngày thay thế file trước: giá trị sửa được dùng, dòng bị rút khỏi file
    sửa biến mất (không phải cả 2 bản cùng khóa bị quarantine vì trùng khóa)."""
    rows = [
        ("A1", "100", "loans.csv", "2026-11-03 06:00:00"),
        ("A2", "200", "loans.csv", "2026-11-03 06:00:00"),
        ("A1", "150", "loans_fix.csv", "2026-11-03 09:00:00"),
    ]
    df = (
        spark.createDataFrame(rows, "acct string, bal string, _source_file string, ts string")
        .withColumn("_load_ts", F.col("ts").cast("timestamp"))
        .drop("ts")
        .withColumn("_as_of_date", F.lit("2026-11-02").cast("date"))
    )
    kept, n = latest_delivery(df, "loan_snapshots")
    assert n == 2
    assert [(r.acct, r.bal) for r in kept.collect()] == [("A1", "150")]


def test_correction_replaces_only_its_file_group(spark):
    """Bảng nhiều file / ngày (9 nhóm KPI thẻ): file sửa nhóm 05 không xoá nhóm khác."""
    rows = [
        ("x", "/v/as_of_date=2026-11-02/01_member_eop_20261102.txt", "2026-11-03 06:00:00"),
        ("y", "/v/as_of_date=2026-11-02/05_balance_eop_20261102.txt", "2026-11-03 06:00:00"),
        ("z", "/v/as_of_date=2026-11-02/05_balance_eop_20261102_v2.txt", "2026-11-03 09:00:00"),
    ]
    df = (
        spark.createDataFrame(rows, "v string, _source_file string, ts string")
        .withColumn("_load_ts", F.col("ts").cast("timestamp"))
        .drop("ts")
    )
    kept, n = latest_delivery(df, "card_kpi_source")
    assert n == 1
    assert sorted(r.v for r in kept.collect()) == ["x", "z"]


def _ovd_bronze(spark, rows):
    cols = [
        "REPORT_DT",
        "PRDT_CODE",
        "PRODUCT_TYPE",
        "PRODUCT_GROUP",
        "PRODUCT_NAME",
        "MNG_BR",
        "SAL_BR",
        "DEL_GRP",
        "PORT_ACC",
        "OVD_ACC",
        "PORT_BAL",
        "OVD_BAL",
    ]
    return spark.createDataFrame(rows, ", ".join(f"{c} string" for c in cols))


def test_overdue_same_key_rows_kept_not_quarantined(spark):
    """File mẫu gốc: nhiều dòng cùng khóa nghiệp vụ nhưng khác số liệu -> giữ cả (Gold SUM)."""
    base = ["20261101", "", "Credit Card", "GOLD", "VISA_GOLD", "101", "101", "11-90"]
    res = prepare_silver(
        _ovd_bronze(spark, [base + ["3", "1", "300", "100"], base + ["2", "1", "200", "50"]]),
        TABLES["card_overdue_source"],
    )
    assert res.valid.count() == 2 and res.quarantine.count() == 0
    assert TABLES["card_overdue_source"].write_mode == "replace_day"


def test_overdue_dq_rules(spark):
    ok = ["20261101", "", "Credit Card", "GOLD", "VISA_GOLD", "101", "101"]
    rows = [
        ok + ["11-90", "-1", "0", "300", "100"],  # tài khoản âm -> FAIL
        ok + ["11-90", "1", "0", "-5", "0"],  # dư nợ âm -> FAIL
        ok + ["11-90", "1", "0", "abc", "0"],  # số sai định dạng -> FAIL
        ["2026-13-01"] + ok[1:] + ["11-90", "1", "0", "1", "0"],  # ngày sai -> FAIL
        ok[:5] + ["", "101", "11-90", "1", "0", "1", "0"],  # thiếu CN quản lý -> FAIL
        ok + ["31-90", "1", "0", "1", "0"],  # nhóm nợ lạ -> WARN (giữ)
        ok + ["1-10", "1", "2", "100", "200"],  # quá hạn > danh mục -> WARN (giữ)
    ]
    res = prepare_silver(_ovd_bronze(spark, rows), TABLES["card_overdue_source"])
    assert res.quarantine.count() == 5 and res.valid.count() == 2
    rules = {r for x in res.quarantine.select("_failed_rules").collect() for r in x._failed_rules}
    assert {
        "ovd_acc_not_negative",
        "ovd_balance_not_negative",
        "ovd_balance_numeric",
        "ovd_report_dt_valid",
        "ovd_key_not_null",
    } <= rules


def test_write_mode_is_validated():
    from lakehouse.transforms.silver_tables import SilverTable

    with pytest.raises(ValueError, match="write_mode"):
        SilverTable(name="x", key=["k"], cast={}, rules=[], write_mode="replace-day")


def test_dependency_levels_follow_foreign_keys():
    from lakehouse.pipelines.silver import dependency_levels

    levels = dependency_levels(ORDER, TABLES)
    assert sum(len(lv) for lv in levels) == len(ORDER)
    level_of = {n: i for i, lv in enumerate(levels) for n in lv}
    for name in ORDER:
        fk = TABLES[name].fk
        assert level_of[name] == (level_of[fk[1]] + 1 if fk else 0), name
    assert "core_transactions" in levels[2]  # transactions -> accounts -> customers


def test_dependency_levels_reject_parent_after_child():
    from lakehouse.pipelines.silver import dependency_levels

    with pytest.raises(ValueError, match="phải đứng trước"):
        dependency_levels(["core_accounts", "core_customers"], TABLES)
