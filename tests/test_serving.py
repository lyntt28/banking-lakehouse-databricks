"""Publish nguyên tử theo batch: người đọc (gold_serving) chỉ thấy batch đã kích hoạt, kể cả khi
nguồn gửi file sửa cho ngày ĐÃ publish (2 batch cùng as_of_date)."""

import pytest
from pyspark.sql import functions as F

from lakehouse.common.delta_io import list_tables
from lakehouse.control import serving as sv

D1, D2 = "2026-11-01", "2026-11-02"


def _activate(spark, day, batch, ts):
    (
        spark.createDataFrame(
            [(day, batch, ts, "{}")],
            "as_of_date string, run_id string, published_at string, checks string",
        )
        .select(
            F.col("as_of_date").cast("date"),
            "run_id",
            F.col("published_at").cast("timestamp"),
            "checks",
        )
        .write.format("delta")
        .mode("append")
        .saveAsTable("ops.published_batches")
    )


def _mart(spark, day, value):
    return spark.createDataFrame(
        [(day, "101", value)], "as_of_date string, branchnbr string, ovd double"
    ).withColumn("as_of_date", F.col("as_of_date").cast("date"))


def _serving(spark, table):
    return {(str(r.as_of_date), r.ovd) for r in spark.table(f"gold_serving.{table}").collect()}


@pytest.fixture
def clean(spark):
    for s in ("gold", "gold_serving", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {s} CASCADE")
        spark.sql(f"CREATE SCHEMA {s}")
    yield
    for s in ("gold", "gold_serving", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {s} CASCADE")


def test_new_batch_invisible_until_activated_then_old_cleaned(spark, clean):
    t = "loan_mart_overdue_daily"
    sv.write_batch(_mart(spark, D1, 10.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.create_serving_views(spark, "")
    assert _serving(spark, t) == {(D1, 10.0)}

    # file sửa cho D1 (đã publish): batch b2 ghi THÊM -> người đọc vẫn thấy b1
    sv.write_batch(_mart(spark, D1, 99.0), "", t, "b2", day_s=D1)
    assert _serving(spark, t) == {(D1, 10.0)}
    # mart luỹ kế dựng từ trạng thái "sau kích hoạt" thấy đúng b2
    assert {r.ovd for r in sv.candidate(spark, "", t, D1, "b2").collect()} == {99.0}

    _activate(spark, D1, "b2", "2026-11-01 09:00:00")  # 1 commit -> chuyển hẳn sang b2
    assert _serving(spark, t) == {(D1, 99.0)}
    sv.cleanup_superseded(spark, "", t, D1, "b2")
    # giữ b1 (batch đang dùng ngay trước) cho truy vấn đang chạy với con trỏ cũ
    assert {r.batch_id for r in spark.table(f"gold.{t}").collect()} == {"b1", "b2"}
    assert _serving(spark, t) == {(D1, 99.0)}
    # batch sửa tiếp theo (b3): b1 bị dọn, giữ b2 + b3
    sv.write_batch(_mart(spark, D1, 7.0), "", t, "b3", day_s=D1)
    _activate(spark, D1, "b3", "2026-11-01 11:00:00")
    sv.cleanup_superseded(spark, "", t, D1, "b3")
    assert {r.batch_id for r in spark.table(f"gold.{t}").collect()} == {"b2", "b3"}
    assert _serving(spark, t) == {(D1, 7.0)}


def test_daily_keeps_other_days_and_failed_batch_stays_hidden(spark, clean):
    t = "loan_mart_overdue_daily"
    sv.write_batch(_mart(spark, D1, 1.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.write_batch(_mart(spark, D2, 2.0), "", t, "b2", day_s=D2)  # D2 lỗi, chưa kích hoạt
    sv.create_serving_views(spark, "")
    assert _serving(spark, t) == {(D1, 1.0)}
    cand = {(str(r.as_of_date), r.ovd) for r in sv.candidate(spark, "", t, D2, "b3").collect()}
    assert cand == {(D1, 1.0)}  # b2 không lọt vào mart luỹ kế
    sv.write_batch(_mart(spark, D2, 3.0), "", t, "b3", day_s=D2)
    _activate(spark, D2, "b3", "2026-11-02 07:00:00")
    sv.cleanup_superseded(spark, "", t, D2, "b3")  # dọn luôn rác của b2
    assert _serving(spark, t) == {(D1, 1.0), (D2, 3.0)}
    assert spark.table(f"gold.{t}").filter("NOT _batch_marker").count() == 2


def test_valid_empty_batch_does_not_fall_back_to_old_batch(spark, clean):
    """Batch mới hợp lệ nhưng 0 dòng cho bảng này (vd: ngày không có thẻ quá hạn): người đọc
    phải thấy 0 dòng của batch mới, KHÔNG được lùi về số liệu của batch cũ."""
    t = "card_mart_overdue_daily"
    sv.write_batch(_mart(spark, D1, 10.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.create_serving_views(spark, "")
    assert _serving(spark, t) == {(D1, 10.0)}

    sv.write_batch(_mart(spark, D1, 0.0).limit(0), "", t, "b2", day_s=D1)  # 0 dòng
    _activate(spark, D1, "b2", "2026-11-01 09:00:00")
    assert _serving(spark, t) == set()
    assert sv.candidate(spark, "", t, D1, "b2").count() == 0


def test_valid_empty_snapshot_batch_does_not_fall_back(spark, clean):
    t = "dim_branch"
    schema = "branchnbr string, br_name string"
    sv.write_batch(spark.createDataFrame([("101", "A")], schema), "", t, "b1")
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.create_serving_views(spark, "")
    sv.write_batch(spark.createDataFrame([], schema), "", t, "b2")
    _activate(spark, D2, "b2", "2026-11-02 07:00:00")
    assert spark.table(f"gold_serving.{t}").count() == 0
    assert "_batch_marker" not in spark.table(f"gold_serving.{t}").columns


def test_daily_batch_requires_day_for_marker(spark, clean):
    with pytest.raises(ValueError):
        sv.write_batch(_mart(spark, D1, 1.0), "", "loan_mart_overdue_daily", "b1")


def test_snapshot_table_switches_whole_table(spark, clean):
    t = "dim_branch"
    df1 = spark.createDataFrame([("101", "A")], "branchnbr string, br_name string")
    df2 = spark.createDataFrame([("101", "A2"), ("102", "B")], "branchnbr string, br_name string")
    sv.write_batch(df1, "", t, "b1")
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.write_batch(df2, "", t, "b2")
    sv.create_serving_views(spark, "")
    assert spark.table(f"gold_serving.{t}").count() == 1
    assert "batch_id" not in spark.table(f"gold_serving.{t}").columns
    _activate(spark, D2, "b2", "2026-11-02 07:00:00")
    assert {r.br_name for r in spark.table(f"gold_serving.{t}").collect()} == {"A2", "B"}


def test_rebuilding_an_older_day_does_not_pull_a_snapshot_table_back(spark, clean):
    """ADR-026: Gold dựng lại được ngày CŨ -> lần publish mới nhất KHÔNG còn chắc là ngày dữ liệu
    mới nhất. Bảng snapshot (dim_*, cust_mart_360, ...) phải đọc batch của NGÀY lớn nhất, không
    phải `published_at` lớn nhất, nếu không dashboard lùi về trạng thái ngày cũ."""
    t = "dim_branch"
    schema = "branchnbr string, br_name string"
    sv.write_batch(spark.createDataFrame([("101", "A")], schema), "", t, "b1")
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.write_batch(spark.createDataFrame([("101", "A"), ("102", "B")], schema), "", t, "b2")
    _activate(spark, D2, "b2", "2026-11-02 07:00:00")
    sv.create_serving_views(spark, "")
    assert {r.branchnbr for r in spark.table(f"gold_serving.{t}").collect()} == {"101", "102"}

    # dựng lại D1 SAU khi D2 đã publish: publish mới nhất nhưng ngày dữ liệu cũ hơn
    sv.write_batch(spark.createDataFrame([("101", "A")], schema), "", t, "b3")
    _activate(spark, D1, "b3", "2026-11-03 07:00:00")
    assert {r.branchnbr for r in spark.table(f"gold_serving.{t}").collect()} == {"101", "102"}

    # và dọn batch không được xoá batch mà view đang đọc (b2)
    sv.cleanup_after_activation(spark, "", D1, "b3")
    assert {r.branchnbr for r in spark.table(f"gold_serving.{t}").collect()} == {"101", "102"}


def test_rebuilding_the_newest_day_does_switch_the_snapshot_table(spark, clean):
    """Mặt còn lại: dựng lại CHÍNH ngày mới nhất thì batch mới phải thắng (cùng ngày -> so
    `published_at`)."""
    t = "dim_branch"
    schema = "branchnbr string, br_name string"
    sv.write_batch(spark.createDataFrame([("101", "A")], schema), "", t, "b1")
    _activate(spark, D2, "b1", "2026-11-02 07:00:00")
    sv.write_batch(spark.createDataFrame([("101", "A2")], schema), "", t, "b2")
    _activate(spark, D2, "b2", "2026-11-02 09:00:00")
    sv.create_serving_views(spark, "")
    assert {r.br_name for r in spark.table(f"gold_serving.{t}").collect()} == {"A2"}


def test_upgrade_adds_batch_id_to_existing_table(spark, clean):
    t = "loan_mart_overdue_daily"
    _mart(spark, D1, 5.0).write.format("delta").saveAsTable(f"gold.{t}")  # bảng cũ
    _activate(spark, D1, "run-old", "2026-11-01 07:00:00")
    sv.ensure_batch_column(spark, "", t)
    sv.create_serving_views(spark, "")
    assert _serving(spark, t) == {(D1, 5.0)}


def test_concurrent_reader_sees_old_or_new_batch_never_mixed_or_empty(spark, clean):
    """Người đọc truy vấn liên tục trong lúc batch mới được ghi, kích hoạt rồi dọn batch cũ:
    mỗi lần đọc phải thấy TRỌN batch cũ hoặc TRỌN batch mới (không lẫn, không rỗng)."""
    import threading

    t = "loan_mart_overdue_daily"

    def mart(v):
        rows = [(D1, str(b), v) for b in range(101, 106)]  # 5 chi nhánh
        return spark.createDataFrame(
            rows, "as_of_date string, branchnbr string, ovd double"
        ).withColumn("as_of_date", F.col("as_of_date").cast("date"))

    sv.write_batch(mart(1.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", "2026-11-01 07:00:00")
    sv.create_serving_views(spark, "")

    seen, errors, stop = [], [], threading.Event()

    def reader():
        while not stop.is_set():
            try:
                r = spark.sql(
                    f"SELECT count(*) AS n, sum(ovd) AS s, "
                    f"count(DISTINCT ovd) AS k FROM gold_serving.{t}"
                ).first()
                seen.append((r.n, r.s, r.k))
            except Exception as e:  # noqa: BLE001
                errors.append(e)

    th = threading.Thread(target=reader)
    th.start()
    try:
        sv.write_batch(mart(2.0), "", t, "b2", day_s=D1)  # ghi THÊM, chưa kích hoạt
        _activate(spark, D1, "b2", "2026-11-01 09:00:00")  # 1 commit
        sv.cleanup_superseded(spark, "", t, D1, "b2")  # xoá batch cũ
        for _ in range(3):  # cho reader đọc thêm sau dọn
            spark.sql(f"SELECT count(*) FROM gold_serving.{t}").collect()
    finally:
        stop.set()
        th.join()

    assert not errors, errors
    assert len(seen) >= 2
    assert set(seen) <= {(5, 5.0, 1), (5, 10.0, 1)}, set(seen)  # trọn b1 hoặc trọn b2
    assert _serving(spark, t) == {(D1, 2.0)}


def test_view_sql_kinds():
    daily = sv.serving_view_body("c", "dep_mart_daily", ["as_of_date", "batch_id"])
    assert "max_by(p.run_id, p.published_at)" in daily
    # chỉ chọn batch có mặt trong snapshot bảng đang đọc (đọc đồng thời không ra rỗng)
    assert "SELECT DISTINCT as_of_date, batch_id FROM c.gold.dep_mart_daily" in daily
    sql = sv.serving_view_body("c", "core_fact_transaction", ["txn_id", "batch_id"])
    assert "IN (SELECT run_id FROM c.ops.published_batches)" in sql
    assert "`batch_id`" not in sql


def test_views_recreated_only_when_definition_changes(spark, clean):
    t = "dep_mart_daily"
    sv.write_batch(_mart(spark, D1, 1.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", f"{D1} 07:00:00")
    first = sv.create_serving_views(spark, "")
    assert t in first.present and t in first.changed
    again = sv.create_serving_views(spark, "")
    assert t in again.present and t not in again.changed  # cùng định nghĩa -> bỏ qua
    spark.sql(f"ALTER TABLE gold.{t} ADD COLUMNS (new_col STRING)")
    assert t in sv.create_serving_views(spark, "").changed  # cột mới -> tạo lại view
    assert "new_col" in spark.table(f"gold_serving.{t}").columns


def test_cleanup_after_activation_skips_daily_tables_without_stale_batches(spark, clean):
    t = "dep_mart_daily"
    sv.write_batch(_mart(spark, D1, 1.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", f"{D1} 07:00:00")
    cleaned = sv.cleanup_after_activation(spark, "", D1, "b1")
    assert t not in cleaned  # publish lần đầu: không DELETE
    sv.write_batch(_mart(spark, D1, 2.0), "", t, "b2", day_s=D1)
    _activate(spark, D1, "b2", f"{D1} 08:00:00")
    sv.write_batch(_mart(spark, D1, 3.0), "", t, "b3", day_s=D1)
    _activate(spark, D1, "b3", f"{D1} 09:00:00")
    assert t in sv.cleanup_after_activation(spark, "", D1, "b3")
    batches = {r[0] for r in spark.table(f"gold.{t}").select("batch_id").distinct().collect()}
    assert batches == {"b2", "b3"}  # giữ batch đang dùng + batch trước


def test_overdue_calendar_only_published_dates(spark, clean):
    """Lịch báo cáo: chỉ ngày có batch Overdue đã kích hoạt; batch lỗi / chưa kích hoạt vô hình;
    D-1 / M-1 / Y-1 là ngày thực tế, thiếu thì NULL."""
    t = "card_mart_overdue_daily"
    days = ["2025-12-31", "2026-10-31", "2026-11-01", "2026-11-02"]
    for i, d in enumerate(days):
        sv.write_batch(_mart(spark, d, 1.0), "", t, f"b{i}", day_s=d)
        _activate(spark, d, f"b{i}", f"{d} 07:00:00")
    sv.write_batch(_mart(spark, "2026-11-03", 1.0), "", t, "failed", day_s="2026-11-03")
    sv.create_serving_views(spark, "")
    cal = {
        str(r.report_date): r for r in spark.table(f"gold_serving.{sv.OVERDUE_CALENDAR}").collect()
    }
    assert sorted(cal) == days  # 2026-11-03 chưa kích hoạt -> không có
    r = cal["2026-11-02"]
    assert (str(r.previous_date), str(r.previous_month_date), str(r.previous_year_date)) == (
        "2026-11-01",
        "2026-10-31",
        "2025-12-31",
    )
    assert cal["2025-12-31"].previous_date is None
    assert cal["2026-10-31"].previous_month_date is None  # không có data tháng 9 -> NULL
    assert cal["2026-11-02"].is_month_last and not cal["2026-11-01"].is_month_last


def test_views_to_refresh_rules():
    body = "SELECT 1"
    h = sv._sql_hash(body)
    assert sv.views_to_refresh({"v": body}, {"v"}, {"v": h}) == []  # không đổi
    assert sv.views_to_refresh({"v": body}, set(), {"v": h}) == ["v"]  # view bị xoá
    assert sv.views_to_refresh({"v": body}, {"v"}, {"v": "khac"}) == ["v"]  # định nghĩa đổi
    assert sv.views_to_refresh({"v": body}, {"v"}, {}) == ["v"]  # chưa có hash


def test_dropped_view_is_recreated(spark, clean):
    t = "dep_mart_daily"
    sv.write_batch(_mart(spark, D1, 1.0), "", t, "b1", day_s=D1)
    _activate(spark, D1, "b1", f"{D1} 07:00:00")
    sv.create_serving_views(spark, "")
    spark.sql(f"DROP VIEW gold_serving.{t}")
    assert t in sv.create_serving_views(spark, "").changed
    assert spark.table(f"gold_serving.{t}").count() == 1


def test_session_temp_view_is_not_a_gold_table(spark, clean):
    """Temp view trùng tên bảng Gold (vd. test khác đăng ký `dim_branch`) không được coi là
    bảng trong schema gold: DeltaCatalog trả temp view với isTemporary=False, namespace rỗng."""
    spark.range(1).createOrReplaceTempView("dim_branch")
    try:
        assert "dim_branch" not in list_tables(spark, "gold")
        assert "dim_branch" not in sv.create_serving_views(spark, "").present
    finally:
        spark.catalog.dropTempView("dim_branch")
