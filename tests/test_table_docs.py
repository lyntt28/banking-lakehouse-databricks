"""Mô tả bảng / cột Unity Catalog (admin/table_docs.py) sinh từ docs/data_dictionary.md."""

from pathlib import Path

import pytest

from lakehouse.admin import table_docs as td

MD = (Path(__file__).resolve().parents[1] / "docs" / "data_dictionary.md").read_text(
    encoding="utf-8")


def test_every_published_gold_table_is_documented():
    """Thêm bảng Gold vào control/gold_tables.py mà quên data dictionary -> đỏ ở đây."""
    assert td.undocumented_gold_tables(MD) == []


def test_comments_cover_gold_views_silver_and_ops():
    c = td.table_comments(MD)
    assert c["gold.loan_fact_daily"].startswith("Grain: as_of_date × acctnbr. Ghi: snapshot/day.")
    assert c["gold_serving.loan_fact_daily"] == c["gold.loan_fact_daily"]
    assert "gold_serving.overdue_report_calendar" in c           # dòng "(view)" trong docs
    assert {"ops.recon_card_kpi", "ops.recon_deposit"} <= set(c)  # 1 ô liệt kê 2 bảng
    assert "Khoá: as_of_date, acctnbr. Ghi: replace_day." in c["silver.loan_snapshots"]
    assert all("`" not in v and "**" not in v for v in c.values())   # đã bỏ markdown


def test_column_comment_marks_pii():
    g = td.column_glossary(MD)
    assert td.column_comment("gold.loan_fact_daily", "dpd", g).startswith("Số ngày quá hạn")
    assert td.column_comment("gold.dim_customer", "phone", g).endswith(td.PII_NOTE)
    assert td.column_comment("gold.loan_fact_daily", "not_in_glossary", g) is None


def test_statements_only_for_differences_and_escaped():
    g = {"dpd": "Số ngày quá hạn"}
    current = td.CurrentDocs(False, "cũ", {"dpd": None, "x": None})
    sql = td.comment_statements("c.gold.t", "gold.t", "Bảng 'mới'", g, current)
    assert sql == ["COMMENT ON TABLE c.gold.t IS 'Bảng \\'mới\\''",
                   "ALTER TABLE c.gold.t ALTER COLUMN `dpd` COMMENT 'Số ngày quá hạn'"]
    same = td.CurrentDocs(False, "Bảng 'mới'", {"dpd": "Số ngày quá hạn"})
    assert td.comment_statements("c.gold.t", "gold.t", "Bảng 'mới'", g, same) == []


def test_missing_section_is_a_clear_error():
    with pytest.raises(ValueError, match="Cột dùng chung"):
        td.column_glossary("# không có mục nào")


def test_apply_on_spark_is_idempotent(spark):
    for s in ("gold", "gold_serving"):
        spark.sql(f"DROP SCHEMA IF EXISTS {s} CASCADE")
        spark.sql(f"CREATE SCHEMA {s}")
    try:
        spark.sql("CREATE TABLE gold.loan_fact_daily (as_of_date DATE, acctnbr STRING, dpd INT) "
                  "USING DELTA")
        spark.sql("CREATE VIEW gold_serving.loan_fact_daily AS SELECT * FROM gold.loan_fact_daily")
        first = td.apply(spark, "", MD)
        assert any(s.startswith("COMMENT ON TABLE gold.loan_fact_daily") for s in first)
        assert any(s.startswith("ALTER VIEW gold_serving.loan_fact_daily") for s in first)
        assert td.apply(spark, "", MD) == []                    # lần 2: không ghi gì
        cols = {c.name: c.description for c in spark.catalog.listColumns("gold.loan_fact_daily")}
        assert cols["dpd"].startswith("Số ngày quá hạn")
        assert spark.catalog.getTable("gold_serving.loan_fact_daily").description \
            == td.table_comments(MD)["gold_serving.loan_fact_daily"]
    finally:
        for s in ("gold", "gold_serving"):
            spark.sql(f"DROP SCHEMA IF EXISTS {s} CASCADE")
