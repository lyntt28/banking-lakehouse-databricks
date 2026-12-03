"""Governance: nội dung câu lệnh SQL + logic che cột / lọc dòng chạy trên Spark local."""

from datetime import date

import pytest

from lakehouse.admin import governance as gov
from lakehouse.admin.governance import (
    BRANCH_FILTERED,
    GROUPS,
    MASKS,
    PII_COLUMNS,
    branch_filter_body,
    mask_body,
    statements,
)

SQL = statements("bank_test")


def _eval(spark, expr: str, val, dtype: str):
    return (
        spark.sql(f"SELECT {expr} AS r FROM (SELECT CAST(? AS {dtype}) AS val)", args=[val])
        .first()
        .r
    )


@pytest.mark.parametrize(
    "kind,val,expected",
    [
        ("phone", "0912345678", "*******678"),
        ("id_no", "012345678901", "********8901"),
        ("email", "user12@example.com", "u***@example.com"),
        ("name", "NGUYEN VAN AN", "N*** V*** A***"),
        ("address", "12 DUONG SO 3", "***"),
        ("phone", None, None),
    ],
)
def test_mask_hides_pii_for_other_users(spark, kind, val, expected):
    assert _eval(spark, mask_body(kind, privileged="false"), val, MASKS[kind].dtype) == expected


def test_mask_dob_keeps_year_and_income_hidden(spark):
    assert _eval(spark, mask_body("dob", "false"), "1990-07-15", "DATE") == date(1990, 1, 1)
    assert _eval(spark, mask_body("income", "false"), "25000000", "DECIMAL(22,2)") is None


@pytest.mark.parametrize("kind", list(MASKS))
def test_privileged_users_see_raw_value(spark, kind):
    raw = {"DATE": "1990-07-15", "STRING": "0912345678"}.get(MASKS[kind].dtype, "123.45")
    if kind == "email":
        raw = "user12@example.com"
    masked = _eval(spark, mask_body(kind, "false"), raw, MASKS[kind].dtype)
    plain = _eval(spark, mask_body(kind, "true"), raw, MASKS[kind].dtype)
    assert str(plain) == raw and plain != masked


def test_branch_filter(spark):
    spark.createDataFrame(
        [("a@bank.vn", "101"), ("a@bank.vn", "102"), ("b@bank.vn", "1")],
        "user_email string, branchnbr string",
    ).createOrReplaceTempView("ub_map")

    def sees(user, branch, all_branches="false"):
        body = branch_filter_body(
            "x", all_branches=all_branches, user_expr=f"'{user}'", mapping="ub_map"
        )
        return spark.sql(f"SELECT {body} AS r FROM (SELECT '{branch}' AS branchnbr_val)").first().r

    assert sees("a@bank.vn", "101") and sees("a@bank.vn", "102")
    assert not sees("a@bank.vn", "1")
    assert not sees("nobody@bank.vn", "101")
    assert sees("nobody@bank.vn", "1", all_branches="true")


def test_every_pii_column_gets_mask_and_tag():
    for table, cols in PII_COLUMNS.items():
        for col, kind in cols.items():
            fn = MASKS[kind].function
            assert (
                f"ALTER TABLE bank_test.{table} ALTER COLUMN {col} SET MASK bank_test.ops.{fn}"
            ) in SQL
            assert (
                f"ALTER TABLE bank_test.{table} ALTER COLUMN {col} SET TAGS ('pii' = '{kind}')"
                in SQL
            )


def test_row_filter_on_branch_tables():
    for t in BRANCH_FILTERED:
        assert (
            f"ALTER TABLE bank_test.{t} SET ROW FILTER bank_test.ops.branch_filter ON (branchnbr)"
        ) in SQL


def test_least_privilege_grants():
    joined = "\n".join(SQL)
    assert "TO `branch_users`" in joined
    # branch_users chỉ đọc gold_serving, không đụng gold / silver / bronze / ops data
    bu = [s for s in SQL if s.endswith("TO `branch_users`") and "ON SCHEMA" in s]
    assert {s.split("ON SCHEMA ")[1].split(" ")[0] for s in bu} == {
        "bank_test.gold_serving",
        "bank_test.ops",
    }
    assert all("MODIFY" not in s for s in SQL if "risk_analysts" in s or "branch_users" in s)
    # nhóm đọc giới hạn không có SELECT cả schema gold (branch_users) / ops (cả hai)
    for g, schema in [
        ("branch_users", "gold"),
        ("branch_users", "gold_serving"),
        ("branch_users", "ops"),
        ("risk_analysts", "gold"),
        ("risk_analysts", "ops"),
    ]:
        assert not any(
            f"ON SCHEMA bank_test.{schema} TO `{g}`" in s and "SELECT" in s for s in SQL
        ), (g, schema)
    assert all(f"GRANT USE CATALOG ON CATALOG bank_test TO `{g}`" in SQL for g in GROUPS)


def test_functions_created_before_use():
    first_mask_use = next(i for i, s in enumerate(SQL) if "SET MASK" in s)
    last_fn = max(i for i, s in enumerate(SQL) if s.startswith("CREATE OR REPLACE FUNCTION"))
    assert last_fn < first_mask_use


def test_restricted_tables_never_granted_to_limited_groups():
    from lakehouse.admin.governance import RESTRICTED_TABLES

    for t in RESTRICTED_TABLES:
        assert not any(f"ON TABLE bank_test.{t} " in s + " " for s in SQL if "GRANT SELECT" in s)


def test_branch_users_only_get_row_filtered_or_dimension_tables():
    from lakehouse.admin.governance import BRANCH_FILTERED

    granted = {
        s.split("ON TABLE bank_test.")[1].split(" ")[0]
        for s in SQL
        if s.startswith("GRANT SELECT ON TABLE") and s.endswith("`branch_users`")
    }
    base = set(BRANCH_FILTERED) | {"gold.dim_date", "gold.dim_branch", "gold.dim_product"}
    # CHỈ view gold_serving.* của đúng các bảng đó (lọc dòng vẫn áp dụng qua bảng gốc)
    allowed = {t.replace("gold.", "gold_serving.", 1) for t in base}
    assert granted == allowed


def test_consumers_never_read_raw_gold_tables():
    """Bảng gold chứa batch chưa kích hoạt -> nhóm đọc chỉ được đọc gold_serving / view v_*."""
    from lakehouse.bi.dashboard_views import VIEWS

    views = {f"gold.{v[2]}" for v in VIEWS}
    for g in ("risk_analysts", "branch_users"):
        tables = {
            s.split("ON TABLE bank_test.")[1].split(" ")[0]
            for s in SQL
            if s.startswith("GRANT SELECT ON TABLE") and s.endswith(f"`{g}`")
        }
        raw_gold = {t for t in tables if t.startswith("gold.")} - views
        assert not raw_gold, (g, raw_gold)
    assert all(f"GRANT SELECT ON TABLE bank_test.{v} TO `risk_analysts`" in SQL for v in views)


def test_old_raw_gold_grants_are_revoked_after_grants():
    from lakehouse.admin.governance import BRANCH_FILTERED

    assert "REVOKE SELECT ON SCHEMA bank_test.gold FROM `risk_analysts`" in SQL
    for t in BRANCH_FILTERED:
        assert f"REVOKE SELECT ON TABLE bank_test.{t} FROM `branch_users`" in SQL
    last_grant = max(i for i, s in enumerate(SQL) if s.startswith("GRANT"))
    first_revoke = min(i for i, s in enumerate(SQL) if s.startswith("REVOKE"))
    assert last_grant < first_revoke


def test_table_grants_after_row_filters():
    last_filter = max(i for i, s in enumerate(SQL) if "SET ROW FILTER" in s)
    first_grant = min(i for i, s in enumerate(SQL) if s.startswith("GRANT SELECT ON TABLE"))
    assert last_filter < first_grant


# ---------------------------------------------------------------- thiếu account group
# Lỗi thật gặp trên workspace dev (run `targets_reload_and_views`, task governance): job chạy
# với dry_run=false trong khi account chưa có nhóm nào -> Unity Catalog ném ra stack trace 40
# dòng không nói được phải làm gì. Giữ nguyên văn ở đây: Databricks đổi câu chữ thì test đỏ,
# chứ không âm thầm quay lại hành vi cũ.
UC_PRINCIPAL_ERROR = (
    "[RequestId=400a6446-c6bc-406f-9b28-6690d6ce1475 "
    "ErrorClass=PRINCIPAL_DOES_NOT_EXIST.PRINCIPAL_DOES_NOT_EXIST] "
    "Could not find principal with name bank_admins. | | JVM stacktrace: | "
    "com.databricks.sql.managedcatalog.UnityCatalogServiceException"
)


class _FakeSpark:
    """Spark giả cho preflight: `groups` = None nghĩa là SHOW GROUPS không chạy được."""

    def __init__(self, groups=None, fail_sql=None):
        self.groups, self.fail_sql, self.ran = groups, fail_sql, []

    def sql(self, q):
        if q == "SHOW GROUPS":
            if self.groups is None:
                raise RuntimeError("[PARSE_SYNTAX_ERROR] SHOW GROUPS")
            return _FakeResult([{"name": g} for g in self.groups])
        if self.fail_sql:
            raise RuntimeError(self.fail_sql)
        self.ran.append(q)
        return _FakeResult([])


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


def test_missing_groups_keeps_declared_order():
    assert gov.missing_groups(gov.GROUPS) == []
    assert gov.missing_groups(["bank_admins", " data_engineers "]) == [
        "risk_analysts",
        "branch_users",
    ]
    assert gov.missing_groups([]) == list(gov.GROUPS)


def test_preflight_stops_before_applying_anything_when_a_group_is_missing():
    """Chặn TRƯỚC câu lệnh đầu tiên: statements() sinh hơn trăm câu, thiếu nhóm ở giữa mà chạy
    tới nơi thì catalog đã bị cấp quyền một nửa."""
    spark = _FakeSpark(groups=["bank_admins", "data_engineers"])
    with pytest.raises(gov.MissingAccountGroups) as err:
        gov.assert_account_groups(spark)
    assert "risk_analysts" in str(err.value)
    assert "dry_run=true" in str(err.value)
    assert spark.ran == []


def test_preflight_passes_when_every_group_exists():
    gov.assert_account_groups(_FakeSpark(groups=[*gov.GROUPS, "someone_else"]))


def test_preflight_does_not_block_when_groups_cannot_be_listed():
    """SHOW GROUPS không chạy được KHÁC với 'account không có nhóm nào' -> không chặn nhầm;
    run_statement vẫn bắt được nếu thực sự thiếu."""
    gov.assert_account_groups(_FakeSpark(groups=None))


def test_run_statement_translates_the_unity_catalog_principal_error():
    spark = _FakeSpark(groups=None, fail_sql=UC_PRINCIPAL_ERROR)
    with pytest.raises(gov.MissingAccountGroups) as err:
        gov.run_statement(spark, "GRANT USE CATALOG ON CATALOG bank_prod TO `bank_admins`")
    msg = str(err.value)
    assert "['bank_admins']" in msg  # tên nhóm tách ra sạch, không dính dấu chấm cuối câu
    assert "Account Console" in msg
    assert "GRANT USE CATALOG" in msg  # nói rõ chết ở câu lệnh nào


def test_run_statement_does_not_swallow_other_errors():
    spark = _FakeSpark(groups=None, fail_sql="TABLE_OR_VIEW_NOT_FOUND: gold.nope")
    with pytest.raises(RuntimeError, match="TABLE_OR_VIEW_NOT_FOUND"):
        gov.run_statement(spark, "GRANT SELECT ON TABLE bank_dev.gold.nope TO `risk_analysts`")


class _PositionalRow:
    """Dòng kết quả chỉ truy cập được theo vị trí (SHOW GROUPS đổi tên cột giữa các bản
    runtime) -> `_group_names` phải lùi về cột đầu thay vì coi như không đọc được."""

    def __init__(self, value):
        self._value = value

    def __getitem__(self, key):
        if key == 0:
            return self._value
        raise KeyError(key)


def test_group_names_falls_back_to_the_first_column():
    spark = _FakeSpark(groups=[])
    spark.sql = lambda q: _FakeResult([_PositionalRow(g) for g in gov.GROUPS])
    gov.assert_account_groups(spark)  # đọc được đủ nhóm -> không raise

    spark.sql = lambda q: _FakeResult([_PositionalRow("bank_admins")])
    with pytest.raises(gov.MissingAccountGroups, match="branch_users"):
        gov.assert_account_groups(spark)
