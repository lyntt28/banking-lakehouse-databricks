"""Unity Catalog governance as code: nhóm quyền, GRANT, che cột PII, lọc dòng theo chi nhánh.

Mọi thứ sinh ra dưới dạng câu SQL (idempotent) -> notebook src/00_setup/03_governance.py chạy;
unit test kiểm tra nội dung câu lệnh và logic che/lọc (chạy biểu thức trên Spark local).

Nhóm (tạo ở Account Console / SCIM, code chỉ GRANT):
    bank_admins       toàn quyền catalog
    data_engineers    đọc/ghi bronze, silver, gold, ops; thấy PII
    risk_analysts     đọc silver, gold_serving + view dashboard gold.v_*; PII bị che; thấy mọi
                      chi nhánh; ở ops chỉ đọc bảng kết quả DQ / đối soát / batch (KHÔNG đọc
                      dq_quarantine - record_json chứa PII gốc chưa che)
    branch_users      chỉ đọc view gold_serving của bảng CÓ row filter chi nhánh + dim không
                      nhạy cảm (cấp theo view, không cấp SELECT cả schema)

Người đọc KHÔNG đọc bảng `gold` trực tiếp: bảng gold chứa cả dòng của batch đang ghi / batch cũ
chưa dọn (lakehouse/control/serving.py). Chỉ view gold_serving lọc đúng batch đã kích hoạt.
View Unity Catalog chạy bằng quyền chủ view, còn row filter / column mask trên bảng gốc vẫn tính
theo người đang truy vấn -> lọc chi nhánh + che PII vẫn áp dụng khi đọc qua view.

Least privilege: SELECT cấp theo BẢNG ở TABLE_GRANTS, schema chỉ cấp USE SCHEMA cho nhóm
đọc giới hạn. Bảng mới thêm vào gold/ops mặc định KHÔNG lộ cho branch_users / risk_analysts.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from lakehouse.bi.dashboard_views import VIEWS

GROUPS = ["bank_admins", "data_engineers", "risk_analysts", "branch_users"]
PII_READERS = ["bank_admins", "data_engineers"]  # thấy dữ liệu gốc
ALL_BRANCHES = ["bank_admins", "data_engineers", "risk_analysts"]

# schema -> {group: [privileges]}
SCHEMA_GRANTS: dict[str, dict[str, list[str]]] = {
    "landing": {"data_engineers": ["USE SCHEMA", "READ VOLUME", "WRITE VOLUME"]},
    "bronze": {"data_engineers": ["USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE"]},
    "silver": {
        "data_engineers": ["USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE"],
        "risk_analysts": ["USE SCHEMA", "SELECT"],
    },
    # risk_analysts: chỉ USE SCHEMA để đọc view dashboard gold.v_* (cấp theo view bên dưới)
    "gold": {
        "data_engineers": ["USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE"],
        "risk_analysts": ["USE SCHEMA"],
    },
    # view batch đang dùng (lakehouse.control.serving): dashboard / người đọc chỉ đọc ở đây
    "gold_serving": {
        "data_engineers": ["USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE"],
        "risk_analysts": ["USE SCHEMA", "SELECT"],
        "branch_users": ["USE SCHEMA"],
    },
    "silver_stage": {"data_engineers": ["USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE"]},
    "gold_stage": {"data_engineers": ["USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE"]},
    "ops": {
        "data_engineers": [
            "USE SCHEMA",
            "SELECT",
            "MODIFY",
            "CREATE TABLE",
            "READ VOLUME",
            "WRITE VOLUME",
        ],
        "risk_analysts": ["USE SCHEMA"],
    },
}

# bảng nhạy cảm: không nhóm đọc giới hạn nào được cấp (kiểm tra bằng test)
RESTRICTED_TABLES = ["ops.dq_quarantine", "ops.user_branch"]

# bảng gold có cột branchnbr -> lọc dòng theo chi nhánh cho branch_users
BRANCH_FILTERED = [
    "gold.loan_fact_daily",
    "gold.core_fact_transaction",
    "gold.dim_customer",
    "gold.loan_mart_overdue_daily",
    "gold.dep_mart_daily",
    "gold.cust_mart_360",
    "gold.card_mart_kpi_daily",
    "gold.fact_deposit_daily",
    "gold.fact_card_daily",
    "gold.fact_card_transaction",
    "gold.dim_card",
]

# group -> bảng được SELECT (cấp theo bảng)
TABLE_GRANTS: dict[str, list[str]] = {
    "risk_analysts": [
        "ops.dq_results",
        "ops.recon_card_kpi",
        "ops.recon_deposit",
        "ops.pipeline_runs",
        "ops.published_batches",
        "ops.task_runs",
        "ops.file_manifest",
    ],
    "branch_users": [
        t.replace("gold.", "gold_serving.", 1)
        for t in BRANCH_FILTERED + ["gold.dim_date", "gold.dim_branch", "gold.dim_product"]
    ],
}
# view dashboard (lakehouse.bi.dashboard_views) nằm ở schema gold nhưng đọc gold_serving
TABLE_GRANTS["risk_analysts"] += [f"gold.{name}" for _, _, name, _, _ in VIEWS]

# Quyền bản cũ từng cấp (đọc thẳng bảng gold): thu hồi để chạy lại governance là sạch.
# REVOKE quyền chưa từng cấp là no-op.
SCHEMA_REVOKES: dict[str, dict[str, list[str]]] = {
    "gold": {"risk_analysts": ["SELECT"]},
}
TABLE_REVOKES: dict[str, list[str]] = {
    "branch_users": BRANCH_FILTERED + ["gold.dim_date", "gold.dim_branch", "gold.dim_product"],
}


@dataclass(frozen=True)
class Mask:
    function: str  # tên hàm trong schema ops
    dtype: str  # kiểu dữ liệu của cột
    masked: str  # biểu thức SQL trên tham số `val` cho người KHÔNG được xem PII


MASKS = {
    # 0912345678 -> *******678
    "phone": Mask(
        "mask_phone",
        "STRING",
        "CASE WHEN val IS NULL THEN NULL "
        "ELSE concat(repeat('*', greatest(length(val) - 3, 0)), right(val, 3)) END",
    ),
    # 012345678901 -> ********8901
    "id_no": Mask(
        "mask_id_no",
        "STRING",
        "CASE WHEN val IS NULL THEN NULL "
        "ELSE concat(repeat('*', greatest(length(val) - 4, 0)), right(val, 4)) END",
    ),
    # user123@example.com -> u***@example.com
    "email": Mask(
        "mask_email",
        "STRING",
        "CASE WHEN val IS NULL OR instr(val, '@') = 0 THEN val "
        "ELSE concat(left(val, 1), '***', substr(val, instr(val, '@'))) END",
    ),
    # NGUYEN VAN AN -> N*** V*** A***
    "name": Mask(
        "mask_name",
        "STRING",
        "CASE WHEN val IS NULL THEN NULL ELSE array_join(transform(split(val, ' '), "
        "w -> concat(left(w, 1), '***')), ' ') END",
    ),
    "address": Mask("mask_address", "STRING", "CASE WHEN val IS NULL THEN NULL ELSE '***' END"),
    # ngày sinh -> chỉ giữ năm (01/01/yyyy), đủ cho phân tích theo tuổi
    "dob": Mask(
        "mask_dob", "DATE", "CASE WHEN val IS NULL THEN NULL ELSE make_date(year(val), 1, 1) END"
    ),
    "income": Mask("mask_income", "DECIMAL(22,2)", "CAST(NULL AS DECIMAL(22,2))"),
}

# bảng -> {cột: loại mask}
PII_COLUMNS: dict[str, dict[str, str]] = {
    "silver.core_customers": {
        "full_name": "name",
        "id_no": "id_no",
        "phone": "phone",
        "email": "email",
        "address": "address",
        "dob": "dob",
        "monthly_income": "income",
    },
    "gold.dim_customer": {
        "full_name": "name",
        "id_no": "id_no",
        "phone": "phone",
        "email": "email",
        "address": "address",
        "dob": "dob",
        "monthly_income": "income",
    },
    "gold.cust_mart_360": {"full_name": "name", "monthly_income": "income"},
}


def _members(groups: list[str]) -> str:
    return " OR ".join(f"is_account_group_member('{g}')" for g in groups)


def is_privileged_expr() -> str:
    return _members(PII_READERS)


def mask_body(kind: str, privileged: str | None = None) -> str:
    """Thân hàm che: người có quyền thấy `val`, người khác thấy bản che."""
    m = MASKS[kind]
    return f"CASE WHEN {privileged or is_privileged_expr()} THEN val ELSE {m.masked} END"


def mask_function_sql(catalog: str, kind: str) -> str:
    m = MASKS[kind]
    return (
        f"CREATE OR REPLACE FUNCTION {catalog}.ops.{m.function}(val {m.dtype}) "
        f"RETURNS {m.dtype} RETURN {mask_body(kind)}"
    )


def branch_filter_body(
    catalog: str,
    all_branches: str | None = None,
    user_expr: str = "current_user()",
    mapping: str | None = None,
) -> str:
    """TRUE nếu người dùng xem được mọi chi nhánh, hoặc chi nhánh được gán trong ops.user_branch.
    `all_branches` / `user_expr` / `mapping` chỉ đổi khi test (Spark local không có UC)."""
    table = mapping or f"{catalog}.ops.user_branch"
    return (
        f"{all_branches or _members(ALL_BRANCHES)} OR EXISTS (SELECT 1 FROM "
        f"{table} ub WHERE ub.user_email = {user_expr} "
        f"AND ub.branchnbr = branchnbr_val)"
    )


def _access_statements(catalog: str) -> list[str]:
    """Quyền vào catalog / schema theo nhóm."""
    out = [f"GRANT USE CATALOG ON CATALOG {catalog} TO `{g}`" for g in GROUPS]
    out.append(f"GRANT ALL PRIVILEGES ON CATALOG {catalog} TO `bank_admins`")
    out += [
        f"GRANT {', '.join(privs)} ON SCHEMA {catalog}.{schema} TO `{group}`"
        for schema, grants in SCHEMA_GRANTS.items()
        for group, privs in grants.items()
    ]
    return out


def _function_statements(catalog: str) -> list[str]:
    """Bảng user -> chi nhánh, hàm che cột, hàm lọc dòng + quyền EXECUTE."""
    # bảng ánh xạ người dùng -> chi nhánh (do admin cập nhật)
    out = [
        f"CREATE TABLE IF NOT EXISTS {catalog}.ops.user_branch "
        "(user_email STRING NOT NULL, branchnbr STRING NOT NULL)"
    ]
    out += [mask_function_sql(catalog, k) for k in MASKS]
    out.append(
        f"CREATE OR REPLACE FUNCTION {catalog}.ops.branch_filter(branchnbr_val STRING) "
        f"RETURNS BOOLEAN RETURN {branch_filter_body(catalog)}"
    )
    # người dùng cuối cần EXECUTE để hàm chạy trong ngữ cảnh của họ
    out += [f"GRANT EXECUTE ON SCHEMA {catalog}.ops TO `{g}`" for g in GROUPS]
    return out


def _protection_statements(catalog: str) -> list[str]:
    """Gắn mask + tag PII cho cột, row filter chi nhánh cho bảng."""
    out = []
    for table, cols in PII_COLUMNS.items():
        for col, kind in cols.items():
            out.append(
                f"ALTER TABLE {catalog}.{table} ALTER COLUMN {col} "
                f"SET MASK {catalog}.ops.{MASKS[kind].function}"
            )
            out.append(
                f"ALTER TABLE {catalog}.{table} ALTER COLUMN {col} SET TAGS ('pii' = '{kind}')"
            )
    out += [
        f"ALTER TABLE {catalog}.{table} SET ROW FILTER {catalog}.ops.branch_filter ON (branchnbr)"
        for table in BRANCH_FILTERED
    ]
    return out


def _table_grant_statements(catalog: str) -> list[str]:
    """SELECT theo bảng + thu hồi quyền thừa."""
    out = [
        f"GRANT SELECT ON TABLE {catalog}.{table} TO `{group}`"
        for group, tables in TABLE_GRANTS.items()
        for table in tables
    ]
    out += [
        f"REVOKE {', '.join(privs)} ON SCHEMA {catalog}.{schema} FROM `{group}`"
        for schema, revokes in SCHEMA_REVOKES.items()
        for group, privs in revokes.items()
    ]
    out += [
        f"REVOKE SELECT ON TABLE {catalog}.{table} FROM `{group}`"
        for group, tables in TABLE_REVOKES.items()
        for table in tables
    ]
    return out


def statements(catalog: str) -> list[str]:
    """Toàn bộ câu lệnh governance theo thứ tự chạy. Chạy lại an toàn.
    SELECT theo bảng cấp SAU khi mask / row filter đã gắn -> không có khoảnh khắc lộ dữ liệu."""
    return (
        _access_statements(catalog)
        + _function_statements(catalog)
        + _protection_statements(catalog)
        + _table_grant_statements(catalog)
    )


def target_tables() -> set[str]:
    """Bảng mà governance cần tồn tại trước khi chạy (để notebook bỏ qua bảng chưa có)."""
    return set(PII_COLUMNS) | set(BRANCH_FILTERED) | {t for ts in TABLE_GRANTS.values() for t in ts}


class MissingAccountGroups(RuntimeError):
    """Nhóm account mà governance cần chưa tồn tại."""


# Unity Catalog báo thiếu principal bằng các chuỗi này (ErrorClass + câu chữ).
_PRINCIPAL_MISSING = ("PRINCIPAL_DOES_NOT_EXIST", "Could not find principal")


def missing_groups(existing) -> list[str]:
    """Nhóm trong GROUPS mà account chưa có, giữ thứ tự GROUPS. Thuần Python -> test được."""
    have = {str(g).strip() for g in existing}
    return [g for g in GROUPS if g not in have]


def groups_error(missing: list[str]) -> str:
    """Thông báo nói rõ phải làm gì, thay cho stack trace Unity Catalog."""
    return (
        f"Governance không chạy được: account thiếu nhóm {missing}. "
        f"Tạo đủ {len(GROUPS)} nhóm {GROUPS} ở Account Console / SCIM rồi chạy lại (ADR-008), "
        "hoặc chạy task governance với dry_run=true để chỉ in SQL. Free Edition không tạo được "
        "account group nên luôn dùng dry_run=true."
    )


def _group_names(spark) -> list[str] | None:
    """Tên nhóm account mà workspace nhìn thấy.

    None = KHÔNG hỏi được (môi trường không hỗ trợ `SHOW GROUPS`, thiếu quyền, Spark local),
    khác hẳn với "account không có nhóm nào" -> không chặn nhầm, để `run_statement` bắt sau.
    """
    try:
        rows = spark.sql("SHOW GROUPS").collect()
    except Exception:  # noqa: BLE001 - không hỏi được thì bỏ qua preflight, không chặn
        return None
    names = []
    for r in rows:
        try:
            names.append(r["name"])
        except Exception:  # noqa: BLE001 - schema khác -> lấy cột đầu
            names.append(r[0])
    return names


def assert_account_groups(spark) -> None:
    """Preflight TRƯỚC khi áp dụng governance thật.

    Vì sao phải chặn trước: `statements()` sinh hơn trăm câu lệnh; nhóm thiếu nằm ở giữa thì
    job đã cấp quyền một nửa rồi mới chết, để lại catalog ở trạng thái nửa vời.
    """
    names = _group_names(spark)
    if names is None:
        return
    if missing := missing_groups(names):
        raise MissingAccountGroups(groups_error(missing))


def run_statement(spark, sql: str) -> None:
    """Chạy 1 câu lệnh governance, dịch lỗi thiếu principal của UC thành thông báo dùng được."""
    try:
        spark.sql(sql)
    except Exception as e:
        if not any(k in str(e) for k in _PRINCIPAL_MISSING):
            raise
        # UC viết: Could not find principal with name bank_admins.  -> bỏ dấu câu cuối
        found = re.search(r"principal with name ([^\s'\"]+)", str(e))
        missing = [found.group(1).rstrip(".,;")] if found else list(GROUPS)
        raise MissingAccountGroups(f"{groups_error(missing)} Câu lệnh: {sql}") from e


def assert_pipeline_identity(spark, catalog: str) -> None:
    """Job ghi dữ liệu phải chạy bằng identity thấy PII và mọi chi nhánh.

    Nếu governance đã bật (có ops.user_branch) mà identity không thuộc PII_READERS thì:
    SCD2 sẽ băm giá trị ĐÃ CHE (mọi KH đều 'thay đổi'), Gold đọc bảng bị lọc dòng -> sai số.
    Dừng ngay thay vì ghi dữ liệu sai.
    """
    if not spark.catalog.tableExists(f"{catalog}.ops.user_branch"):
        return
    ok = spark.sql(f"SELECT {is_privileged_expr()} AS ok").first()["ok"]
    if not ok:
        raise PermissionError(
            "Governance đang bật: job phải chạy bằng service principal / user thuộc nhóm "
            f"{' hoặc '.join(PII_READERS)} (run_as trong databricks.yml)."
        )
