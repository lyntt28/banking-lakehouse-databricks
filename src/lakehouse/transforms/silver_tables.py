"""Cấu hình từng bảng Silver: ép kiểu, khóa, khóa ngoại, rule DQ, cách ghi (`TABLES`, `ORDER`).

Thêm / sửa bảng Silver: sửa ở đây. Các bước biến đổi dùng cấu hình này ở transforms/silver.py.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Literal, get_args

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse.transforms.banking import debt_group_col
from lakehouse.transforms.dq import Rule, critical

TECH_COLS = ["_source_file", "_as_of_date", "_load_ts", "_rescued_data"]


# ---------------------------------------------------------------- ép kiểu an toàn
def blank_to_null(c: str) -> Column:
    s = F.trim(F.col(c))
    return F.when(s == "", F.lit(None)).otherwise(s)


def to_date_safe(c: str, *fmts: str) -> Column:
    """Thử lần lượt các format, sai hết -> NULL (không lỗi dưới ANSI mode)."""
    tries = [F.expr(f"try_to_timestamp(`{c}`, '{f}')") for f in fmts]
    return F.coalesce(*tries).cast("date")


def to_ts_safe(c: str, *fmts: str) -> Column:
    return F.coalesce(*[F.expr(f"try_to_timestamp(`{c}`, '{f}')") for f in fmts])


def to_num(c: str, dtype: str = "decimal(22,2)") -> Column:
    return F.expr(f"try_cast(nullif(trim(`{c}`), '') AS {dtype})")


def not_blank(c: str) -> str:
    return f"_raw_{c} IS NOT NULL"


def parsed_if_present(c: str) -> str:
    """Rule: nếu nguồn có giá trị thì phải parse được (trống thì để rule khác xử lý)."""
    return f"_raw_{c} IS NULL OR {c} IS NOT NULL"


# ---------------------------------------------------------------- cấu hình từng bảng
# Cách ghi bảng Silver:
#   merge       - MERGE theo khóa (cập nhật + thêm mới)
#   append      - MERGE insert-only (fact bất biến: giao dịch)
#   scd2        - lịch sử Type 2 (core_customers)
#   replace_day - snapshot theo ngày: key[0] là cột ngày, ghi đè cả ngày -> dòng bị rút khỏi
#                 file sửa / bị quarantine ở lần sửa cũng mất khỏi Silver
WriteMode = Literal["merge", "append", "scd2", "replace_day"]


@dataclass(frozen=True)
class SilverTable:
    name: str  # tên bảng silver
    key: list[str]
    cast: dict[str, Callable[[], Column]]  # cột đích -> hàm tạo biểu thức
    rules: list[Rule]
    raw_cols: list[str] = field(default_factory=list)  # giữ _raw_<c> để viết rule
    fk: tuple[str, str] | None = None  # (cột, bảng tham chiếu) -> cột _fk_ok
    write_mode: WriteMode = "merge"
    optional: list[str] = field(default_factory=list)  # cột nguồn mới, file cũ có thể thiếu
    source: str = ""  # tên bảng bronze / thư mục landing (rỗng = name)
    # Cột tính thêm riêng của bảng (không có thì bỏ qua):
    # - derive_for_dq: thêm TRƯỚC khi chạy rule (cột phụ cho rule so sánh, bị bỏ ở bản valid)
    # - derive_output: thêm SAU DQ vào bản valid (cột nghiệp vụ ghi xuống Silver)
    derive_for_dq: Callable[[DataFrame], DataFrame] | None = None
    derive_output: Callable[[DataFrame], DataFrame] | None = None
    # Giữ cột `dq_warnings` (rule WARN bị vi phạm) ở bản Silver: dòng lỗi thuộc tính vẫn đi tiếp
    # nhưng có cờ để tra lại.
    keep_warnings: bool = False
    # Tổng kiểm soát (SQL, vd dư nợ): gate Silver dừng ngày nếu phần bị cách ly vượt
    # `max_fail_pct` % tổng của file nguồn. Đếm dòng không đủ: 1 khoản vay lớn có thể chiếm
    # 10% dư nợ dù chỉ là 1 dòng.
    control_total: str | None = None

    def __post_init__(self) -> None:
        if self.write_mode not in get_args(WriteMode):
            raise ValueError(
                f"{self.name}: write_mode {self.write_mode!r} không hợp lệ, "
                f"chọn một trong {get_args(WriteMode)}"
            )

    @property
    def bronze(self) -> str:
        return self.source or self.name

    @property
    def dq_rules(self) -> list[Rule]:
        """Rule của bảng + rule chung cho mọi bảng (schema nguồn đổi)."""
        return [*self.rules, SCHEMA_DRIFT]


# Auto Loader (rescue mode) đưa cột lạ / sai tên vào _rescued_data thay vì dừng stream. Không
# kiểm tra thì nguồn đổi schema (thêm / đổi tên cột) lọt qua Silver mà không ai biết -> dừng.
SCHEMA_DRIFT = critical("no_unknown_source_columns", "_rescued_data IS NULL")


D_MDY = "MM/dd/yyyy"


# Column chỉ tạo được khi đã có SparkSession, mà cấu hình bảng (TABLES) được dựng lúc import
# module. Nên `cast` lưu HÀM chưa gọi (partial): `_num("amount")` = "khi chạy, gọi
# to_num("amount")". `cast_columns` gọi từng hàm lúc xử lý.
def _str(c: str) -> Callable[[], Column]:
    return partial(blank_to_null, c)


def _date(c: str, *fmts: str) -> Callable[[], Column]:
    return partial(to_date_safe, c, *fmts)


def _ts(c: str, *fmts: str) -> Callable[[], Column]:
    return partial(to_ts_safe, c, *fmts)


def _num(c: str, dtype: str = "decimal(22,2)") -> Callable[[], Column]:
    return partial(to_num, c, dtype)


# ---- tham chiếu: chi nhánh, sản phẩm
# Chi nhánh, 1 dòng / branchnbr. MERGE theo khóa: file nào cũng là danh sách đầy đủ.
#   critical (0%, dừng ngày): branchnbr NULL / trùng khóa
BRANCHES = SilverTable(
    name="ref_branches",
    source="branches",
    key=["branchnbr"],
    cast={
        "branchnbr": _str("branchnbr"),
        "br_area": _str("br_area"),
        "br_name": _str("br_name"),
        "region": _str("region"),
        "province": _str("province"),
        "open_date": _date("open_date", D_MDY, "yyyy-MM-dd"),
    },
    rules=[
        critical("branchnbr_not_null", "branchnbr IS NOT NULL"),
        critical("branch_key_unique", "_dup_key_count = 1"),
    ],
)

# Sản phẩm vay + tiền gửi, 1 dòng / prodcode. product_family (LOAN / DEPOSIT) chia luồng Gold.
#   critical: prodcode NULL / trùng khóa ; WARN: product_family lạ
PRODUCTS = SilverTable(
    name="ref_products",
    source="products",
    key=["prodcode"],
    cast={
        "prodcode": _str("prodcode"),
        "product_name": _str("product_name"),
        "product_family": _str("product_family"),
        "mjacctcd": _str("mjacctcd"),
        "miacctcd": _str("miacctcd"),
        "product_group": _str("product_group"),
        "scope": _str("scope"),
        "term_months": _num("term_months", "int"),
    },
    rules=[
        critical("prodcode_not_null", "prodcode IS NOT NULL"),
        critical("product_key_unique", "_dup_key_count = 1"),
        Rule("product_family_known", "product_family IN ('LOAN', 'DEPOSIT')", "WARN"),
    ],
)

# ---- khách hàng
# Khách hàng, ghi Silver bằng SCD2 (common/scd2.py): giữ MỌI phiên bản, mỗi phiên bản có
# valid_from / valid_to / is_current. Chỉ cột trong CUSTOMER_TRACKED đổi mới sinh phiên bản mới
# (open_date, updated_at, nationality đổi thì không).
# Ví dụ: C1 đổi phone ngày 02/11 -> bản cũ valid_to = 01/11, bản mới valid_from = 02/11.
#   critical: trùng khóa ; FAIL: customer_id NULL, dob sai format ; WARN: số CMND/CCCD sai độ
#   dài, cá nhân (CN) dưới 18 tuổi
CUSTOMERS = SilverTable(
    name="core_customers",
    source="customers",
    key=["customer_id"],
    cast={
        "customer_id": _str("customer_id"),
        "cust_type": _str("cust_type"),
        "full_name": _str("full_name"),
        "id_no": _str("id_no"),
        "dob": _date("dob", D_MDY),
        "gender": _str("gender"),
        "phone": _str("phone"),
        "email": _str("email"),
        "address": _str("address"),
        "province": _str("province"),
        "branchnbr": _str("branchnbr"),
        "segment": _str("segment"),
        "monthly_income": _num("monthly_income"),
        "open_date": _date("open_date", D_MDY),
        "updated_at": _ts("updated_at", "yyyy-MM-dd HH:mm:ss"),
        "nationality": _str("nationality"),
    },
    raw_cols=["dob"],
    optional=["nationality"],
    rules=[
        # Bộ sinh dữ liệu (data_generator) CỐ TÌNH cài ~1% bản ghi lỗi khoá để demo quarantine ->
        # rule này dùng ngưỡng mặc định. Nguồn thật: đổi thành critical(...) (0%).
        Rule("customer_id_not_null", "customer_id IS NOT NULL"),
        critical("customer_key_unique", "_dup_key_count = 1"),
        Rule("dob_valid_format", parsed_if_present("dob")),
        Rule("id_no_length", "length(id_no) IN (9, 12)", "WARN"),  # CMND 9 / CCCD 12
        Rule(
            "individual_age_18", "cust_type <> 'CN' OR dob <= add_months(_as_of_date, -216)", "WARN"
        ),
    ],
    write_mode="scd2",
)
# Cột theo dõi lịch sử SCD2 (hash các cột này để phát hiện thay đổi)
CUSTOMER_TRACKED = [
    "cust_type",
    "full_name",
    "id_no",
    "dob",
    "gender",
    "phone",
    "email",
    "address",
    "province",
    "branchnbr",
    "segment",
    "monthly_income",
]

# Tài khoản (tiền gửi + vay), 1 dòng / account_id. Nguồn của mọi bảng Gold tiền gửi.
# Ghi Silver bằng MERGE theo account_id (cập nhật số dư / trạng thái mỗi ngày). Gold đọc snapshot
# đúng ngày bằng `_as_of_date` (pipelines/gold_steps.py: build_stage).
#   critical (0%, dừng ngày): account_id NULL / trùng khóa
#   FAIL (ngưỡng mặc định)  : khách hàng không tồn tại (khóa ngoại core_customers)
#   WARN (vẫn vào Silver)    : trạng thái lạ, số dư âm
ACCOUNTS = SilverTable(
    name="core_accounts",
    source="accounts",
    key=["account_id"],
    cast={
        "account_id": _str("account_id"),
        "customer_id": _str("customer_id"),
        "branchnbr": _str("branchnbr"),
        "product_type": _str("product_type"),
        "currencycd": _str("currencycd"),
        "status": _str("status"),
        "open_date": _date("open_date", D_MDY),
        "close_date": _date("close_date", D_MDY),
        "balance": _num("balance"),
        "int_rate": _num("int_rate", "decimal(9,5)"),
        "tenor_months": _num("tenor_months", "int"),
    },
    optional=["tenor_months"],
    fk=("customer_id", "core_customers"),
    rules=[
        critical("account_id_not_null", "account_id IS NOT NULL"),
        critical("account_key_unique", "_dup_key_count = 1"),
        Rule("customer_exists", "_fk_ok"),
        Rule("status_known", "status IN ('ACTIVE', 'CLOSED', 'DORMANT')", "WARN"),
        Rule("balance_not_negative", "balance >= 0", "WARN"),
    ],
)


def _with_debt_group_calc(df: DataFrame) -> DataFrame:
    """Nhóm nợ tính lại từ số ngày quá hạn, để rule WARN so với nhom_no của nguồn."""
    return df.withColumn("debt_group_calc", debt_group_col(F.col("songay_nqh")))


def _with_debt_group(df: DataFrame) -> DataFrame:
    """Silver ghi nhóm nợ tính lại từ DPD (nguồn có thể lệch) và cờ nợ xấu (nhóm 3-5)."""
    return df.withColumn("debt_group", debt_group_col(F.col("songay_nqh"))).withColumn(
        "is_npl", F.col("debt_group") >= 3
    )


# ---- vay
# Snapshot dư nợ, 1 dòng / khoản vay / ngày, ghi Silver bằng replace_day (file sửa thay cả ngày).
# Cột nguồn viết tắt tiếng Việt: ducuoi = dư cuối, ducuoiqd = dư cuối quy đổi VND, chovay = giải
# ngân, thuno = thu nợ gốc, thulai = thu lãi, songay_nqh = số ngày nợ quá hạn (DPD), nhom_no =
# nhóm nợ nguồn, datestart / datemat = ngày giải ngân / đáo hạn.
LOANS = SilverTable(
    name="loan_snapshots",
    source="loans",
    key=["as_of_date", "acctnbr"],  # snapshot dư nợ theo ngày
    write_mode="replace_day",
    cast={
        "as_of_date": _date("etl_dt", D_MDY),
        "branchnbr": _str("branchnbr"),
        "acctnbr": _str("acctnbr"),
        "customer_id": _str("customer_id"),
        "scope": _str("scope"),
        "mjacctcd": _str("mjacctcd"),
        "miacctcd": _str("miacctcd"),
        "prodcode": _str("prodcode"),
        "currencycd": _str("currencycd"),
        "int_rate": _num("int_rate", "decimal(9,5)"),
        "datestart": _date("datestart", f"{D_MDY} HH:mm:ss", D_MDY),
        "datemat": _date("datemat", f"{D_MDY} HH:mm:ss", D_MDY),
        "loan_dur": _num("loan_dur", "int"),
        "dudau": _num("dudau"),
        "chovay": _num("chovay"),
        "thuno": _num("thuno"),
        "thulai": _num("thulai"),
        "ducuoi": _num("ducuoi"),
        "ducuoiqd": _num("ducuoiqd"),
        "songay_nqh": _num("songay_nqh", "int"),
        "nhom_no": _num("nhom_no", "int"),
        "offnbr": _str("offnbr"),
        "ftp_rate": _num("ftp_rate", "decimal(9,5)"),
        "acctstatcd": _str("acctstatcd"),
        "nextdue": _date("nextdue", D_MDY),
    },
    raw_cols=["datestart", "ducuoi"],
    # Chỉ cách ly dòng mà dư nợ không tin được (thiếu / âm / sai ngày dữ liệu). Lỗi thuộc tính
    # khác (ngày giải ngân, nhom_no nguồn) KHÔNG làm sai dư nợ: dòng vẫn vào Silver kèm cờ
    # `dq_warnings`, nếu không dư nợ của khoản vay đó biến mất khỏi báo cáo nợ quá hạn / nợ xấu
    # mà gate Gold vẫn xanh (gate so Silver với Gold, cả hai đều thiếu). Nhóm nợ dùng cho báo cáo
    # tính lại từ DPD (`_with_debt_group`), không dùng nhom_no của nguồn. Xem ADR-026.
    rules=[
        critical("acctnbr_not_null", "acctnbr IS NOT NULL"),
        critical("loan_key_unique", "_dup_key_count = 1"),
        Rule("as_of_date_matches_file", "as_of_date = _as_of_date"),
        Rule("balance_not_null", not_blank("ducuoi")),
        Rule("balance_not_negative", "ducuoi >= 0"),
        Rule("datestart_valid_format", parsed_if_present("datestart"), "WARN"),
        Rule("start_before_maturity", "datestart <= datemat", "WARN"),
        Rule("debt_group_in_range", "nhom_no BETWEEN 1 AND 5", "WARN"),
        Rule("debt_group_matches_dpd", "nhom_no = debt_group_calc", "WARN"),
        Rule("int_rate_below_40pct", "int_rate <= 0.4", "WARN"),
    ],
    derive_for_dq=_with_debt_group_calc,
    derive_output=_with_debt_group,
    keep_warnings=True,
    control_total="coalesce(ducuoiqd, ducuoi)",  # = balance_vnd của loan_fact_daily
)

# ---- giao dịch tài khoản
# 1 dòng / giao dịch. append = MERGE chỉ thêm mới: giao dịch đã ghi không bao giờ sửa, gửi lại
# file cũng không nhân đôi (khớp txn_id thì bỏ qua). Khóa ngoại: account_id -> core_accounts.
#   critical: txn_id NULL ; FAIL: trùng txn_id, số tiền <= 0, TK không tồn tại, txn_ts sai
#   format ; WARN: txn_ts lệch value_date > 1 ngày, dr_cr khác D / C
TRANSACTIONS = SilverTable(
    name="core_transactions",
    source="transactions",
    key=["txn_id"],
    cast={
        "txn_id": _str("txn_id"),
        "account_id": _str("account_id"),
        "txn_ts": _ts("txn_ts", "yyyy-MM-dd HH:mm:ss"),
        "value_date": _date("value_date", "yyyy-MM-dd"),
        "amount": _num("amount"),
        "dr_cr": _str("dr_cr"),
        "currencycd": _str("currencycd"),
        "channel": _str("channel"),
        "txn_type": _str("txn_type"),
        "description": _str("description"),
        "teller_user": _str("teller_user"),
        "branchnbr": _str("branchnbr"),
    },
    raw_cols=["txn_ts"],
    fk=("account_id", "core_accounts"),
    rules=[
        critical("txn_id_not_null", "txn_id IS NOT NULL"),
        # Bộ sinh dữ liệu (data_generator) CỐ TÌNH cài ~1% bản ghi lỗi khoá để demo quarantine ->
        # rule này dùng ngưỡng mặc định. Nguồn thật: đổi thành critical(...) (0%).
        Rule("txn_key_unique", "_dup_key_count = 1"),
        Rule("amount_positive", "amount > 0"),
        Rule("account_exists", "_fk_ok"),
        Rule("txn_ts_valid_format", parsed_if_present("txn_ts")),
        Rule("txn_ts_near_value_date", "abs(datediff(to_date(txn_ts), value_date)) <= 1", "WARN"),
        Rule("dr_cr_known", "dr_cr IN ('D', 'C')", "WARN"),
    ],
    write_mode="append",
)

# ---- tham chiếu: tỷ giá, chỉ tiêu kế hoạch
# Tỷ giá quy đổi VND, 1 dòng / ngày / tiền tệ. Gold nhân balance x rate_to_vnd cùng ngày.
FX_RATES = SilverTable(
    name="ref_fx_rates",
    source="fx_rates",
    key=["rate_date", "currencycd"],
    cast={
        "rate_date": _date("rate_date", "yyyy-MM-dd"),
        "currencycd": _str("currencycd"),
        "rate_to_vnd": _num("rate_to_vnd", "decimal(18,4)"),
    },
    rules=[
        critical("fx_key_not_null", "rate_date IS NOT NULL AND currencycd IS NOT NULL"),
        critical("fx_key_unique", "_dup_key_count = 1"),
        Rule("fx_rate_positive", "rate_to_vnd > 0"),
    ],
)

# Chỉ tiêu kế hoạch, 1 dòng / chỉ tiêu / kỳ (MONTH / YEAR) / chi nhánh. Dashboard so thực tế
# với chỉ tiêu.
TARGETS = SilverTable(
    name="ref_targets",
    source="targets",
    key=["metric_code", "period_type", "period", "branchnbr"],
    cast={
        "metric_code": _str("metric_code"),
        "period_type": _str("period_type"),
        "period": _str("period"),
        "branchnbr": _str("branchnbr"),
        "target_value": _num("target_value", "decimal(22,2)"),
    },
    rules=[
        critical(
            "target_key_not_null",
            "metric_code IS NOT NULL AND period IS NOT NULL AND branchnbr IS NOT NULL",
        ),
        critical("target_key_unique", "_dup_key_count = 1"),
        Rule("period_type_known", "period_type IN ('MONTH', 'YEAR')"),
        Rule("target_not_negative", "target_value >= 0", "WARN"),
    ],
)

# ---- thẻ tín dụng
# ---- thẻ
# Thẻ, 1 dòng / card_no / ngày (snapshot cuối ngày; Gold dim_card lấy bản mới nhất).
#   cust_type           CN = cá nhân, TC = tổ chức
#   card_product / card_grade  loại thẻ / hạng thẻ
#   acquisition_channel kênh phát hành (file cũ không có -> optional, NULL)
#   critical (0%, dừng ngày): card_no NULL / trùng khóa
#   WARN (không chặn): trạng thái lạ (khác ACTIVE / CLOSED), hạn mức <= 0
CARDS = SilverTable(
    name="card_master",
    source="cards",
    key=["card_no"],
    cast={
        "card_no": _str("card_no"),
        "customer_id": _str("customer_id"),
        "cust_type": _str("cust_type"),
        "branchnbr": _str("branchnbr"),
        "card_product": _str("card_product"),
        "card_grade": _str("card_grade"),
        "credit_limit": _num("credit_limit"),
        "open_date": _date("open_date", "yyyy-MM-dd"),
        "status": _str("status"),
        "close_date": _date("close_date", "yyyy-MM-dd"),
        "snapshot_date": _date("snapshot_date", "yyyy-MM-dd"),
        "acquisition_channel": _str("acquisition_channel"),
    },
    optional=["acquisition_channel"],
    rules=[
        critical("card_no_not_null", "card_no IS NOT NULL"),
        critical("card_key_unique", "_dup_key_count = 1"),
        Rule("card_status_known", "status IN ('ACTIVE', 'CLOSED')", "WARN"),
        Rule("credit_limit_positive", "credit_limit > 0", "WARN"),
    ],
)

# Giao dịch thẻ, 1 dòng / txn_id. append = MERGE insert-only theo txn_id: giao dịch đã có
# không bị ghi đè khi file gửi lại.
#   txn_type  PURCHASE (mua hàng) / CASH_ADVANCE (rút tiền mặt) / INSTALLMENT (trả góp) / FLEXI
#   location  DOMESTIC / XBORDER (nước ngoài); channel POS (tại quầy) / ONLINE
#   mcc       mã ngành hàng của đơn vị chấp nhận thẻ (vd 5411 = siêu thị)
#   _fk_ok    card_no có trong card_master
CARD_TRANSACTIONS = SilverTable(
    name="card_transactions_hist",
    source="card_transactions",
    key=["txn_id"],
    cast={
        "txn_id": _str("txn_id"),
        "card_no": _str("card_no"),
        "txn_ts": _ts("txn_ts", "yyyy-MM-dd HH:mm:ss"),
        "amount": _num("amount"),
        "currencycd": _str("currencycd"),
        "txn_type": _str("txn_type"),
        "mcc": _str("mcc"),
        "merchant_name": _str("merchant_name"),
        "channel": _str("channel"),
        "location": _str("location"),
    },
    fk=("card_no", "card_master"),
    rules=[
        critical("card_txn_id_not_null", "txn_id IS NOT NULL"),
        # Bộ sinh dữ liệu (data_generator) CỐ TÌNH cài ~1% bản ghi lỗi khoá để demo quarantine ->
        # rule này dùng ngưỡng mặc định. Nguồn thật: đổi thành critical(...) (0%).
        Rule("card_txn_key_unique", "_dup_key_count = 1"),
        Rule("card_txn_amount_positive", "amount > 0"),
        Rule("card_exists", "_fk_ok"),
        Rule(
            "card_txn_type_known",
            "txn_type IN ('PURCHASE', 'CASH_ADVANCE', 'INSTALLMENT', 'FLEXI')",
            "WARN",
        ),
    ],
    write_mode="append",
)

# Sao kê thẻ cuối ngày, 1 dòng / (stnd_dt, card_no), chỉ thẻ ACTIVE.
#   outstanding_balance  dư nợ thẻ
#   revolving_balance    dư nợ quay vòng (phần chưa trả hết kỳ trước, chịu lãi)
#   min_payment_due      số tiền tối thiểu phải trả
#   dpd                  số ngày quá hạn (days past due), 0 = đúng hạn
CARD_STATEMENTS = SilverTable(
    name="card_statements_hist",
    source="card_statements",
    key=["stnd_dt", "card_no"],
    cast={
        "stnd_dt": _date("stnd_dt", "yyyy-MM-dd"),
        "card_no": _str("card_no"),
        "outstanding_balance": _num("outstanding_balance"),
        "revolving_balance": _num("revolving_balance"),
        "min_payment_due": _num("min_payment_due"),
        "dpd": _num("dpd", "int"),
        "credit_limit": _num("credit_limit"),
    },
    fk=("card_no", "card_master"),
    rules=[
        critical("statement_key_not_null", "stnd_dt IS NOT NULL AND card_no IS NOT NULL"),
        critical("statement_key_unique", "_dup_key_count = 1"),
        Rule("statement_card_exists", "_fk_ok"),
        Rule("statement_balance_not_negative", "outstanding_balance >= 0"),
        Rule("statement_limit_positive", "credit_limit > 0", "WARN"),
    ],
)


# ---- file tổng hợp của hệ thống nguồn (để đối soát với Gold)
# File KPI thẻ do hệ thống nguồn tự tính, 1 dòng / (ngày, mã chỉ tiêu). KHÔNG dùng để dựng
# Gold: chỉ để so với Gold (transforms/reconcile.py: reconcile_card_kpi).
def _kpi_metric_value() -> Column:
    """Metric_Value dạng chữ -> số: bỏ dấu phẩy nghìn và dấu %. Không đọc được -> NULL.
    Ví dụ "219,627" -> 219627 ; "56.78%" -> 56.78 (đơn vị %)."""
    return F.expr("try_cast(regexp_replace(trim(Metric_Value), '[,%]', '') AS decimal(24,4))")


def _kpi_is_rate() -> Column:
    """Chỉ tiêu dạng tỷ lệ % (giá trị kết thúc bằng %). Ví dụ "56.78%" -> true."""
    return F.trim(F.col("Metric_Value")).endswith("%")


CARD_KPI = SilverTable(
    name="card_kpi_source",
    source="card_kpi",
    key=["trx_date", "metric_code"],
    cast={
        "trx_date": _date("Trx_Date", "yyyy-MM-dd"),
        "metric_code": _str("Metric_Code"),
        "metric_value": _kpi_metric_value,
        "is_rate": _kpi_is_rate,
    },
    rules=[
        critical("kpi_key_not_null", "trx_date IS NOT NULL AND metric_code IS NOT NULL"),
        critical("kpi_key_unique", "_dup_key_count = 1"),
        Rule("kpi_value_numeric", "metric_value IS NOT NULL"),
    ],
)

# File tổng hợp tiền gửi do hệ thống nguồn tự tính (deposit_summary_YYYYMMDD.txt, tab). KHÔNG
# dùng để dựng Gold: chỉ để đối soát số dư Gold tính từ core_accounts
# (transforms/reconcile.py: deposit_reconciliation). Đơn vị: triệu VND.
# Grain: ngày x nhóm TK x tiền tệ x chi nhánh quản lý.
DEPOSIT_SUMMARY = SilverTable(
    name="dep_summary_source",
    source="deposit_summary",
    key=["stnd_dt", "account_group", "currencycd", "branchnbr"],
    cast={
        "stnd_dt": _date("STND_DT", "yyyyMMdd"),
        "account_group": _str("ACCOUNT_GROUP"),
        "group_class": _str("GROUP_CLASS"),
        "currencycd": _str("CURRENCY"),
        "branchnbr": _str("MANAGE_BRANCH"),
        "region": _str("REGION"),
        "balance_mil_vnd": _num("BAL", "decimal(22,2)"),
        "share_pct": _num("PORT", "decimal(9,2)"),
        "diff_d1_mil_vnd": _num("DIFF_T_T1", "decimal(22,4)"),
        "month_avg_bal_mil_vnd": _num("MON_AVG_BAL_T", "decimal(22,2)"),
    },
    rules=[
        critical("dep_sum_key_not_null", "stnd_dt IS NOT NULL AND account_group IS NOT NULL"),
        critical("dep_sum_key_unique", "_dup_key_count = 1"),
        Rule("dep_sum_balance_numeric", "balance_mil_vnd IS NOT NULL"),
    ],
)

# Grain nguồn CHƯA được data contract xác nhận là duy nhất: file mẫu gốc 2.000 dòng có 711 dòng
# trùng khóa nghiệp vụ dưới đây nhưng KHÔNG trùng hoàn toàn -> coi là dòng cộng dồn hợp lệ, Gold
# SUM theo grain. Vì vậy KHÔNG có rule trùng khóa (không tự bỏ / quarantine các dòng này) và
# ghi Silver theo replace_day (file sau cùng của ngày thay cả ngày; MERGE theo khóa sẽ lỗi khi
# 1 khóa có nhiều dòng). Gửi lại file / file sửa: latest_delivery; dòng trùng hoàn toàn: bỏ.
# Khi contract xác nhận grain duy nhất: thêm lại critical("ovd_key_unique", "_dup_key_count = 1").
# Cột của file:
#   mng_br / sal_br    chi nhánh quản lý / chi nhánh bán
#   del_grp            nhóm số ngày quá hạn (OVD_DEL_GROUPS)
#   port_acc, port_bal số TK / dư nợ trong danh mục; ovd_acc, ovd_bal số TK / dư nợ quá hạn
OVD_DEL_GROUPS = ("0", "1-10", "11-90", "91-180", "181-360", "361+")


def _branch_code(c: str) -> Callable[[], Column]:
    """Mã CN có thể xuất dạng số thực -> bỏ đuôi .0. Ví dụ "7911.0" -> "7911", "" -> NULL."""

    def cast_branch() -> Column:
        return F.regexp_replace(blank_to_null(c), r"\.0+$", "")

    return cast_branch


def _without_spaces(c: str) -> Callable[[], Column]:
    """Bỏ mọi khoảng trắng. Ví dụ nhóm nợ "1 - 10" -> "1-10"."""

    def cast_no_spaces() -> Column:
        return F.regexp_replace(blank_to_null(c), r"\s+", "")

    return cast_no_spaces


_OVD_DEL_GROUPS_SQL = ", ".join(f"'{g}'" for g in OVD_DEL_GROUPS)  # "'0', '1-10', ..."

CARD_OVERDUE = SilverTable(
    name="card_overdue_source",
    source="card_overdue",
    key=["report_dt", "product_group", "product_name", "mng_br", "sal_br", "del_grp"],
    write_mode="replace_day",
    cast={
        "report_dt": _date("REPORT_DT", "yyyyMMdd"),
        "prdt_code": _str("PRDT_CODE"),
        "product_type": _str("PRODUCT_TYPE"),
        "product_group": _str("PRODUCT_GROUP"),
        "product_name": _str("PRODUCT_NAME"),
        "mng_br": _branch_code("MNG_BR"),
        "sal_br": _branch_code("SAL_BR"),
        "del_grp": _without_spaces("DEL_GRP"),
        "port_acc": _num("PORT_ACC", "bigint"),
        "ovd_acc": _num("OVD_ACC", "bigint"),
        "port_bal": _num("PORT_BAL", "decimal(22,2)"),
        "ovd_bal": _num("OVD_BAL", "decimal(22,2)"),
    },
    rules=[
        Rule("ovd_report_dt_valid", "report_dt IS NOT NULL"),
        critical("ovd_key_not_null", "mng_br IS NOT NULL AND del_grp IS NOT NULL"),
        Rule("ovd_balance_numeric", "port_bal IS NOT NULL AND ovd_bal IS NOT NULL"),
        Rule("ovd_acc_numeric", "port_acc IS NOT NULL AND ovd_acc IS NOT NULL"),
        Rule("ovd_balance_not_negative", "port_bal >= 0 AND ovd_bal >= 0"),
        Rule("ovd_acc_not_negative", "port_acc >= 0 AND ovd_acc >= 0"),
        Rule("ovd_not_above_portfolio", "ovd_bal <= port_bal", "WARN"),
        Rule("ovd_acc_not_above_portfolio", "ovd_acc <= port_acc", "WARN"),
        # del_grp IN ('0', '1-10', '11-90', '91-180', '181-360', '361+')
        Rule("ovd_del_grp_known", f"del_grp IN ({_OVD_DEL_GROUPS_SQL})", "WARN"),
    ],
)

# ---- bảo hiểm
# Hợp đồng bảo hiểm bán qua ngân hàng (bancassurance), 1 dòng / policy_id. Dùng làm nhãn cho
# model bán chéo (transforms/ml_features.py: build_labels), không vào Gold báo cáo.
#   status          INFORCE (đang hiệu lực) / LAPSED (mất hiệu lực, ngừng đóng phí)
#   annual_premium  phí bảo hiểm / năm
#   sold_channel    kênh bán
#   _fk_ok          customer_id có trong core_customers
#   critical (0%, dừng ngày): policy_id NULL / trùng khóa
INSURANCE_POLICIES = SilverTable(
    name="ins_policies",
    source="insurance_policies",
    key=["policy_id"],
    cast={
        "policy_id": _str("policy_id"),
        "customer_id": _str("customer_id"),
        "product_code": _str("product_code"),
        "start_date": _date("start_date", "yyyy-MM-dd"),
        "annual_premium": _num("annual_premium"),
        "status": _str("status"),
        "sold_channel": _str("sold_channel"),
    },
    fk=("customer_id", "core_customers"),
    rules=[
        critical("policy_id_not_null", "policy_id IS NOT NULL"),
        critical("policy_key_unique", "_dup_key_count = 1"),
        Rule("policy_customer_exists", "_fk_ok"),
        Rule("policy_status_known", "status IN ('INFORCE', 'LAPSED')", "WARN"),
    ],
)

TABLES = {
    t.name: t
    for t in [
        BRANCHES,
        PRODUCTS,
        CUSTOMERS,
        ACCOUNTS,
        LOANS,
        TRANSACTIONS,
        FX_RATES,
        TARGETS,
        CARDS,
        CARD_TRANSACTIONS,
        CARD_STATEMENTS,
        CARD_KPI,
        DEPOSIT_SUMMARY,
        CARD_OVERDUE,
        INSURANCE_POLICIES,
    ]
}
# Thứ tự chạy: bảng tham chiếu trước (FK: accounts -> customers, transactions -> accounts,
# card_transactions / card_statements -> cards)
ORDER = [
    "ref_branches",
    "ref_products",
    "core_customers",
    "core_accounts",
    "loan_snapshots",
    "core_transactions",
    "ref_fx_rates",
    "ref_targets",
    "card_master",
    "card_transactions_hist",
    "card_statements_hist",
    "card_kpi_source",
    "dep_summary_source",
    "card_overdue_source",
    "ins_policies",
]
