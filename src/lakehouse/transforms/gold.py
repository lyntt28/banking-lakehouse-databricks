"""Gold: star schema (Kimball) + mart cho dashboard, tính từ bảng Silver.

Dimension (conformed - mọi fact / mart dùng chung, xem docs/star_schema.md)
    dim_date        1 dòng / ngày (date_key = yyyyMMdd)
    dim_branch      chi nhánh (role-playing: CN quản lý / CN bán ở Overdue)
    dim_product     sản phẩm vay / tiền gửi
    dim_customer    lịch sử SCD2 từ silver.core_customers, khóa thay thế customer_sk
    dim_card        thẻ (sản phẩm, hạng, loại KH, kênh phát hành, ngày mở / đóng) - SCD1
Fact
    loan_fact_daily        periodic snapshot dư nợ (grain: as_of_date, acctnbr)
    core_fact_transaction  transaction giao dịch tài khoản (grain: txn_id)
    fact_deposit_daily     periodic snapshot tài khoản tiền gửi (grain: as_of_date, account_id)
    fact_card_daily        periodic snapshot thẻ + sao kê (grain: as_of_date, card_no)
    fact_card_transaction  transaction giao dịch thẻ (grain: txn_id)
    card_mart_overdue_daily  aggregate fact theo grain file nguồn Overdue (gold_cards)
Mart (mỗi visual = 1 SELECT đơn giản, xem docs/gold_dashboards.md)
    loan_mart_overdue_daily     dư nợ / nợ quá hạn theo ngày x chi nhánh x sản phẩm x nhóm nợ
    loan_mart_npl_daily              tỷ lệ nợ xấu toàn hàng, kèm so sánh D-1 / M-1 / Y-1
    dep_mart_daily          số dư tiền gửi theo ngày x chi nhánh x sản phẩm x tiền tệ
    cust_mart_360           1 dòng / khách hàng hiện hành: vay, tiền gửi, giao dịch

Hàm ở đây thuần Spark (test local); notebook src/03_gold ghi ra Delta.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def date_key(c) -> F.Column:
    """Ngày -> số nguyên yyyyMMdd, khóa nối dim_date. Ví dụ: 2026-11-03 -> 20261103."""
    return F.date_format(c, "yyyyMMdd").cast("int")


# ---------------------------------------------------------------- dimension
def build_dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    """Lịch: 1 dòng / ngày từ `start` tới `end` (cả 2 đầu). Khóa: date_key.

    sequence(start, end) tạo 1 mảng mọi ngày, explode() trải mảng thành từng dòng.
    """
    days = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}')) AS date")
    return days.select(
        date_key("date").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.dayofweek("date").alias("day_of_week"),  # 1 = Chủ nhật
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        (F.col("date") == F.last_day("date")).alias("is_month_end"),
        (F.date_format("date", "MM-dd") == "12-31").alias("is_year_end"),
    )


def build_dim_branch(branches: DataFrame) -> DataFrame:
    """silver.ref_branches -> dim_branch, khóa branchnbr. Chỉ chọn cột (không biến đổi)."""
    return branches.select("branchnbr", "br_name", "br_area", "region", "province", "open_date")


def build_ref_fx_rates(fx: DataFrame) -> DataFrame:
    """Tỷ giá cho dashboard (bản sao Silver, publish theo batch như mọi bảng Gold)."""
    return fx.select("rate_date", "currencycd", "rate_to_vnd")


def build_ref_targets(targets: DataFrame) -> DataFrame:
    """Chỉ tiêu kế hoạch cho dashboard (bản sao Silver, publish theo batch)."""
    return targets.select("metric_code", "period_type", "period", "branchnbr", "target_value")


def build_dim_product(products: DataFrame) -> DataFrame:
    """silver.ref_products -> dim_product, khóa prodcode. product_family = LOAN / DEPOSIT."""
    return products.select(
        "prodcode",
        "product_name",
        "product_family",
        "product_group",
        "scope",
        "mjacctcd",
        "miacctcd",
        "term_months",
    )


CUSTOMER_COLS = [
    "customer_id",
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
    "open_date",
    "nationality",
]


def build_dim_customer(customers_scd2: DataFrame) -> DataFrame:
    """silver.core_customers (SCD2) -> dim_customer. 1 dòng / phiên bản khách hàng.

    Khóa: customer_sk (khóa thay thế, surrogate key) = hash(customer_id, valid_from).
    Vì sao hash, không đánh số 1, 2, 3...: cùng (customer_id, valid_from) luôn ra cùng
    customer_sk ở mọi lần chạy lại, nên fact đã ghi từ hôm trước vẫn nối đúng phiên bản.
    Ví dụ: (C001, 2026-10-01) -> luôn cùng 1 số, dù hôm nay chạy lại bao nhiêu lần.
    """
    return customers_scd2.select(
        F.xxhash64("customer_id", "valid_from").alias("customer_sk"),
        *CUSTOMER_COLS,
        "valid_from",
        "valid_to",
        "is_current",
    )


def _as_of_join(fact: DataFrame, dim_customer: DataFrame, date_col: str) -> DataFrame:
    """Gắn customer_sk của phiên bản khách hàng CÓ HIỆU LỰC tại ngày `date_col` của dòng fact.

    dim_customer có nhiều phiên bản / khách (SCD2). Phiên bản đúng thỏa:
        valid_from <= ngày của dòng fact <= valid_to   (valid_to NULL = còn hiệu lực tới nay)

    Ví dụ: KH C1 đổi địa chỉ ngày 2026-11-02
        customer_sk=111  valid_from=2026-10-01  valid_to=2026-11-01
        customer_sk=222  valid_from=2026-11-02  valid_to=NULL
        -> dòng fact ngày 2026-11-01 nhận 111, dòng ngày 2026-11-03 nhận 222.

    LEFT JOIN: không có phiên bản nào (vd KH bị cách ly ở Silver) thì customer_sk NULL, dòng
    fact vẫn giữ (không làm mất số dư / giao dịch).
    """
    versions = dim_customer.select(
        F.col("customer_id").alias("_version_customer_id"),
        "customer_sk",
        "valid_from",
        "valid_to",
    )
    fact_date = fact[date_col]
    same_customer = fact["customer_id"] == versions["_version_customer_id"]
    version_started = versions["valid_from"] <= fact_date
    version_not_ended = versions["valid_to"].isNull() | (versions["valid_to"] >= fact_date)

    joined = fact.join(versions, same_customer & version_started & version_not_ended, "left")
    return joined.drop("_version_customer_id", "valid_from", "valid_to")


# ---------------------------------------------------------------- fact
def build_fact_loan_daily(loans: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """Periodic snapshot dư nợ: 1 dòng / khoản vay / ngày.

    Input : loans = silver.loan_snapshots của ngày (đã có debt_group, is_npl tính lại từ DPD
            ở Silver), dim_customer = lịch sử SCD2 khách hàng.
    Output: grain / khóa (as_of_date, acctnbr). Đổi tên cột nguồn (tiếng Việt viết tắt) sang
            tên dễ đọc:
                ducuoi     (dư cuối, nguyên tệ)        -> balance
                ducuoiqd   (dư cuối quy đổi VND)       -> balance_vnd (thiếu thì lấy ducuoi)
                chovay     (giải ngân trong ngày)      -> disbursed
                thuno      (thu nợ gốc trong ngày)     -> principal_repaid
                songay_nqh (số ngày nợ quá hạn, DPD)   -> dpd
            thêm is_overdue (DPD > 0), customer_sk, date_key.
    """
    loan_rows = loans.select(
        "as_of_date",
        "acctnbr",
        "customer_id",
        "branchnbr",
        "prodcode",
        "scope",
        "currencycd",
        "int_rate",
        "datestart",
        "datemat",
        "loan_dur",
        F.col("ducuoi").alias("balance"),
        # Gate Gold so tổng này với Silver (cùng công thức coalesce) -> 2 bên phải khớp
        F.coalesce("ducuoiqd", "ducuoi").alias("balance_vnd"),
        F.col("chovay").alias("disbursed"),
        F.col("thuno").alias("principal_repaid"),
        F.col("songay_nqh").alias("dpd"),
        "debt_group",
        "is_npl",
        # quá hạn = trễ ít nhất 1 ngày (khác nợ xấu: nhóm 3+, tức DPD >= 90)
        (F.col("songay_nqh") > 0).alias("is_overdue"),
    )
    loan_rows = _as_of_join(loan_rows, dim_customer, "as_of_date")
    return loan_rows.withColumn("date_key", date_key("as_of_date"))


def build_fact_transaction(
    txns: DataFrame, accounts: DataFrame, dim_customer: DataFrame
) -> DataFrame:
    """Transaction fact giao dịch tài khoản: 1 dòng / giao dịch.

    Input : txns = silver.core_transactions của ngày, accounts = silver.core_accounts (để lấy
            khách hàng + loại TK của giao dịch), dim_customer = lịch sử SCD2.
    Output: grain / khóa txn_id. Thêm:
                customer_id, account_product  từ tài khoản (LEFT JOIN: TK lạ -> NULL)
                signed_amount  số tiền có dấu: Có (C) dương, Nợ (D) âm
                               vd amount 500 dr_cr D -> -500 ; amount 500 dr_cr C -> 500
                customer_sk    phiên bản KH tại ngày hiệu lực (value_date)
                date_key       từ value_date
    """
    # Bước 1: thông tin tài khoản. Đổi tên account_id để không trùng cột khi join
    account_info = accounts.select(
        F.col("account_id").alias("_acc_account_id"),
        "customer_id",
        F.col("product_type").alias("account_product"),
    )
    with_account = txns.join(
        account_info, txns["account_id"] == account_info["_acc_account_id"], "left"
    ).drop("_acc_account_id")

    # Bước 2: số tiền có dấu (Nợ = tiền ra khỏi TK -> âm)
    signed_amount = F.when(F.col("dr_cr") == "D", -F.col("amount")).otherwise(F.col("amount"))
    fact = with_account.select(
        "txn_id",
        "account_id",
        "customer_id",
        "account_product",
        "txn_ts",
        "value_date",
        "amount",
        signed_amount.alias("signed_amount"),
        "dr_cr",
        "currencycd",
        "channel",
        "txn_type",
        "branchnbr",
        "teller_user",
    )

    # Bước 3: phiên bản khách hàng + khóa ngày
    fact = _as_of_join(fact, dim_customer, "value_date")
    return fact.withColumn("date_key", date_key("value_date"))


DIM_CARD_COLS = [
    "card_no",
    "customer_id",
    "cust_type",
    "branchnbr",
    "card_product",
    "card_grade",
    "acquisition_channel",
    "open_date",
    "close_date",
    "status",
]


def build_dim_card(cards: DataFrame) -> DataFrame:
    """silver.card_master -> dim_card, SCD1: mỗi thẻ 1 dòng = bản snapshot MỚI NHẤT (thuộc
    tính thẻ gần như không đổi; trạng thái theo ngày nằm ở fact_card_daily).

    Ví dụ thẻ C1 có snapshot 01/11 (ACTIVE) và 02/11 (CLOSED) -> dim_card giữ dòng 02/11.
    Snapshot_date NULL xếp cuối (chỉ lấy khi thẻ không có bản nào có ngày).
    """
    newest_first = Window.partitionBy("card_no").orderBy(F.col("snapshot_date").desc_nulls_last())
    ranked = cards.withColumn("_rn", F.row_number().over(newest_first))
    newest = ranked.filter("_rn = 1")
    return newest.select(*DIM_CARD_COLS)


def build_fact_deposit_daily(
    accounts: DataFrame, fx: DataFrame, dim_customer: DataFrame, as_of_date: str
) -> DataFrame:
    """Periodic snapshot tài khoản TIỀN GỬI của 1 ngày (bỏ TK vay - đã có loan_fact_daily).

    Input : accounts = silver.core_accounts của ngày (`_as_of_date` = ngày báo cáo),
            fx = tỷ giá của ngày, dim_customer = lịch sử SCD2 khách hàng.
    Output: grain / khóa (as_of_date, account_id). Giữ tên cột như silver.core_accounts để
            mart tiền gửi đọc thẳng từ fact, thêm:
                balance_vnd  = balance x tỷ giá cùng ngày (NULL nếu thiếu tỷ giá)
                customer_sk  = phiên bản KH có hiệu lực tại ngày báo cáo
                date_key     = yyyyMMdd (khóa nối dim_date)
    """
    fx_rate = fx.select("currencycd", F.col("rate_to_vnd").alias("_rate"))

    deposits = accounts.filter(F.col("product_type") != "LOAN").select(
        "account_id",
        "customer_id",
        "branchnbr",
        "product_type",
        "currencycd",
        "status",
        "open_date",
        "close_date",
        "balance",
        "int_rate",
        "tenor_months",
    )
    # LEFT JOIN: thiếu tỷ giá thì balance_vnd NULL, tài khoản vẫn giữ
    deposits = deposits.join(fx_rate, "currencycd", "left")
    deposits = deposits.withColumn("balance_vnd", F.col("balance") * F.col("_rate"))
    deposits = deposits.drop("_rate")
    deposits = deposits.withColumn("as_of_date", F.lit(as_of_date).cast("date"))

    deposits = _as_of_join(deposits, dim_customer, "as_of_date")
    return deposits.withColumn("date_key", date_key("as_of_date"))


def build_fact_card_daily(
    cards: DataFrame, statements: DataFrame, dim_customer: DataFrame, as_of_date: str
) -> DataFrame:
    """Periodic snapshot thẻ của 1 ngày. Giữ tên cột như silver để mart thẻ đọc thẳng từ fact.

    Input : cards = snapshot thẻ ngày as_of, statements = sao kê cuối ngày (chỉ thẻ ACTIVE
            có sao kê), dim_customer = lịch sử SCD2 khách hàng.
    Output: khóa (as_of_date, card_no). Cột = DIM_CARD_COLS + credit_limit + số dư từ sao kê
            (outstanding_balance, revolving_balance, min_payment_due, dpd) + customer_sk
            + date_key. Thẻ không có sao kê (vd thẻ CLOSED) -> các cột số dư NULL.
    """
    statement_cols = statements.select(
        "card_no", "outstanding_balance", "revolving_balance", "min_payment_due", "dpd"
    )
    card_rows = cards.select(*DIM_CARD_COLS, "credit_limit")
    # LEFT JOIN: thẻ không có sao kê vẫn giữ trong fact
    card_rows = card_rows.join(statement_cols, "card_no", "left")
    card_rows = card_rows.withColumn("as_of_date", F.lit(as_of_date).cast("date"))

    card_rows = _as_of_join(card_rows, dim_customer, "as_of_date")
    return card_rows.withColumn("date_key", date_key("as_of_date"))


def build_fact_card_transaction(
    txns: DataFrame, cards: DataFrame, dim_customer: DataFrame
) -> DataFrame:
    """Transaction fact giao dịch thẻ, grain / khóa txn_id.

    txn_date = ngày dữ liệu của giao dịch (`_as_of_date` của file nguồn). branchnbr và
    customer_id lấy từ thẻ (để lọc chi nhánh và nối dim_customer). Giao dịch của thẻ không có
    trong `cards` vẫn giữ (LEFT JOIN), khi đó branchnbr / customer_id NULL.
    """
    # 1 thẻ chỉ 1 dòng để join không nhân bản giao dịch
    card_owner = cards.select("card_no", "customer_id", "branchnbr").dropDuplicates(["card_no"])
    with_owner = txns.join(card_owner, "card_no", "left")
    fact = with_owner.select(
        "txn_id",
        "card_no",
        "customer_id",
        "branchnbr",
        F.col("_as_of_date").cast("date").alias("txn_date"),
        "txn_ts",
        "amount",
        "currencycd",
        "txn_type",
        "mcc",
        "merchant_name",
        "channel",
        "location",
    )
    # customer_sk = phiên bản KH có hiệu lực tại ngày giao dịch
    fact = _as_of_join(fact, dim_customer, "txn_date")
    return fact.withColumn("date_key", date_key("txn_date"))


# ---------------------------------------------------------------- mart
def build_mart_loan_overdue_daily(fact_loan: DataFrame, dim_product: DataFrame) -> DataFrame:
    """Dư nợ / nợ quá hạn / nợ xấu, gộp theo nhóm.

    Input : fact_loan = loan_fact_daily, dim_product (lấy product_group).
    Output: khóa (as_of_date, branchnbr, product_group, scope, debt_group). Cột:
                loan_count        số khoản vay
                overdue_count     số khoản vay quá hạn (DPD > 0)
                portfolio_balance tổng dư nợ VND (toàn danh mục)
                overdue_balance   dư nợ VND của khoản quá hạn
                npl_balance       dư nợ VND của khoản nợ xấu (nhóm 3-5)
    Ví dụ 3 khoản cùng nhóm: (100, DPD 0), (50, DPD 15, nhóm 2), (30, DPD 120, nhóm 3)
        -> portfolio 180, overdue 50 + 30 = 80, npl 30.
    Gate Gold so SUM(portfolio_balance) của mart này với dư nợ Silver.
    """
    product_group = dim_product.select("prodcode", "product_group")
    loans = fact_loan.join(product_group, "prodcode", "left")

    overdue_count = F.sum(F.col("is_overdue").cast("int"))
    overdue_balance = F.sum(F.when(F.col("is_overdue"), F.col("balance_vnd")).otherwise(0))
    npl_balance = F.sum(F.when(F.col("is_npl"), F.col("balance_vnd")).otherwise(0))

    return loans.groupBy("as_of_date", "branchnbr", "product_group", "scope", "debt_group").agg(
        F.count("*").alias("loan_count"),
        overdue_count.alias("overdue_count"),
        F.sum("balance_vnd").alias("portfolio_balance"),
        overdue_balance.alias("overdue_balance"),
        npl_balance.alias("npl_balance"),
    )


def _ratio(num: str, den: str) -> F.Column:
    """num / den; mẫu số 0 hoặc NULL -> NULL (không chia cho 0)."""
    return F.when(F.col(den) > 0, F.col(num) / F.col(den))


def _add_comparison(
    days: DataFrame, history: DataFrame, compare_date_col: str, suffix: str
) -> DataFrame:
    """Thêm 3 cột `npl_ratio_<suffix>`, `overdue_ratio_<suffix>`, `portfolio_balance_<suffix>`
    = số liệu của NGÀY CÓ DỮ LIỆU GẦN NHẤT <= `compare_date_col`.

    Vì sao "gần nhất <=" mà không lấy đúng ngày: ngày mốc có thể là ngày nghỉ không có file.
    Ví dụ: mốc cuối tháng 10 = 31/10 (thứ Bảy, không có file), lịch sử có 30/10 -> lấy 30/10.

    Cách làm: nối mỗi ngày với MỌI ngày lịch sử <= mốc, rồi giữ ngày lịch sử mới nhất.
    """
    # Bước 1: ghép mọi ngày lịch sử <= mốc (LEFT: không có ngày nào thì 3 cột NULL)
    candidates = days.join(history, F.col("_hist_date") <= F.col(compare_date_col), "left")

    # Bước 2: mỗi as_of_date giữ 1 dòng = ngày lịch sử mới nhất
    newest_first = Window.partitionBy("as_of_date").orderBy(F.col("_hist_date").desc_nulls_last())
    newest = candidates.withColumn("_rank", F.row_number().over(newest_first))
    newest = newest.filter(F.col("_rank") == 1)

    # Bước 3: đổi tên cột lịch sử thành cột so sánh, bỏ cột tạm
    newest = newest.withColumn(f"npl_ratio_{suffix}", F.col("_hist_npl_ratio"))
    newest = newest.withColumn(f"overdue_ratio_{suffix}", F.col("_hist_overdue_ratio"))
    newest = newest.withColumn(f"portfolio_balance_{suffix}", F.col("_hist_portfolio_balance"))
    return newest.drop(
        "_rank", "_hist_date", "_hist_overdue_ratio", "_hist_npl_ratio", "_hist_portfolio_balance"
    )


def build_mart_npl_daily(mart_overdue: DataFrame) -> DataFrame:
    """Tỷ lệ nợ xấu / quá hạn toàn hàng theo ngày, kèm so sánh với 3 mốc:
        d1 = ngày hôm trước (D-1), m1 = cuối tháng trước (M-1), y1 = cuối năm trước (Y-1).

    Input : mart_overdue = loan_mart_overdue_daily (mọi ngày đã publish).
    Output: khóa as_of_date. Ví dụ ngày 03/11/2026: npl 40 / dư nợ 1000 -> npl_ratio 0.04;
            npl_ratio_d1 = tỷ lệ ngày 02/11, _m1 = ngày 31/10 (hoặc ngày gần nhất trước đó),
            _y1 = ngày 31/12/2025.
    """
    # Bước 1: gộp toàn hàng theo ngày + tỷ lệ
    days = mart_overdue.groupBy("as_of_date").agg(
        F.sum("portfolio_balance").alias("portfolio_balance"),
        F.sum("overdue_balance").alias("overdue_balance"),
        F.sum("npl_balance").alias("npl_balance"),
    )
    days = days.withColumn("overdue_ratio", _ratio("overdue_balance", "portfolio_balance"))
    days = days.withColumn("npl_ratio", _ratio("npl_balance", "portfolio_balance"))

    # Bước 2: cùng dữ liệu, đổi tên cột (tiền tố _hist_) để làm bảng lịch sử tra cứu
    history = days.select(
        F.col("as_of_date").alias("_hist_date"),
        F.col("overdue_ratio").alias("_hist_overdue_ratio"),
        F.col("npl_ratio").alias("_hist_npl_ratio"),
        F.col("portfolio_balance").alias("_hist_portfolio_balance"),
    )

    # Bước 3: ngày mốc của từng kỳ so sánh. Vd as_of_date 2026-11-03:
    #   _d1 = 2026-11-02 ; _m1 = 2026-10-31 ; _y1 = 2025-12-31
    days = days.withColumn("_d1", F.date_sub("as_of_date", 1))
    days = days.withColumn("_m1", F.last_day(F.add_months("as_of_date", -1)))
    days = days.withColumn("_y1", F.make_date(F.year("as_of_date") - 1, F.lit(12), F.lit(31)))

    # Bước 4: tra số liệu tại từng mốc (thứ tự cột đầu ra: d1, rồi m1, rồi y1)
    days = _add_comparison(days, history, "_d1", "d1")
    days = _add_comparison(days, history, "_m1", "m1")
    days = _add_comparison(days, history, "_y1", "y1")
    return days.drop("_d1", "_m1", "_y1")


def build_mart_deposit_daily(accounts: DataFrame, as_of_date: str) -> DataFrame:
    """Snapshot số dư tiền gửi (không tính TK vay) tại ngày chạy.

    Input : accounts = fact_deposit_daily của ngày.
    Output: khóa (as_of_date, branchnbr, product_type, currencycd). `balance` để nguyên tệ (chưa
            quy đổi VND): đối soát với deposit_summary quy đổi sau (reconcile.py).
    """
    deposits = accounts.filter(F.col("product_type") != "LOAN")
    is_active = F.col("status").isin("ACTIVE").cast("int")
    is_dormant = F.col("status").isin("DORMANT").cast("int")
    daily = deposits.groupBy("branchnbr", "product_type", "currencycd").agg(
        F.count("*").alias("account_count"),
        F.sum(is_active).alias("active_count"),
        F.sum(is_dormant).alias("dormant_count"),
        F.sum("balance").alias("balance"),
        F.avg("int_rate").alias("avg_int_rate"),
    )
    return daily.withColumn("as_of_date", F.lit(as_of_date).cast("date"))


def build_mart_customer_360(
    dim_customer: DataFrame,
    fact_loan: DataFrame,
    accounts: DataFrame,
    fact_txn: DataFrame,
    as_of_date: str,
) -> DataFrame:
    """Khách hàng 360: 1 dòng / khách hàng HIỆN HÀNH, gom vay + tiền gửi + giao dịch.

    Input : dim_customer (lấy bản is_current), fact_loan + fact_txn (mọi ngày, lọc ở đây),
            accounts = silver.core_accounts của ngày.
    Output: khóa customer_id (+ as_of_date). Khách không có vay / TK / giao dịch vẫn có dòng,
            các cột đếm / tổng = 0 (không để NULL cho dashboard).
    """
    day = F.lit(as_of_date).cast("date")

    # Bước 1: vay của ngày báo cáo, gộp theo khách
    loans_today = fact_loan.filter(F.col("as_of_date") == day)
    loans = loans_today.groupBy("customer_id").agg(
        F.count("*").alias("loan_count"),
        F.sum("balance_vnd").alias("loan_balance_vnd"),
        F.max("dpd").alias("max_dpd"),
        F.max("debt_group").alias("worst_debt_group"),  # nhóm nợ xấu nhất của khách
    )

    # Bước 2: tiền gửi còn mở (không tính TK vay, TK đã đóng). Số dư chỉ cộng TK VND
    open_deposits = accounts.filter(
        (F.col("product_type") != "LOAN") & (F.col("status") != "CLOSED")
    )
    vnd_balance = F.when(F.col("currencycd") == "VND", F.col("balance")).otherwise(0)
    deposits = open_deposits.groupBy("customer_id").agg(
        F.count("*").alias("deposit_account_count"),
        F.sum(vnd_balance).alias("deposit_balance_vnd"),
    )

    # Bước 3: giao dịch 30 ngày gần nhất, tính cả ngày báo cáo.
    # Vd as_of 2026-11-30 -> từ 2026-11-01 tới 2026-11-30 (30 ngày = hôm nay + 29 ngày trước)
    window_start = F.date_sub(day, 29)
    txns_30d = fact_txn.filter(F.col("value_date").between(window_start, day))
    txns = txns_30d.groupBy("customer_id").agg(
        F.count("*").alias("txn_count_30d"),
        F.sum("amount").alias("txn_amount_30d"),
        F.max("value_date").alias("last_txn_date"),
    )

    # Bước 4: khách hiện hành LEFT JOIN 3 phần trên (khách thiếu phần nào -> NULL ở phần đó)
    current_customers = dim_customer.filter("is_current").select(
        "customer_id",
        "customer_sk",
        "full_name",
        "cust_type",
        "segment",
        "province",
        "branchnbr",
        "monthly_income",
    )
    out = current_customers.join(loans, "customer_id", "left")
    out = out.join(deposits, "customer_id", "left")
    out = out.join(txns, "customer_id", "left")

    # Bước 5: NULL -> 0 cho cột đếm / tổng; cờ nợ xấu (không có vay -> False)
    count_and_sum_cols = [
        "loan_count",
        "loan_balance_vnd",
        "deposit_account_count",
        "deposit_balance_vnd",
        "txn_count_30d",
        "txn_amount_30d",
    ]
    out = out.fillna(0, subset=count_and_sum_cols)
    out = out.withColumn("has_npl", F.coalesce(F.col("worst_debt_group") >= 3, F.lit(False)))
    return out.withColumn("as_of_date", day)


# Khóa MERGE của dim/fact (notebook dùng). Mart không MERGE mà ghi đè đúng ngày chạy
# (replaceWhere as_of_date = ...) vì cột nhóm có thể NULL và mart luôn tính lại cả ngày.
GOLD_KEYS = {
    "dim_date": ["date_key"],
    "dim_branch": ["branchnbr"],
    "dim_product": ["prodcode"],
    "ref_fx_rates": ["rate_date", "currencycd"],
    "ref_targets": ["metric_code", "period_type", "period", "branchnbr"],
    "loan_fact_daily": ["as_of_date", "acctnbr"],
    "core_fact_transaction": ["txn_id"],
    "dim_card": ["card_no"],
    "fact_deposit_daily": ["as_of_date", "account_id"],
    "fact_card_daily": ["as_of_date", "card_no"],
    "fact_card_transaction": ["txn_id"],
}
