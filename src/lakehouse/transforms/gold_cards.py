"""Gold cho dashboard Thẻ (Card Business).

Mart
    card_mart_kpi_daily     ngày x chi nhánh x loại KH x kênh phát hành: thẻ hiện hữu, mở mới,
                            đóng, đang dùng, dư nợ, dư nợ quay vòng, chi tiêu, DPD 1+/10+/30+/90+
    card_mart_spend_mix     ngày x loại giao dịch x trong nước/nước ngoài x kênh x MCC
    card_mart_kpi_monthly   tháng x chi nhánh x loại KH x kênh (tính tại as_of_date): tồn tại
                            ngày chốt, luỹ kế MTD / YTD, thẻ dùng distinct MTD, độ đầy đủ
                            (chỉ tiêu kế hoạch ghép ở dashboard SQL theo đúng loại KH)
    card_mart_overdue_daily thẻ quá hạn theo nhóm nợ / chi nhánh (dashboard Overdue)
Chuẩn bị đối soát
    card_kpi_metrics        mart ngày -> mã chỉ tiêu giống file card_kpi nguồn (so sánh ở
                            transforms/reconcile.py)
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Chiều phân tích của mọi mart thẻ: chi nhánh x loại KH (CN cá nhân / TC tổ chức) x kênh phát hành
DIMS = ["branchnbr", "cust_type", "acquisition_channel"]

# Chỉ tiêu TỒN (stock): giá trị tại 1 ngày chốt, KHÔNG cộng qua các ngày.
# Vd số thẻ hiện hữu ngày 30/11 = 1000 -> số thẻ tháng 11 = 1000 (không phải 30 x 1000).
STOCK = [
    "eop_members",  # thẻ ACTIVE cuối ngày (EOP = end of period)
    "balance",  # dư nợ thẻ
    "revolving_balance",  # dư nợ quay vòng (phần chưa trả hết, chịu lãi)
    "revolving_members",  # số thẻ có dư nợ quay vòng
    "credit_limit",  # tổng hạn mức thẻ ACTIVE
    "dpd_1p_members",  # số thẻ quá hạn >= 1 ngày
    "dpd_1p_balance",
    "dpd_10p_members",  # >= 10 ngày
    "dpd_10p_balance",
    "dpd_30p_members",  # >= 30 ngày
    "dpd_30p_balance",
    "npl_90p_members",  # >= 90 ngày (nợ xấu)
    "npl_90p_balance",
]
# Chỉ tiêu LUỸ KẾ (flow): phát sinh trong ngày, cộng qua các ngày ra tháng / năm.
# Vd chi tiêu 01/11 = 10, 02/11 = 20 -> chi tiêu MTD ngày 02/11 = 30.
FLOW = [
    "new_members",  # thẻ mở mới trong ngày
    "closed_members",  # thẻ đóng trong ngày
    "spend_amt",  # tổng chi tiêu
    "txn_count",  # số giao dịch
    "purchase_amt",  # chi tiêu theo loại giao dịch
    "cash_advance_amt",
    "installment_amt",
    "flexi_amt",
    "domestic_amt",  # trong nước / nước ngoài
    "xborder_amt",
    "pos_amt",  # tại quầy (POS) / online
    "online_amt",
]
# Chỉ tiêu luỹ kế có thêm cột YTD (từ tháng 1) ở mart tháng
YTD = ["new_members", "closed_members", "spend_amt"]


def _sum_if(cond: F.Column, value: F.Column) -> F.Column:
    """SUM(CASE WHEN cond THEN value ELSE 0 END). Đếm dòng thỏa điều kiện: value = F.lit(1)."""
    return F.sum(F.when(cond, value).otherwise(F.lit(0)))


# ---------------------------------------------------------------- mart ngày
def build_mart_card_kpi_daily(
    cards: DataFrame, card_txns: DataFrame, statements: DataFrame, as_of_date: str
) -> DataFrame:
    """KPI thẻ của 1 ngày, gộp theo DIMS.

    Input : cards = snapshot thẻ ngày as_of (fact_card_daily), card_txns = giao dịch hợp lệ
            trong ngày, statements = sao kê cuối ngày (chỉ thẻ ACTIVE có sao kê).
    Output: khóa (as_of_date, *DIMS). Cột = STOCK + FLOW + using_members, theo thứ tự:
            [số thẻ] -> [chi tiêu] -> [rủi ro]. Nhóm thiếu phần nào thì phần đó = 0.
    Ví dụ 1 nhóm: 3 thẻ ACTIVE, 1 thẻ mở hôm nay; 2 thẻ có giao dịch 100 + 50 + 30;
        1 thẻ DPD 15 dư nợ 200 -> eop_members 3, new_members 1, using_members 2,
        spend_amt 180, txn_count 3, dpd_1p_members 1, dpd_10p_balance 200, dpd_30p_members 0.
    """
    day = F.lit(as_of_date).cast("date")
    card_attrs = cards.select("card_no", *DIMS, "status", "open_date", "close_date", "credit_limit")
    card_dims = card_attrs.select("card_no", *DIMS)  # để gắn DIMS cho giao dịch / sao kê

    # Bước 1: số thẻ, từ trạng thái thẻ
    is_active = F.col("status") == "ACTIVE"
    members = card_attrs.groupBy(*DIMS).agg(
        _sum_if(is_active, F.lit(1)).alias("eop_members"),
        _sum_if(F.col("open_date") == day, F.lit(1)).alias("new_members"),
        _sum_if(F.col("close_date") == day, F.lit(1)).alias("closed_members"),
        _sum_if(is_active, F.col("credit_limit")).alias("credit_limit"),
    )

    # Bước 2: chi tiêu, từ giao dịch (INNER JOIN: giao dịch của thẻ lạ không vào mart)
    txns = card_txns.join(card_dims, "card_no", "inner")
    amount = F.col("amount")
    txn_type = F.col("txn_type")
    spend = txns.groupBy(*DIMS).agg(
        F.countDistinct("card_no").alias("using_members"),  # thẻ có ít nhất 1 giao dịch
        F.count("*").alias("txn_count"),
        F.sum("amount").alias("spend_amt"),
        _sum_if(txn_type == "PURCHASE", amount).alias("purchase_amt"),
        _sum_if(txn_type == "CASH_ADVANCE", amount).alias("cash_advance_amt"),
        _sum_if(txn_type == "INSTALLMENT", amount).alias("installment_amt"),
        _sum_if(txn_type == "FLEXI", amount).alias("flexi_amt"),
        _sum_if(F.col("location") == "DOMESTIC", amount).alias("domestic_amt"),
        _sum_if(F.col("location") == "XBORDER", amount).alias("xborder_amt"),
        _sum_if(F.col("channel") == "POS", amount).alias("pos_amt"),
        _sum_if(F.col("channel") == "ONLINE", amount).alias("online_amt"),
    )

    # Bước 3: rủi ro, từ sao kê. Nhóm DPD là "từ X ngày trở lên" nên lồng nhau:
    # thẻ DPD 35 nằm trong cả 1+, 10+ và 30+ (không cộng các nhóm với nhau)
    stmts = statements.join(card_dims, "card_no", "inner")
    dpd = F.col("dpd")
    balance = F.col("outstanding_balance")
    risk = stmts.groupBy(*DIMS).agg(
        F.sum("outstanding_balance").alias("balance"),
        F.sum("revolving_balance").alias("revolving_balance"),
        _sum_if(F.col("revolving_balance") > 0, F.lit(1)).alias("revolving_members"),
        _sum_if(dpd >= 1, F.lit(1)).alias("dpd_1p_members"),
        _sum_if(dpd >= 1, balance).alias("dpd_1p_balance"),
        _sum_if(dpd >= 10, F.lit(1)).alias("dpd_10p_members"),
        _sum_if(dpd >= 10, balance).alias("dpd_10p_balance"),
        _sum_if(dpd >= 30, F.lit(1)).alias("dpd_30p_members"),
        _sum_if(dpd >= 30, balance).alias("dpd_30p_balance"),
        _sum_if(dpd >= 90, F.lit(1)).alias("npl_90p_members"),
        _sum_if(dpd >= 90, balance).alias("npl_90p_balance"),
    )

    # Bước 4: ghép 3 phần. FULL JOIN: nhóm chỉ có ở 1 phần vẫn giữ, phần thiếu -> 0
    out = members.join(spend, DIMS, "full").join(risk, DIMS, "full")
    num_cols = [c for c in out.columns if c not in DIMS]
    out = out.fillna(0, subset=num_cols)
    out = out.withColumn("as_of_date", day)
    return out.select("as_of_date", *DIMS, *num_cols)


def build_mart_card_spend_mix(
    card_txns: DataFrame, as_of_date: str, mcc_names: dict[str, str] | None = None
) -> DataFrame:
    """Cơ cấu chi tiêu cho 3 biểu đồ donut: theo loại giao dịch, trong nước / nước ngoài,
    POS / Online.

    Input : card_txns = giao dịch thẻ của ngày; mcc_names = mã MCC -> tên nhóm ngành hàng
            (vd {"5411": "Grocery"}), None = giữ nguyên mã.
    Output: khóa (as_of_date, txn_type, location, channel, mcc_category), cột txn_count, amount.
    """
    if mcc_names:
        # create_map cần list phẳng [k1, v1, k2, v2, ...]; MCC không có trong map -> "Other"
        map_entries = []
        for mcc, name in mcc_names.items():
            map_entries.append(F.lit(mcc))
            map_entries.append(F.lit(name))
        mcc_to_name = F.create_map(*map_entries)
        category = F.coalesce(mcc_to_name[F.col("mcc")], F.lit("Other"))
    else:
        category = F.col("mcc")
    txns = card_txns.withColumn("mcc_category", category)

    mix = txns.groupBy("txn_type", "location", "channel", "mcc_category").agg(
        F.count("*").alias("txn_count"), F.sum("amount").alias("amount")
    )
    return mix.withColumn("as_of_date", F.lit(as_of_date).cast("date"))


# ---------------------------------------------------------------- mart tháng
def using_members_by_month(
    card_txns: DataFrame, cards: DataFrame, date_col: str = "_as_of_date"
) -> DataFrame:
    """Số THẺ có giao dịch hợp lệ (distinct card_no) theo tháng x DIMS, trên toàn bộ giao dịch
    của kỳ được truyền vào (MTD: truyền giao dịch từ ngày 1 tới ngày báo cáo).

    Đơn vị = thẻ (member = card_no, như file nguồn 02_member_usage), không phải KH. Thuộc
    tính DIMS của thẻ cố định -> 1 thẻ chỉ thuộc 1 tổ hợp DIMS, cộng qua DIMS không đếm trùng.
    KHÔNG xấp xỉ bằng SUM / MAX của số thẻ dùng theo ngày. Ví dụ thẻ X dùng ngày 1 và ngày 2,
    thẻ Y dùng ngày 2: theo ngày = 1 và 2 (SUM 3, MAX 2), distinct tháng = 2 (X, Y).
    """
    card_dims = cards.select("card_no", *DIMS).dropDuplicates(["card_no"])
    # chỉ lấy khoá + ngày: fact giao dịch có thể đã mang sẵn branchnbr / customer_id
    txns = card_txns.select("card_no", date_col).join(card_dims, "card_no", "inner")
    txns = txns.withColumn("year_month", F.date_format(F.col(date_col), "yyyy-MM"))
    return txns.groupBy("year_month", *DIMS).agg(F.countDistinct("card_no").alias("using_members"))


def _month_rows(daily: DataFrame, using: DataFrame | None) -> DataFrame:
    """Mart ngày (đã lọc kỳ) -> 1 dòng / tháng x DIMS.

    - TỒN (STOCK) = giá trị của NGÀY CUỐI CÓ DỮ LIỆU trong tháng (snapshot_date). Cùng 1 ngày
      chốt cho mọi DIMS của tháng.
    - LUỸ KẾ (FLOW) = cộng mọi ngày trong tháng.
    - days_with_data = số ngày có dữ liệu (để biết luỹ kế có đủ ngày không).
    - using_members = distinct tháng từ `using` (None -> NULL: không có giao dịch để đếm).
    Ví dụ tháng 11 có dữ liệu 01/11..20/11, eop_members ngày 20/11 = 120, new_members 2/ngày
        -> snapshot_date 20/11, eop_members 120, new_members 40, days_with_data 20.
    """
    daily = daily.withColumn("year_month", F.date_format("as_of_date", "yyyy-MM"))

    # Bước 1: ngày chốt + số ngày có dữ liệu của từng tháng
    month_info = daily.groupBy("year_month").agg(
        F.max("as_of_date").alias("snapshot_date"),
        F.countDistinct("as_of_date").alias("days_with_data"),
    )

    # Bước 2: tồn = chỉ lấy dòng của ngày chốt rồi cộng theo DIMS
    snapshot_day = month_info.select(
        F.col("year_month").alias("_ym"), F.col("snapshot_date").alias("_snapshot_date")
    )
    on_snapshot_day = (F.col("year_month") == F.col("_ym")) & (
        F.col("as_of_date") == F.col("_snapshot_date")
    )
    stock = (
        daily.join(snapshot_day, on_snapshot_day)
        .groupBy("year_month", *DIMS)
        .agg(*[F.sum(c).alias(c) for c in STOCK])
    )

    # Bước 3: luỹ kế = cộng mọi ngày
    flow = daily.groupBy("year_month", *DIMS).agg(*[F.sum(c).alias(c) for c in FLOW])

    # Bước 4: ghép luỹ kế + tồn (FULL: nhóm chỉ có 1 phần vẫn giữ) + thông tin tháng
    month = flow.join(stock, ["year_month", *DIMS], "full")
    month = month.join(month_info, "year_month")

    # Bước 5: số thẻ dùng distinct tháng
    if using is not None:
        month = month.join(using, ["year_month", *DIMS], "left")
        month = month.withColumn("using_members", F.coalesce("using_members", F.lit(0)))
    else:
        month = month.withColumn("using_members", F.lit(None).cast("long"))
    return month.fillna(0, subset=STOCK + FLOW)


def build_mart_card_kpi_monthly(
    daily_month: DataFrame,
    as_of_date: str,
    using_mtd: DataFrame | None = None,
    previous: DataFrame | None = None,
    history_daily: DataFrame | None = None,
    history_using: DataFrame | None = None,
) -> DataFrame:
    """card_mart_kpi_monthly tại ngày T (as_of_date = T), tháng 1 năm trước -> tháng của T.

    Grain: year_month x branchnbr x cust_type x acquisition_channel (giữ filter loại KH /
    kênh). Tháng của T: tồn tại T, luỹ kế từ ngày 1 tới T (`daily_month` = mart ngày của
    tháng, <= T), using = distinct MTD (`using_mtd`). Tháng trước đó: chép từ `previous`
    (mart tháng của ngày publish trước) -> incremental; lần đầu dựng từ `history_daily` /
    `history_using`. Không đọc dữ liệu sau T.

    flow_complete = có đủ dữ liệu mọi ngày của kỳ (tháng đóng: cả tháng; tháng hiện tại: 1..T).
    Lịch sử chỉ có snapshot cuối tháng -> tồn đúng, luỹ kế KHÔNG đủ -> dashboard hiện N/A.
    Ví dụ T = 20/11/2026: tháng 2026-11 tính lại (days_expected 20); tháng 2025-01..2026-10
    chép từ `previous`; tháng 2026-10 có đủ 31 ngày -> flow_complete TRUE.
    """
    report_day = date.fromisoformat(as_of_date)
    current_month = f"{report_day:%Y-%m}"  # vd "2026-11"
    first_month = f"{report_day.year - 1}-01"  # tháng 1 năm trước, vd "2025-01"

    # Bước 1: tháng hiện tại, từ ngày 1 tới T
    month_of_daily = F.date_format("as_of_date", "yyyy-MM")
    current_daily = daily_month.filter(
        (F.col("as_of_date") <= F.lit(as_of_date).cast("date")) & (month_of_daily == current_month)
    )
    current = _month_rows(current_daily, using_mtd)
    cols = current.columns

    # Bước 2: các tháng trước (cùng thứ tự cột với tháng hiện tại để union)
    if previous is not None:
        # incremental: chép nguyên từ mart tháng của ngày publish trước
        past = previous.filter(
            (F.col("year_month") < current_month) & (F.col("year_month") >= first_month)
        ).select(*cols)
    elif history_daily is not None:
        # lần đầu: dựng từ lịch sử mart ngày
        history_in_range = history_daily.filter(
            (month_of_daily < current_month) & (month_of_daily >= first_month)
        )
        past = _month_rows(history_in_range, history_using).select(*cols)
    else:
        past = None
    months = current if past is None else past.unionByName(current)

    # Bước 3: độ đầy đủ. Số ngày cần có: tháng hiện tại = ngày của T; tháng đã qua = số ngày
    # của tháng (vd 2026-02 -> 28)
    month_start = F.to_date(F.concat("year_month", F.lit("-01")))
    days_in_month = F.dayofmonth(F.last_day(month_start))
    days_expected = F.when(F.col("year_month") == current_month, F.lit(report_day.day))
    days_expected = days_expected.otherwise(days_in_month)
    months = months.withColumn("days_expected", days_expected)
    months = months.withColumn("flow_complete", F.col("days_with_data") == F.col("days_expected"))
    months = months.withColumn(
        "is_month_closed", F.col("snapshot_date") == F.last_day("snapshot_date")
    )

    # Bước 4: luỹ kế năm (YTD) = cộng dồn các tháng từ tháng 1 tới tháng đang xét, cùng DIMS
    # và cùng năm (substring 1..4 của year_month). Vd new_members T1 = 5, T2 = 3 -> YTD T2 = 8
    same_year_until_this_month = (
        Window.partitionBy(*DIMS, F.substring("year_month", 1, 4))
        .orderBy("year_month")
        .rowsBetween(Window.unboundedPreceding, 0)
    )
    for c in YTD:
        months = months.withColumn(f"{c}_ytd", F.sum(c).over(same_year_until_this_month))
    # YTD chỉ đủ khi MỌI tháng từ tháng 1 đều đủ ngày (MIN của cờ 0/1 = 1)
    all_months_complete = F.min(F.col("flow_complete").cast("int")).over(same_year_until_this_month)
    months = months.withColumn("ytd_complete", all_months_complete == 1)
    return months.withColumn("as_of_date", F.lit(as_of_date).cast("date"))


# ---------------------------------------------------------------- đối soát
def _pct(part: str, total: str) -> F.Column:
    """Tỷ lệ % làm tròn 2 số lẻ như file nguồn; mẫu số 0 -> 0. Vd 25 / 200 -> 12.5."""
    return F.when(F.col(total) > 0, F.round(F.col(part) / F.col(total) * 100, 2)).otherwise(0)


def _per(part: F.Column, total: F.Column) -> F.Column:
    """part / total (không nhân 100, không làm tròn); mẫu số 0 -> 0."""
    return F.when(total > 0, part / total).otherwise(0)


def _value_of_cust_type(cust_type: str, col: str) -> F.Column:
    """Trong 1 groupBy(as_of_date): lấy giá trị `col` ở dòng có cust_type = `cust_type`.
    Dòng khác loại KH ra NULL, first(ignorenulls) bỏ NULL -> còn đúng giá trị cần."""
    return F.first(F.when(F.col("cust_type") == cust_type, F.col(col)), ignorenulls=True)


def card_kpi_metrics(daily: DataFrame) -> DataFrame:
    """Mart ngày -> (as_of_date, metric_code, gold_value) với mã giống file card_kpi nguồn,
    để so từng chỉ tiêu ở transforms/reconcile.py (reconcile_card_kpi).

    Ví dụ: eop_members CN = 900, TC = 100 -> EOP_Consumer 900, EOP_Corporate 100,
    EOP_Total 1000; dpd_1p_balance 50, balance 1000 -> DPD_1P_Rate 5.00 (%).
    """
    # Bước 1: tổng toàn hàng theo ngày
    sums = [F.sum(c).alias(c) for c in STOCK + FLOW + ["using_members"]]
    total = daily.groupBy("as_of_date").agg(*sums)

    # Bước 2: tách theo loại KH (CN / TC) thành cột riêng: eop_members_CN, eop_members_TC...
    by_type = daily.groupBy("as_of_date", "cust_type").agg(*sums)
    per_type = by_type.groupBy("as_of_date").agg(
        _value_of_cust_type("CN", "eop_members").alias("eop_members_CN"),
        _value_of_cust_type("CN", "using_members").alias("using_members_CN"),
        _value_of_cust_type("CN", "new_members").alias("new_members_CN"),
        _value_of_cust_type("CN", "closed_members").alias("closed_members_CN"),
        _value_of_cust_type("TC", "eop_members").alias("eop_members_TC"),
        _value_of_cust_type("TC", "using_members").alias("using_members_TC"),
        _value_of_cust_type("TC", "new_members").alias("new_members_TC"),
        _value_of_cust_type("TC", "closed_members").alias("closed_members_TC"),
    )
    x = total.join(per_type, "as_of_date", "left").fillna(0)

    # Bước 3: công thức từng mã chỉ tiêu (tên mã = tên trong file nguồn)
    closed = F.col("closed_members_CN") + F.col("closed_members_TC")
    metrics = {
        "EOP_Consumer": F.col("eop_members_CN"),
        "EOP_Corporate": F.col("eop_members_TC"),
        "EOP_Total": F.col("eop_members"),
        "Using_Consumer": F.col("using_members_CN"),
        "Usage_Consumer_Rate": _pct("using_members_CN", "eop_members_CN"),
        "Using_Corporate": F.col("using_members_TC"),
        "Usage_Corporate_Rate": _pct("using_members_TC", "eop_members_TC"),
        "New_Consumer": F.col("new_members_CN"),
        "New_Corporate": F.col("new_members_TC"),
        "New_Member": F.col("new_members"),
        "Consumer_Closed": F.col("closed_members_CN"),
        "Corporate_Closed": F.col("closed_members_TC"),
        "Member_Closed": closed,
        "Attrition_Rate": F.round(_per(closed, F.col("eop_members")) * 100, 2),
        "Total_Outstanding_Balance": F.col("balance"),
        "Avg_Balance_Per_Member": _per(F.col("balance"), F.col("eop_members")),
        "Purchasing_Amt": F.col("purchase_amt"),
        "Cash_Advance_Amt": F.col("cash_advance_amt"),
        "Installment_Amt": F.col("installment_amt"),
        "Flexi_Amt": F.col("flexi_amt"),
        "Total_Spending_Amt": F.col("spend_amt"),
        # như API gốc (calculate_avg_spending_per_member): chi tiêu / số thẻ hiện hữu (EOP)
        "Avg_Spending_Per_Member": _per(F.col("spend_amt"), F.col("eop_members")),
        "Domestic_Spending_Amt": F.col("domestic_amt"),
        "XBorder_Spending_Amt": F.col("xborder_amt"),
        "Domestic_Rate": _pct("domestic_amt", "spend_amt"),
        "XBorder_Rate": _pct("xborder_amt", "spend_amt"),
        "POS_Spending_Amt": F.col("pos_amt"),
        "Online_Spending_Amt": F.col("online_amt"),
        "Offline_Rate": _pct("pos_amt", "spend_amt"),
        "Online_Rate": _pct("online_amt", "spend_amt"),
        "Revolving_Balance": F.col("revolving_balance"),
        "Revolving_Member": F.col("revolving_members"),
        "Revolving_Rate": _pct("revolving_members", "eop_members"),
        # quá hạn: số thẻ, dư nợ, tỷ lệ dư nợ quá hạn / tổng dư nợ
        "DPD_1P_Member": F.col("dpd_1p_members"),
        "DPD_1P_Balance": F.col("dpd_1p_balance"),
        "DPD_1P_Rate": _pct("dpd_1p_balance", "balance"),
        "DPD_10P_Member": F.col("dpd_10p_members"),
        "DPD_10P_Balance": F.col("dpd_10p_balance"),
        "DPD_10P_Rate": _pct("dpd_10p_balance", "balance"),
        "DPD_30P_Member": F.col("dpd_30p_members"),
        "DPD_30P_Balance": F.col("dpd_30p_balance"),
        "DPD_30P_Rate": _pct("dpd_30p_balance", "balance"),
        "NPL_90P_Member": F.col("npl_90p_members"),
        "NPL_90P_Balance": F.col("npl_90p_balance"),
        "NPL_90P_Rate": _pct("npl_90p_balance", "balance"),
    }

    # Bước 4: cột -> dòng (unpivot). Mỗi ngày: mảng các struct (metric_code, gold_value), rồi
    # explode trải mảng thành 1 dòng / chỉ tiêu
    metric_structs = []
    for code, value in metrics.items():
        metric_structs.append(
            F.struct(
                F.lit(code).alias("metric_code"),
                value.cast("decimal(24,4)").alias("gold_value"),
            )
        )
    exploded = x.select("as_of_date", F.explode(F.array(*metric_structs)).alias("m"))
    return exploded.select("as_of_date", "m.*")


def build_mart_card_overdue_daily(src: DataFrame) -> DataFrame:
    """silver.card_overdue_source -> gold.card_mart_overdue_daily (VND, chưa quy đổi USD).

    Grain: ngày x nhóm SP x sản phẩm x CN quản lý x CN bán x nhóm nợ. Nguồn cho dashboard
    Overdue (tỷ lệ quá hạn = sum(ovd_bal) / sum(port_bal), lọc theo CN quản lý).
    SUM vì file nguồn có thể có nhiều dòng cùng grain (dòng cộng dồn, xem CARD_OVERDUE ở
    silver_tables.py). Ví dụ 2 dòng cùng grain ovd_bal 30 và 20 -> 1 dòng ovd_bal 50.
    """
    rows = src.withColumnRenamed("report_dt", "as_of_date")
    grain = ["as_of_date", "product_type", "product_group", "product_name", "mng_br", "sal_br"]
    return rows.groupBy(*grain, "del_grp").agg(
        F.sum("port_acc").alias("port_acc"),  # số TK trong danh mục
        F.sum("ovd_acc").alias("ovd_acc"),  # số TK quá hạn
        F.sum("port_bal").alias("port_bal"),  # dư nợ danh mục
        F.sum("ovd_bal").alias("ovd_bal"),  # dư nợ quá hạn
    )
