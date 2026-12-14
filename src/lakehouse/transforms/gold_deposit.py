"""Gold cho dashboard Tiền gửi bán lẻ (DEPOSIT) - xem docs/deposit_dashboard.md.

Input chung: `fact_deposit_daily` của ngày báo cáo (1 dòng / tài khoản tiền gửi, xem
transforms/gold.py: build_fact_deposit_daily), dim_product, tỷ giá, chi nhánh, khách hàng.

    Mart                    Grain (1 dòng =)                               Nội dung
    dep_mart_trend          ngày x DIMS                                    số dư, bình quân từ
                                                                           đầu tháng, so sánh
                                                                           D-1 / M-1 / Y-1
    dep_mart_monthly        tháng x DIMS (tính tại as_of_date)             số dư cuối tháng,
                                                                           bình quân tháng
    dep_mart_by_tenor       TD / ISA x kỳ hạn x tiền tệ x chi nhánh        số dư, lãi suất bình
                                                                           quân gia quyền
    dep_mart_casa_customer  chi nhánh                                      KH cá nhân, CASA hoạt
                                                                           động / ngủ đông
    dep_mart_new_accounts   tháng mở x chi nhánh x sản phẩm                TK mở mới + luỹ kế năm

    DIMS = nhóm TK x lớp (CASA/TD/ISA) x tiền tệ x vùng x chi nhánh x quốc tịch

Quy ước so sánh (thống nhất mọi mart / dashboard):
    snapshot kỳ so sánh KHÔNG tồn tại -> NULL (không tự thay bằng 0)
    snapshot tồn tại nhưng không có tổ hợp dimension đó -> số dư 0 (đã tất toán / mới mở)

Đọc theo thứ tự: các hàm nhỏ ở đầu file -> `build_mart_deposit_trend` (mart chính) -> các mart
còn lại. Mỗi hàm `build_*` là 1 bảng Gold; pipelines/gold_steps.py: publish_deposit gọi chúng.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DIMS = ["account_group", "group_class", "currencycd", "region", "branchnbr", "nationality"]
# Kiểu tiền dùng chung cho mọi cột số dư / bình quân của các mart tiền gửi.
MONEY = "decimal(38,6)"
# Ba kỳ so sánh: d1 = ngày trước, m1 = cuối tháng trước, y1 = cuối năm trước
COMPARE_TAGS = ("d1", "m1", "y1")


# ================================================================ hàm nhỏ dùng chung
def _is_open_account() -> F.Column:
    """TK chưa tất toán: status khác CLOSED (status NULL -> NULL, không được tính là mở)."""
    return ~F.col("status").isin("CLOSED")


def _to_date(value) -> date:
    """'2026-11-01', date hoặc datetime -> date (lấy 10 ký tự đầu)."""
    return date.fromisoformat(str(value)[:10])


def _deposits_vnd(accounts: DataFrame, products: DataFrame, fx: DataFrame) -> DataFrame:
    """TK tiền gửi + nhóm TK / lớp (từ dim_product) + số dư quy đổi VND (tỷ giá cùng ngày).

    Input : accounts (1 dòng / TK, có product_type, currencycd, balance), products (dim_product),
            fx (tỷ giá của ngày: currencycd -> rate_to_vnd).
    Output: cột của accounts + account_group, group_class, rate_to_vnd, balance_vnd.
    """
    # dim_product dùng tên cột khác -> đổi tên cho khớp ngôn ngữ của mart tiền gửi
    deposit_products = products.filter("product_family = 'DEPOSIT'").select(
        F.col("prodcode").alias("product_type"),
        F.col("product_name").alias("account_group"),  # vd "Term Deposit"
        F.col("product_group").alias("group_class"),  # vd "1-CASA"
    )
    fx_rate = fx.select("currencycd", "rate_to_vnd")

    deposits = accounts.filter(F.col("product_type") != "LOAN")
    # LEFT JOIN: sản phẩm / tỷ giá thiếu -> cột NULL, tài khoản vẫn giữ (không mất số dư)
    deposits = deposits.join(deposit_products, "product_type", "left")
    deposits = deposits.join(fx_rate, "currencycd", "left")
    return deposits.withColumn("balance_vnd", F.col("balance") * F.col("rate_to_vnd"))


def customers_as_of(dim_customer: DataFrame, as_of_date: str) -> DataFrame:
    """Phiên bản KH có hiệu lực tại ngày báo cáo (SCD2 [valid_from, valid_to] đóng 2 đầu),
    thay cho is_current khi dựng lại lịch sử. Bảng không có cột SCD2 -> giữ nguyên."""
    if not {"valid_from", "valid_to"} <= set(dim_customer.columns):
        return dim_customer
    report_date = F.lit(as_of_date).cast("date")
    started = F.col("valid_from") <= report_date
    not_ended = F.col("valid_to").isNull() | (F.col("valid_to") >= report_date)
    return dim_customer.filter(started & not_ended)


def resolve_compare_dates(history_dates: list, as_of_date: str) -> dict[str, date | None]:
    """Ngày so sánh thực tế từ các ngày đã có dữ liệu (không bao giờ >= ngày báo cáo).

        d1 = ngày có dữ liệu liền trước
        m1 = ngày cuối có dữ liệu TRONG tháng trước
        y1 = ngày cuối có dữ liệu TRONG năm trước
    Không có -> None.

    Ví dụ: báo cáo 2026-11-03, đã có 2026-10-30, 2026-10-31, 2026-11-02
        -> d1 = 2026-11-02, m1 = 2026-10-31, y1 = None (chưa có dữ liệu năm 2025)
    """
    report_date = _to_date(as_of_date)
    past_dates = sorted({_to_date(x) for x in history_dates if _to_date(x) < report_date})

    last_day_prev_month = report_date.replace(day=1) - timedelta(days=1)
    dates_in_prev_month = [
        x
        for x in past_dates
        if (x.year, x.month) == (last_day_prev_month.year, last_day_prev_month.month)
    ]
    dates_in_prev_year = [x for x in past_dates if x.year == report_date.year - 1]

    return {
        "d1": past_dates[-1] if past_dates else None,
        "m1": max(dates_in_prev_month, default=None),
        "y1": max(dates_in_prev_year, default=None),
    }


def nation_group(col: str = "nationality") -> F.Column:
    """Mã quốc gia KH -> nhóm như cột NATION của deposit_summary (bộ lọc Nationality).

    VN -> VIETNAMESE; mọi mã quốc gia khác -> FOREIGN; trống / NULL -> OTHER.
    """
    code = F.upper(F.trim(F.col(col)))
    is_missing = code.isNull() | (code == "") | (code == "OTHER")
    return (
        F.when(is_missing, "OTHER")
        .when(code.isin("VN", "VIETNAMESE"), "VIETNAMESE")
        .otherwise("FOREIGN")
    )


def _add_region_and_nationality(
    deposits: DataFrame, branches: DataFrame, customers: DataFrame | None
) -> DataFrame:
    """Thêm 2 dimension còn thiếu của DIMS: `region` (theo chi nhánh của TK) và `nationality`
    (theo KH của TK; không biết -> 'OTHER')."""
    deposits = deposits.join(branches.select("branchnbr", "region"), "branchnbr", "left")

    if customers is None or "nationality" not in customers.columns:
        return deposits.withColumn("nationality", F.lit("OTHER"))

    # 1 dòng / KH, để JOIN không nhân bản tài khoản
    customer_nationality = customers.select(
        "customer_id", nation_group().alias("nationality")
    ).dropDuplicates(["customer_id"])
    deposits = deposits.join(customer_nationality, "customer_id", "left")
    return deposits.withColumn("nationality", F.coalesce("nationality", F.lit("OTHER")))


def _left_join_on_dims(left: DataFrame, right: DataFrame, values: dict[str, str]) -> DataFrame:
    """LEFT JOIN `right` vào `left` theo DIMS, so sánh null-safe (dimension có thể NULL).

    Tại sao không `left.join(right, DIMS)`: JOIN thường coi NULL != NULL, nên tổ hợp có region
    NULL sẽ không bao giờ khớp. `eqNullSafe` (<=> trong SQL) coi NULL <=> NULL là khớp.

    Cột dimension của `right` được đổi tên tạm (`_j_*`) rồi bỏ đi, nên kết quả giữ đúng cột của
    `left` và không có tên cột trùng. `values`: cột giá trị của `right` -> tên trong kết quả.
    """
    right_renamed = right.select(
        *[F.col(dim).alias(f"_j_{dim}") for dim in DIMS],
        *[F.col(src).alias(dst) for src, dst in values.items()],
    )
    same_dims = [left[dim].eqNullSafe(right_renamed[f"_j_{dim}"]) for dim in DIMS]
    joined = left.join(right_renamed, same_dims, "left")
    return joined.drop(*[f"_j_{dim}" for dim in DIMS])


# ================================================================ dep_mart_trend
def _snapshot_on(
    history: DataFrame, snapshot_date: date | None, value_cols: list[str]
) -> DataFrame | None:
    """Các dòng của mart trend tại `snapshot_date` (DIMS + `value_cols`); None nếu không có ngày.

    Bảng publish trước khi có cột giá trị -> thêm cột NULL để các kỳ có cùng schema.
    """
    if snapshot_date is None:
        return None
    for col_name in value_cols:
        if col_name not in history.columns:
            history = history.withColumn(col_name, F.lit(None).cast(MONEY))
    on_that_day = F.col("as_of_date") == F.lit(snapshot_date.isoformat()).cast("date")
    return history.filter(on_that_day).select(*DIMS, *value_cols)


@dataclass(frozen=True)
class _TrendHistory:
    """Lịch sử mart đã publish, rút gọn còn đúng ba thứ `build_mart_deposit_trend` cần.

    snapshots       tag ("d1" / "m1" / "y1") -> các dòng mart của ngày so sánh
                    (None = kỳ đó chưa có dữ liệu)
    compare_dates   tag -> ngày so sánh thực tế (vd "m1" -> 2026-10-31)
    avg_complete_at ngày -> MTD average của ngày đó có hợp lệ không (chuỗi ngày liên tục)
    """

    snapshots: dict[str, DataFrame | None]
    compare_dates: dict[str, date | None]
    avg_complete_at: dict[date, bool]

    @staticmethod
    def empty() -> _TrendHistory:
        """Chưa có lịch sử (lần chạy đầu): mọi kỳ so sánh = None."""
        no_snapshots = {"d1": None, "m1": None, "y1": None}
        no_dates = {"d1": None, "m1": None, "y1": None}
        return _TrendHistory(no_snapshots, no_dates, {})


def _read_trend_history(history: DataFrame | None, as_of_date: str) -> _TrendHistory:
    """Đọc lịch sử mart MỘT lần: ngày so sánh, cờ đủ ngày, và snapshot của từng kỳ.

    Chỉ đọc đúng ba snapshot D-1 / M-1 / Y-1 chứ không join với toàn bộ lịch sử.
    """
    if history is None:
        return _TrendHistory.empty()

    # bảng publish trước khi có các cột này -> thêm vào để schema khớp
    for col_name, col_type in (("branchnbr", "string"), ("nationality", "string")):
        if col_name not in history.columns:
            history = history.withColumn(col_name, F.lit(None).cast(col_type))

    past = history.filter(F.col("as_of_date") < F.lit(as_of_date).cast("date"))

    # Mỗi ngày đã publish: MTD average của ngày đó có hợp lệ không
    if "monthly_avg_complete" in past.columns:
        complete_flag = F.max(F.col("monthly_avg_complete").cast("int"))
    else:
        complete_flag = F.lit(None)  # bảng cũ chưa có cờ -> coi là chưa đủ ngày
    # 1 dòng / ngày đã publish (vài trăm dòng) -> collect về driver an toàn
    per_date = past.groupBy("as_of_date").agg(complete_flag.alias("complete")).collect()
    avg_complete_at = {row.as_of_date: bool(row.complete) for row in per_date}

    compare_dates = resolve_compare_dates(list(avg_complete_at), as_of_date)
    value_cols = ["balance_vnd", "monthly_avg_balance_vnd"]
    snapshots = {
        "d1": _snapshot_on(past, compare_dates["d1"], value_cols),
        "m1": _snapshot_on(past, compare_dates["m1"], value_cols),
        "y1": _snapshot_on(past, compare_dates["y1"], value_cols),
    }
    return _TrendHistory(snapshots, compare_dates, avg_complete_at)


def _aggregate_report_day(
    accounts: DataFrame,
    products: DataFrame,
    fx: DataFrame,
    branches: DataFrame,
    customers: DataFrame | None,
) -> DataFrame:
    """Số dư VND và số tài khoản đang mở của ngày báo cáo, gộp theo DIMS.

    Output: DIMS + balance_vnd + open_accounts (1 dòng / tổ hợp DIMS).
    """
    deposits = _deposits_vnd(accounts, products, fx)
    deposits = _add_region_and_nationality(deposits, branches, customers)
    return deposits.groupBy(*DIMS).agg(
        F.sum("balance_vnd").alias("balance_vnd"),
        F.sum(_is_open_account().cast("int")).alias("open_accounts"),
    )


def _key_universe(report_day: DataFrame, hist: _TrendHistory) -> DataFrame:
    """Tổ hợp dimension mà mart phải có dòng.

    = tổ hợp của hôm nay
    ∪ tổ hợp còn số dư ở D-1 / M-1 / Y-1 (khoản đã tất toán vẫn cần 1 dòng số dư 0, nếu không
      dashboard sẽ không thấy phần giảm)
    ∪ tổ hợp có MTD average ở D-1 (để bình quân tháng của tổ hợp đó vẫn cộng đủ).
    """
    keys = report_day.select(*DIMS)
    for tag in COMPARE_TAGS:
        snapshot = hist.snapshots[tag]
        if snapshot is None:
            continue
        still_relevant = F.col("balance_vnd") != 0
        if tag == "d1":
            has_mtd_avg = F.coalesce("monthly_avg_balance_vnd", F.lit(0)) != 0
            still_relevant = still_relevant | has_mtd_avg
        keys = keys.unionByName(snapshot.filter(still_relevant).select(*DIMS))
    return keys.distinct()


def _add_one_comparison(mart: DataFrame, tag: str, hist: _TrendHistory) -> DataFrame:
    """Thêm 4 cột cho 1 kỳ so sánh `tag` (vd "m1"):

        balance_vnd_<tag>           số dư của tổ hợp tại ngày so sánh
        monthly_avg_balance_<tag>   MTD average tại ngày so sánh
        comparison_date_<tag>       ngày so sánh thực tế
        diff_<tag>                  balance_vnd hôm nay - balance_vnd_<tag>

    Kỳ không có snapshot -> NULL (không thay bằng 0); có snapshot nhưng thiếu tổ hợp dimension
    -> số dư 0 (tài khoản đã tất toán hoặc mới mở). Xem "Quy ước so sánh" ở đầu file.
    """
    snapshot = hist.snapshots[tag]
    compare_date = hist.compare_dates[tag]

    if snapshot is None:
        mart = mart.withColumn(f"balance_vnd_{tag}", F.lit(None).cast(MONEY))
        mart = mart.withColumn(f"monthly_avg_balance_{tag}", F.lit(None).cast(MONEY))
    else:
        mart = _left_join_on_dims(
            mart,
            snapshot,
            {"balance_vnd": "_snap_balance", "monthly_avg_balance_vnd": "_snap_avg"},
        )
        mart = mart.withColumn(
            f"balance_vnd_{tag}", F.coalesce("_snap_balance", F.lit(0)).cast(MONEY)
        )
        # MTD average của kỳ so sánh chỉ dùng được khi chính ngày đó có chuỗi ngày đủ
        avg_usable = hist.avg_complete_at.get(compare_date, False)
        snapshot_avg = F.coalesce("_snap_avg", F.lit(0)) if avg_usable else F.lit(None)
        mart = mart.withColumn(f"monthly_avg_balance_{tag}", snapshot_avg.cast(MONEY))
        mart = mart.drop("_snap_balance", "_snap_avg")

    compare_date_text = compare_date.isoformat() if compare_date else None
    mart = mart.withColumn(f"comparison_date_{tag}", F.lit(compare_date_text).cast("date"))
    return mart.withColumn(f"diff_{tag}", F.col("balance_vnd") - F.col(f"balance_vnd_{tag}"))


def _add_mtd_average(mart: DataFrame, as_of_date: str, hist: _TrendHistory) -> DataFrame:
    """Bình quân từ đầu tháng, tính đệ quy từ ngày hôm trước:

        avg_T = (avg_{T-1} * (n - 1) + balance_T) / n,  n = ngày trong tháng của T

    Ví dụ ngày 3: avg_2 = 100, balance_3 = 130 -> avg_3 = (100 * 2 + 130) / 3 = 110.

    Cộng được qua mọi dimension vì mọi tổ hợp dùng chung mẫu số n. Chỉ hợp lệ khi chuỗi ngày
    liên tục từ ngày 1; đứt chuỗi -> NULL + monthly_avg_complete = false, KHÔNG lấy số dư cuối
    ngày thay (sẽ ra một con số trông hợp lý nhưng sai).
    """
    report_date = _to_date(as_of_date)
    day_of_month = report_date.day
    previous_date = hist.compare_dates["d1"]
    previous_is_yesterday = previous_date == report_date - timedelta(days=1)
    previous_avg_complete = hist.avg_complete_at.get(previous_date, False)
    chain_unbroken = previous_is_yesterday and previous_avg_complete

    if day_of_month == 1:
        # ngày đầu tháng: bình quân = số dư của chính ngày đó
        complete = True
        average = F.col("balance_vnd")
    elif chain_unbroken:
        complete = True
        previous_sum = F.col("monthly_avg_balance_d1") * (day_of_month - 1)
        average = (previous_sum + F.col("balance_vnd")) / day_of_month
    else:
        complete = False
        average = F.lit(None)

    mart = mart.withColumn("monthly_avg_balance_vnd", average.cast(MONEY))
    return mart.withColumn("monthly_avg_complete", F.lit(complete))


def _add_share_pct(mart: DataFrame) -> DataFrame:
    """Tỷ trọng trên tổng của ngày. Chỉ để tham khảo: dashboard KHÔNG cộng cột này mà tính lại
    từ balance_vnd, vì tỷ trọng không cộng được."""
    day_total = F.sum("balance_vnd").over(Window.partitionBy("as_of_date"))
    day_total_or_null = F.when(day_total != 0, day_total)  # tổng 0 -> NULL, tránh chia cho 0
    share = F.col("balance_vnd").cast("double") / day_total_or_null.cast("double") * 100
    return mart.withColumn("share_pct", share)


_TREND_COLUMNS = [
    "as_of_date",
    *DIMS,
    "balance_vnd",
    "open_accounts",
    "share_pct",
    "monthly_avg_balance_vnd",
    "monthly_avg_complete",
    # 4 cột cho mỗi kỳ so sánh d1, m1, y1
    *[
        col
        for tag in COMPARE_TAGS
        for col in (
            f"balance_vnd_{tag}",
            f"diff_{tag}",
            f"monthly_avg_balance_{tag}",
            f"comparison_date_{tag}",
        )
    ],
]


def build_mart_deposit_trend(
    accounts: DataFrame,
    products: DataFrame,
    fx: DataFrame,
    branches: DataFrame,
    as_of_date: str,
    history: DataFrame | None = None,
    customers: DataFrame | None = None,
) -> DataFrame:
    """dep_mart_trend của ngày T.

    Input : accounts = fact_deposit_daily của ngày T; `history` = các ngày đã publish của chính
            mart (chỉ đọc đúng snapshot D-1 / M-1 / Y-1); `customers` = KH hiệu lực tại T.
    Output: cột `_TREND_COLUMNS`, 1 dòng / tổ hợp DIMS. Khóa: (as_of_date, *DIMS).

    Đọc theo thứ tự các bước dưới đây; chi tiết từng bước ở docstring của hàm tương ứng.
    """
    # Bước 1: lịch sử -> ngày so sánh + snapshot D-1 / M-1 / Y-1
    hist = _read_trend_history(history, as_of_date)

    # Bước 2: số dư hôm nay theo DIMS
    report_day = _aggregate_report_day(accounts, products, fx, branches, customers)

    # Bước 3: danh sách tổ hợp phải có dòng, rồi gắn số dư hôm nay vào
    mart = _left_join_on_dims(
        _key_universe(report_day, hist),
        report_day,
        {"balance_vnd": "balance_vnd", "open_accounts": "open_accounts"},
    )
    # tổ hợp chỉ có ở kỳ so sánh -> hôm nay số dư 0, không phải NULL
    mart = mart.withColumn("balance_vnd", F.coalesce("balance_vnd", F.lit(0)).cast(MONEY))
    mart = mart.withColumn("open_accounts", F.coalesce("open_accounts", F.lit(0)).cast("long"))

    # Bước 4: so sánh D-1 / M-1 / Y-1
    for tag in COMPARE_TAGS:
        mart = _add_one_comparison(mart, tag, hist)

    # Bước 5: bình quân từ đầu tháng (cần monthly_avg_balance_d1 từ bước 4)
    mart = _add_mtd_average(mart, as_of_date, hist)

    # Bước 6: tỷ trọng. as_of_date phải có trước (window partition theo ngày)
    mart = mart.withColumn("as_of_date", F.lit(as_of_date).cast("date"))
    mart = _add_share_pct(mart)
    return mart.select(*_TREND_COLUMNS)


# ================================================================ dep_mart_monthly
def _to_monthly_shape(trend_rows: DataFrame) -> DataFrame:
    """Dòng của dep_mart_trend -> cột của dep_mart_monthly (1 dòng = 1 snapshot cuối tháng)."""
    return trend_rows.select(
        F.date_format("as_of_date", "yyyy-MM").alias("month_id"),
        F.col("as_of_date").alias("snapshot_date"),
        *DIMS,
        F.col("balance_vnd").alias("ending_balance_vnd"),
        "monthly_avg_balance_vnd",
        "monthly_avg_complete",
    )


def _past_months_from_trend_history(
    trend_history: DataFrame, first_day: str, current_month: str
) -> DataFrame:
    """Dựng các tháng trước từ lịch sử dep_mart_trend: mỗi tháng lấy ngày cuối có dữ liệu.

    Dùng khi chưa có dep_mart_monthly của ngày publish trước (lần đầu / sau nâng cấp).
    """
    in_range = (F.col("as_of_date") < F.lit(f"{current_month}-01").cast("date")) & (
        F.col("as_of_date") >= F.lit(first_day).cast("date")
    )
    history = trend_history.filter(in_range)
    # bảng trend cũ chưa có bình quân tháng -> thêm cột, đánh dấu chưa đủ ngày
    if "monthly_avg_complete" not in history.columns:
        history = history.withColumn("monthly_avg_balance_vnd", F.lit(None).cast(MONEY))
        history = history.withColumn("monthly_avg_complete", F.lit(False))

    # ngày cuối có dữ liệu của mỗi tháng
    last_date_per_month = history.groupBy(F.date_format("as_of_date", "yyyy-MM").alias("_m")).agg(
        F.max("as_of_date").alias("_d")
    )
    month_end_rows = history.join(
        last_date_per_month, history.as_of_date == last_date_per_month._d
    ).drop("_m", "_d")
    return _to_monthly_shape(month_end_rows)


def build_mart_deposit_monthly(
    trend_day: DataFrame,
    as_of_date: str,
    previous: DataFrame | None = None,
    trend_history: DataFrame | None = None,
) -> DataFrame:
    """dep_mart_monthly tại ngày T (as_of_date = T): từ tháng 1 năm trước đến tháng của T.

    Tháng hiện tại lấy snapshot T (không đọc ngày sau T). Tháng trước đó:
      - `previous` (mart tháng của ngày publish trước, cùng tháng hoặc tháng trước): sao chép
        tháng đã có -> chỉ tính lại tháng hiện tại (incremental);
      - không có `previous` (lần đầu / sau nâng cấp): dựng từ `trend_history` (snapshot cuối
        có dữ liệu mỗi tháng).
    Bình quân tháng chỉ có khi MTD avg của snapshot đó đủ ngày; không thay bằng số dư cuối.

    Khóa output: (as_of_date, month_id, *DIMS).
    """
    report_date = _to_date(as_of_date)
    first_day = date(report_date.year - 1, 1, 1).isoformat()  # 1/1 năm trước
    current_month = f"{report_date:%Y-%m}"

    # Bước 1: tháng hiện tại = snapshot của chính ngày T
    on_report_day = F.col("as_of_date") == F.lit(as_of_date).cast("date")
    current = _to_monthly_shape(trend_day.filter(on_report_day))

    # Bước 2: các tháng trước
    if previous is not None:
        earlier_months = (F.col("month_id") < current_month) & (F.col("month_id") >= first_day[:7])
        past = previous.filter(earlier_months).select(*current.columns)
    elif trend_history is not None:
        past = _past_months_from_trend_history(trend_history, first_day, current_month)
    else:
        past = None
    months = current if past is None else past.unionByName(current)

    # Bước 3: bình quân chưa đủ ngày -> NULL; cờ tháng đã đóng; ngày tính
    months = months.withColumn(
        "monthly_avg_balance_vnd",
        F.when(F.col("monthly_avg_complete"), F.col("monthly_avg_balance_vnd")),
    )
    months = months.withColumn(
        "is_month_closed", F.col("snapshot_date") == F.last_day("snapshot_date")
    )
    return months.withColumn("as_of_date", F.lit(as_of_date).cast("date"))


# ================================================================ dep_mart_by_tenor
def tenor_bucket_cols(col: str = "tenor_months") -> tuple[F.Column, F.Column]:
    """Kỳ hạn (tháng) -> (nhóm kỳ hạn, thứ tự sắp xếp), như cột TENNOR của bang5.

    tenor_months   nhóm      thứ tự
    [0, 1)         00-01M    1
    [1, 6)         01-06M    2
    [6, 12)        06-12M    3
    [12, 24)       12-24M    4
    >= 24          24M+      5
    """
    months = F.col(col)
    is_00_01m = (months >= 0) & (months < 1)
    is_01_06m = (months >= 1) & (months < 6)
    is_06_12m = (months >= 6) & (months < 12)
    is_12_24m = (months >= 12) & (months < 24)
    is_24m_plus = months >= 24

    bucket_name = (
        F.when(is_00_01m, "00-01M")
        .when(is_01_06m, "01-06M")
        .when(is_06_12m, "06-12M")
        .when(is_12_24m, "12-24M")
        .when(is_24m_plus, "24M+")
    )
    sort_order = (
        F.when(is_00_01m, 1)
        .when(is_01_06m, 2)
        .when(is_06_12m, 3)
        .when(is_12_24m, 4)
        .when(is_24m_plus, 5)
    )
    return bucket_name, sort_order


def build_mart_deposit_by_tenor(
    accounts: DataFrame,
    products: DataFrame,
    fx: DataFrame,
    as_of_date: str,
    branches: DataFrame | None = None,
) -> DataFrame:
    """Số dư và lãi suất của sản phẩm có kỳ hạn (TD / ISA, tenor_months > 0) theo nhóm kỳ hạn.

    CASA không thuộc biểu đồ này. Lãi suất (int_rate, dạng thập phân 0.05 = 5%/năm) bình quân
    gia quyền theo số dư: lưu tử số / mẫu số để cộng qua chi nhánh / vùng, không AVG các tỷ lệ
    đã tính. Ví dụ 2 TK: 100 tr ở 5% và 300 tr ở 7% -> (100*0.05 + 300*0.07) / 400 = 6.5%,
    còn AVG thường ra 6% (sai).

    Khóa output: (as_of_date, group_class, product_type, tenor_months, currencycd, branchnbr).
    """
    has_term = F.col("tenor_months") > 0
    deposits = _deposits_vnd(accounts, products, fx).filter(_is_open_account() & has_term)

    if branches is not None:
        deposits = deposits.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    else:
        deposits = deposits.withColumn("region", F.lit(None).cast("string"))

    bucket_name, sort_order = tenor_bucket_cols()
    deposits = deposits.withColumn("tenor_bucket", bucket_name)
    deposits = deposits.withColumn("tenor_sort_order", sort_order)

    by_tenor = deposits.groupBy(
        "group_class",
        "product_type",
        "tenor_months",
        "tenor_bucket",
        "tenor_sort_order",
        "currencycd",
        "region",
        "branchnbr",
    ).agg(
        F.count("*").alias("accounts"),
        F.sum("balance_vnd").alias("balance_vnd"),
        F.min("int_rate").alias("min_rate"),
        F.max("int_rate").alias("max_rate"),
        F.avg("int_rate").alias("avg_rate"),
        F.sum(F.col("int_rate") * F.col("balance_vnd")).alias("interest_weighted_numerator"),
        F.sum("balance_vnd").alias("interest_weighted_denominator"),
    )

    denominator = F.col("interest_weighted_denominator")
    denominator_or_null = F.when(denominator != 0, denominator)  # tránh chia cho 0
    by_tenor = by_tenor.withColumn(
        "weighted_rate", F.col("interest_weighted_numerator") / denominator_or_null
    )
    return by_tenor.withColumn("as_of_date", F.lit(as_of_date).cast("date"))


# ================================================================ dep_mart_casa_customer
def build_mart_casa_customer(
    accounts: DataFrame,
    products: DataFrame,
    customers: DataFrame,
    as_of_date: str,
    branches: DataFrame | None = None,
) -> DataFrame:
    """Khách hàng cá nhân theo chi nhánh: có / không có CASA, CASA hoạt động / ngủ đông.

    customers: KH hiệu lực tại as_of_date (customers_as_of). Mỗi KH đếm 1 lần ở chi nhánh của
    KH. 'CASA hoạt động' = có >= 1 TK CASA ACTIVE; 'ngủ đông' = có CASA nhưng không TK nào
    ACTIVE. active + dormant = casa; casa <= retail. Vùng lưu theo chi nhánh tại ngày đó.

    Khóa output: (as_of_date, branchnbr).
    """
    # Bước 1: mỗi KH có CASA -> có ít nhất 1 TK CASA ACTIVE không (has_active = 1 / 0)
    casa_products = products.filter("product_group = '1-CASA'").select(
        F.col("prodcode").alias("product_type")
    )
    casa_accounts = accounts.join(casa_products, "product_type").filter(_is_open_account())
    is_active = (F.col("status") == "ACTIVE").cast("int")
    casa_by_customer = casa_accounts.groupBy("customer_id").agg(
        F.max(is_active).alias("has_active")
    )

    # Bước 2: KH cá nhân (cust_type 'CN'), 1 dòng / KH
    retail_customers = (
        customers_as_of(customers, as_of_date)
        .filter("cust_type = 'CN'")
        .select("customer_id", "branchnbr")
        .dropDuplicates(["customer_id"])
    )

    # Bước 3: KH không có CASA -> has_active NULL sau LEFT JOIN
    customers_with_casa = retail_customers.join(casa_by_customer, "customer_id", "left")

    # Bước 4: đếm theo chi nhánh. count(cột) bỏ qua NULL -> chỉ đếm KH có CASA
    by_branch = customers_with_casa.groupBy("branchnbr").agg(
        F.count("*").alias("retail_customers"),
        F.count("has_active").alias("casa_customers"),
        F.sum(F.coalesce("has_active", F.lit(0))).alias("casa_active_customers"),
    )
    by_branch = by_branch.withColumn(
        "casa_dormant_customers", F.col("casa_customers") - F.col("casa_active_customers")
    )
    by_branch = by_branch.withColumn(
        "non_casa_customers", F.col("retail_customers") - F.col("casa_customers")
    )
    by_branch = by_branch.withColumn(
        "casa_penetration_pct", F.col("casa_customers") / F.col("retail_customers") * 100
    )
    by_branch = by_branch.withColumn("as_of_date", F.lit(as_of_date).cast("date"))

    if branches is not None:
        return by_branch.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    return by_branch.withColumn("region", F.lit(None).cast("string"))


# ================================================================ dep_mart_new_accounts
def build_mart_deposit_new_accounts(
    accounts: DataFrame, as_of_date: str | None = None, branches: DataFrame | None = None
) -> DataFrame:
    """TK mở mới theo tháng mở + luỹ kế trong năm (reset tháng 1), tại ngày as_of_date.

    Mỗi TK đếm 1 lần (bảng nguồn có thể giữ nhiều snapshot của cùng TK -> dedupe theo
    account_id, lấy open_date sớm nhất). Bỏ TK mở sau as_of_date. Giữ từ tháng 1 năm trước
    (tổng năm trước + luỹ kế năm nay cho Study Saving).

    Khóa output: (open_month, branchnbr, product_type); gold_steps thêm as_of_date.
    """
    deposits = accounts.filter(F.col("product_type") != "LOAN")

    # Bước 1: chỉ TK mở từ 1/1 năm trước đến ngày báo cáo
    if as_of_date:
        report_date = F.lit(as_of_date).cast("date")
        first_day = date(_to_date(as_of_date).year - 1, 1, 1).isoformat()
        deposits = deposits.filter(F.col("open_date") <= report_date)
        deposits = deposits.filter(F.col("open_date") >= F.lit(first_day).cast("date"))

    # Bước 2: 1 dòng / TK
    one_row_per_account = deposits.groupBy("account_id").agg(
        F.min("open_date").alias("open_date"),
        F.first("branchnbr", ignorenulls=True).alias("branchnbr"),
        F.first("product_type", ignorenulls=True).alias("product_type"),
    )

    # Bước 3: đếm TK mở mới theo tháng mở
    with_month = one_row_per_account.withColumn("open_month", F.date_format("open_date", "yyyy-MM"))
    per_month = with_month.groupBy("open_month", "branchnbr", "product_type").agg(
        F.count("*").alias("new_accounts")
    )

    # Bước 4: luỹ kế trong năm. Cửa sổ = cùng chi nhánh x sản phẩm x NĂM (4 ký tự đầu của
    # open_month), cộng dồn từ tháng 1 tới tháng hiện tại -> sang năm mới tự reset
    open_year = F.substring("open_month", 1, 4)
    year_to_date = (
        Window.partitionBy("branchnbr", "product_type", open_year)
        .orderBy("open_month")
        .rowsBetween(Window.unboundedPreceding, 0)
    )
    per_month = per_month.withColumn("new_accounts_ytd", F.sum("new_accounts").over(year_to_date))

    if branches is not None:
        return per_month.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    return per_month.withColumn("region", F.lit(None).cast("string"))
