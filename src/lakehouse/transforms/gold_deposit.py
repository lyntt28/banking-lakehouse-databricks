"""Gold cho dashboard Tiền gửi bán lẻ (DEPOSIT) - xem docs/deposit_dashboard.md.

    dep_mart_trend          ngày x nhóm TK x lớp (CASA/TD/ISA) x tiền tệ x vùng x chi nhánh
                                x quốc tịch: số dư (stock), bình quân từ đầu tháng (MTD avg),
                                chênh lệch D-1 / M-1 / Y-1 + ngày so sánh thực tế
    dep_mart_monthly        tháng x cùng dimension (tính tại as_of_date): số dư cuối tháng
                                (tháng hiện tại = ngày báo cáo) + bình quân tháng
    dep_mart_by_tenor       TD / ISA theo kỳ hạn x chi nhánh: số dư, tử / mẫu lãi suất bình quân
                                gia quyền, min / max
    dep_mart_casa_customer  chi nhánh (+ vùng): KH cá nhân, CASA hoạt động / ngủ đông
    dep_mart_new_accounts   tháng mở x chi nhánh x sản phẩm: TK mở mới + luỹ kế trong năm

Quy ước so sánh (thống nhất mọi mart / dashboard):
    snapshot kỳ so sánh KHÔNG tồn tại -> NULL (không tự thay bằng 0)
    snapshot tồn tại nhưng không có tổ hợp dimension đó -> số dư 0 (đã tất toán / mới mở)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DIMS = ["account_group", "group_class", "currencycd", "region", "branchnbr", "nationality"]
# Kiểu tiền dùng chung cho mọi cột số dư / bình quân của các mart tiền gửi.
MONEY = "decimal(38,6)"
COMPARE_TAGS = ("d1", "m1", "y1")
# kỳ hạn (tháng) -> nhóm như cột TENNOR của bang5; biên: [lo, hi) theo tháng
TENOR_BUCKETS = [
    (1, "00-01M", 0, 1),
    (2, "01-06M", 1, 6),
    (3, "06-12M", 6, 12),
    (4, "12-24M", 12, 24),
    (5, "24M+", 24, None),
]


def _open() -> F.Column:
    return ~F.col("status").isin("CLOSED")


def _d(s: str) -> date:
    return date.fromisoformat(str(s)[:10])


def _deposits_vnd(accounts: DataFrame, products: DataFrame, fx: DataFrame) -> DataFrame:
    """TK tiền gửi + nhóm TK / lớp (từ dim_product) + số dư quy đổi VND (fx cùng ngày)."""
    p = products.filter("product_family = 'DEPOSIT'").select(
        F.col("prodcode").alias("product_type"),
        F.col("product_name").alias("account_group"),
        F.col("product_group").alias("group_class"),
    )
    rate = fx.select("currencycd", "rate_to_vnd")
    return (
        accounts.filter(F.col("product_type") != "LOAN")
        .join(p, "product_type", "left")
        .join(rate, "currencycd", "left")
        .withColumn("balance_vnd", F.col("balance") * F.col("rate_to_vnd"))
    )


def customers_as_of(dim_customer: DataFrame, as_of_date: str) -> DataFrame:
    """Phiên bản KH có hiệu lực tại ngày báo cáo (SCD2 [valid_from, valid_to] đóng 2 đầu),
    thay cho is_current khi dựng lại lịch sử. Bảng không có cột SCD2 -> giữ nguyên."""
    if not {"valid_from", "valid_to"} <= set(dim_customer.columns):
        return dim_customer
    d = F.lit(as_of_date).cast("date")
    return dim_customer.filter(
        (F.col("valid_from") <= d) & (F.col("valid_to").isNull() | (F.col("valid_to") >= d))
    )


def resolve_compare_dates(history_dates: list, as_of_date: str) -> dict[str, date | None]:
    """Ngày so sánh thực tế từ các ngày đã có dữ liệu (không bao giờ >= ngày báo cáo):
    d1 = ngày có dữ liệu liền trước; m1 = ngày cuối có dữ liệu TRONG tháng trước;
    y1 = ngày cuối có dữ liệu TRONG năm trước. Không có -> None."""
    t = _d(as_of_date)
    ds = sorted({_d(x) for x in history_dates if _d(x) < t})
    prev_m_end = t.replace(day=1) - timedelta(days=1)
    return {
        "d1": ds[-1] if ds else None,
        "m1": max(
            (x for x in ds if (x.year, x.month) == (prev_m_end.year, prev_m_end.month)),
            default=None,
        ),
        "y1": max((x for x in ds if x.year == t.year - 1), default=None),
    }


def _with_dims(dep: DataFrame, branches: DataFrame, customers: DataFrame | None) -> DataFrame:
    dep = dep.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    if customers is not None and "nationality" in customers.columns:
        nat = customers.select("customer_id", nation_group().alias("nationality")).dropDuplicates(
            ["customer_id"]
        )
        return dep.join(nat, "customer_id", "left").withColumn(
            "nationality", F.coalesce("nationality", F.lit("OTHER"))
        )
    return dep.withColumn("nationality", F.lit("OTHER"))


def nation_group(col: str = "nationality") -> F.Column:
    """Mã quốc gia KH -> nhóm như cột NATION của deposit_summary (bộ lọc Nationality).

    VN -> VIETNAMESE; mọi mã quốc gia khác -> FOREIGN; trống / NULL -> OTHER.
    """
    c = F.upper(F.trim(F.col(col)))
    return (
        F.when(c.isNull() | (c == "") | (c == "OTHER"), "OTHER")
        .when(c.isin("VN", "VIETNAMESE"), "VIETNAMESE")
        .otherwise("FOREIGN")
    )


def _snapshot(history: DataFrame, d: date | None, cols: list[str]) -> DataFrame | None:
    if d is None:
        return None
    h = history
    for c in cols:
        if c not in h.columns:
            h = h.withColumn(c, F.lit(None).cast(MONEY))
    return h.filter(F.col("as_of_date") == F.lit(d.isoformat()).cast("date")).select(*DIMS, *cols)


@dataclass(frozen=True)
class _TrendHistory:
    """Lịch sử mart đã publish, rút gọn còn đúng ba thứ `build_mart_deposit_trend` cần.

    snapshots       tag -> snapshot của ngày so sánh (None = kỳ đó chưa có dữ liệu)
    compare_dates   tag -> ngày so sánh thực tế
    avg_complete_at ngày -> MTD average của ngày đó có hợp lệ không (chuỗi ngày liên tục)
    """

    snapshots: dict[str, DataFrame | None]
    compare_dates: dict[str, date | None]
    avg_complete_at: dict[date, bool]

    @staticmethod
    def empty() -> _TrendHistory:
        none_per_tag: dict[str, None] = dict.fromkeys(COMPARE_TAGS)
        return _TrendHistory(dict(none_per_tag), dict(none_per_tag), {})


def _read_trend_history(history: DataFrame | None, as_of_date: str) -> _TrendHistory:
    """Đọc lịch sử mart MỘT lần: ngày so sánh, cờ đủ ngày, và snapshot của từng kỳ.

    Chỉ đọc đúng ba snapshot D-1 / M-1 / Y-1 chứ không join với toàn bộ lịch sử.
    """
    if history is None:
        return _TrendHistory.empty()
    # bảng publish trước khi có các cột này -> thêm vào để schema khớp
    for col, typ in (("branchnbr", "string"), ("nationality", "string")):
        if col not in history.columns:
            history = history.withColumn(col, F.lit(None).cast(typ))
    past = history.filter(F.col("as_of_date") < F.lit(as_of_date).cast("date"))
    complete_flag = (
        F.max(F.col("monthly_avg_complete").cast("int"))
        if "monthly_avg_complete" in past.columns
        else F.lit(None)
    )
    # 1 dòng / ngày đã publish (vài trăm dòng) -> collect về driver an toàn
    per_date = past.groupBy("as_of_date").agg(complete_flag.alias("complete")).collect()
    avg_complete_at = {r.as_of_date: bool(r.complete) for r in per_date}
    compare_dates = resolve_compare_dates(list(avg_complete_at), as_of_date)
    snapshots = {
        tag: _snapshot(past, compare_dates[tag], ["balance_vnd", "monthly_avg_balance_vnd"])
        for tag in COMPARE_TAGS
    }
    return _TrendHistory(snapshots, compare_dates, avg_complete_at)


def _left_join_on_dims(left: DataFrame, right: DataFrame, values: dict[str, str]) -> DataFrame:
    """LEFT JOIN `right` vào `left` theo DIMS, so sánh null-safe (dimension có thể NULL).

    Cột dimension của `right` được đổi tên tạm rồi bỏ đi, nên kết quả giữ đúng cột của `left`
    và không bao giờ có tên cột trùng. `values`: cột giá trị của `right` -> tên trong kết quả.
    """
    renamed = right.select(
        *[F.col(k).alias(f"_j_{k}") for k in DIMS],
        *[F.col(src).alias(dst) for src, dst in values.items()],
    )
    on = [left[k].eqNullSafe(renamed[f"_j_{k}"]) for k in DIMS]
    return left.join(renamed, on, "left").drop(*[f"_j_{k}" for k in DIMS])


def _aggregate_report_day(
    accounts: DataFrame,
    products: DataFrame,
    fx: DataFrame,
    branches: DataFrame,
    customers: DataFrame | None,
) -> DataFrame:
    """Số dư VND và số tài khoản đang mở của ngày báo cáo, gộp theo DIMS."""
    deposits = _with_dims(_deposits_vnd(accounts, products, fx), branches, customers)
    return deposits.groupBy(*DIMS).agg(
        F.sum("balance_vnd").alias("balance_vnd"),
        F.sum(_open().cast("int")).alias("open_accounts"),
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
            still_relevant = still_relevant | (F.coalesce("monthly_avg_balance_vnd", F.lit(0)) != 0)
        keys = keys.unionByName(snapshot.filter(still_relevant).select(*DIMS))
    return keys.distinct()


def _add_comparisons(mart: DataFrame, hist: _TrendHistory) -> DataFrame:
    """Thêm balance / monthly_avg / ngày so sánh / chênh lệch cho từng kỳ D-1, M-1, Y-1.

    Kỳ không có snapshot -> NULL (không thay bằng 0); có snapshot nhưng thiếu tổ hợp dimension
    -> số dư 0 (tài khoản đã tất toán hoặc mới mở). Xem "Quy ước so sánh" ở đầu file.
    """
    for tag in COMPARE_TAGS:
        snapshot = hist.snapshots[tag]
        compare_date = hist.compare_dates[tag]
        if snapshot is None:
            mart = mart.withColumn(f"balance_vnd_{tag}", F.lit(None).cast(MONEY)).withColumn(
                f"monthly_avg_balance_{tag}", F.lit(None).cast(MONEY)
            )
        else:
            # MTD average của kỳ so sánh chỉ dùng được khi chính ngày đó có chuỗi ngày đủ
            avg_usable = hist.avg_complete_at.get(compare_date, False)
            mart = (
                _left_join_on_dims(
                    mart,
                    snapshot,
                    {"balance_vnd": "_snap_balance", "monthly_avg_balance_vnd": "_snap_avg"},
                )
                .withColumn(f"balance_vnd_{tag}", F.coalesce("_snap_balance", F.lit(0)).cast(MONEY))
                .withColumn(
                    f"monthly_avg_balance_{tag}",
                    (F.coalesce("_snap_avg", F.lit(0)) if avg_usable else F.lit(None)).cast(MONEY),
                )
                .drop("_snap_balance", "_snap_avg")
            )
        mart = mart.withColumn(
            f"comparison_date_{tag}",
            F.lit(compare_date.isoformat() if compare_date else None).cast("date"),
        )
        mart = mart.withColumn(f"diff_{tag}", F.col("balance_vnd") - F.col(f"balance_vnd_{tag}"))
    return mart


def _add_mtd_average(mart: DataFrame, as_of_date: str, hist: _TrendHistory) -> DataFrame:
    """Bình quân từ đầu tháng, tính đệ quy từ ngày hôm trước:

        avg_T = (avg_{T-1} * (n - 1) + balance_T) / n,  n = ngày trong tháng của T

    Cộng được qua mọi dimension vì mọi tổ hợp dùng chung mẫu số n. Chỉ hợp lệ khi chuỗi ngày
    liên tục từ ngày 1; đứt chuỗi -> NULL + monthly_avg_complete = false, KHÔNG lấy số dư cuối
    ngày thay (sẽ ra một con số trông hợp lý nhưng sai).
    """
    report_date = _d(as_of_date)
    day_of_month = report_date.day
    previous_date = hist.compare_dates["d1"]
    chain_unbroken = previous_date == report_date - timedelta(days=1) and hist.avg_complete_at.get(
        previous_date, False
    )
    if day_of_month == 1:
        complete, average = True, F.col("balance_vnd")
    elif chain_unbroken:
        complete = True
        average = (
            F.col("monthly_avg_balance_d1") * (day_of_month - 1) + F.col("balance_vnd")
        ) / day_of_month
    else:
        complete, average = False, F.lit(None)
    return mart.withColumn("monthly_avg_balance_vnd", average.cast(MONEY)).withColumn(
        "monthly_avg_complete", F.lit(complete)
    )


def _add_share_pct(mart: DataFrame) -> DataFrame:
    """Tỷ trọng trên tổng của ngày. Chỉ để tham khảo: dashboard KHÔNG cộng cột này mà tính lại
    từ balance_vnd, vì tỷ trọng không cộng được."""
    day_total = F.sum("balance_vnd").over(Window.partitionBy("as_of_date"))
    return mart.withColumn(
        "share_pct",
        F.col("balance_vnd").cast("double")
        / F.when(day_total != 0, day_total).cast("double")
        * 100,
    )


_TREND_COLUMNS = [
    "as_of_date",
    *DIMS,
    "balance_vnd",
    "open_accounts",
    "share_pct",
    "monthly_avg_balance_vnd",
    "monthly_avg_complete",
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
    """Mart ngày T. `history` = các ngày đã publish của chính mart (chỉ đọc đúng snapshot
    D-1 / M-1 / Y-1, không join với toàn bộ lịch sử); `customers` = KH hiệu lực tại T.

    Đọc theo thứ tự các bước dưới đây; chi tiết từng bước ở docstring của hàm tương ứng.
    """
    hist = _read_trend_history(history, as_of_date)
    report_day = _aggregate_report_day(accounts, products, fx, branches, customers)

    mart = _left_join_on_dims(
        _key_universe(report_day, hist),
        report_day,
        {"balance_vnd": "balance_vnd", "open_accounts": "open_accounts"},
    )
    # tổ hợp chỉ có ở kỳ so sánh -> hôm nay số dư 0, không phải NULL
    mart = mart.withColumn(
        "balance_vnd", F.coalesce("balance_vnd", F.lit(0)).cast(MONEY)
    ).withColumn("open_accounts", F.coalesce("open_accounts", F.lit(0)).cast("long"))

    mart = _add_comparisons(mart, hist)
    mart = _add_mtd_average(mart, as_of_date, hist)
    # as_of_date phải có trước _add_share_pct (window partition theo ngày)
    mart = mart.withColumn("as_of_date", F.lit(as_of_date).cast("date"))
    return _add_share_pct(mart).select(*_TREND_COLUMNS)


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
    Bình quân tháng chỉ có khi MTD avg của snapshot đó đủ ngày; không thay bằng số dư cuối."""
    t = _d(as_of_date)
    start = date(t.year - 1, 1, 1).isoformat()
    month_now = f"{t:%Y-%m}"

    def shape(df: DataFrame) -> DataFrame:
        return df.select(
            F.date_format("as_of_date", "yyyy-MM").alias("month_id"),
            F.col("as_of_date").alias("snapshot_date"),
            *DIMS,
            F.col("balance_vnd").alias("ending_balance_vnd"),
            "monthly_avg_balance_vnd",
            "monthly_avg_complete",
        )

    cur = shape(trend_day.filter(F.col("as_of_date") == F.lit(as_of_date).cast("date")))
    if previous is not None:
        past = previous.filter((F.col("month_id") < month_now) & (F.col("month_id") >= start[:7]))
        past = past.select(*cur.columns)
    elif trend_history is not None:
        h = trend_history.filter(
            (F.col("as_of_date") < F.lit(f"{month_now}-01").cast("date"))
            & (F.col("as_of_date") >= F.lit(start).cast("date"))
        )
        if "monthly_avg_complete" not in h.columns:
            h = h.withColumn("monthly_avg_balance_vnd", F.lit(None).cast(MONEY)).withColumn(
                "monthly_avg_complete", F.lit(False)
            )
        last = h.groupBy(F.date_format("as_of_date", "yyyy-MM").alias("_m")).agg(
            F.max("as_of_date").alias("_d")
        )
        past = shape(h.join(last, h.as_of_date == last._d).drop("_m", "_d"))
    else:
        past = None
    out = cur if past is None else past.unionByName(cur)
    return (
        out.withColumn(
            "monthly_avg_balance_vnd",
            F.when(F.col("monthly_avg_complete"), F.col("monthly_avg_balance_vnd")),
        )
        .withColumn("is_month_closed", F.col("snapshot_date") == F.last_day("snapshot_date"))
        .withColumn("as_of_date", F.lit(as_of_date).cast("date"))
    )


def tenor_bucket_cols(col: str = "tenor_months") -> tuple[F.Column, F.Column]:
    lab, order = None, None
    for sort, name, lo, hi in TENOR_BUCKETS:
        cond = F.col(col) >= lo if hi is None else (F.col(col) >= lo) & (F.col(col) < hi)
        lab = F.when(cond, name) if lab is None else lab.when(cond, name)
        order = F.when(cond, sort) if order is None else order.when(cond, sort)
    return lab, order


def build_mart_deposit_by_tenor(
    accounts: DataFrame,
    products: DataFrame,
    fx: DataFrame,
    as_of_date: str,
    branches: DataFrame | None = None,
) -> DataFrame:
    """Chỉ sản phẩm có kỳ hạn (TD / ISA, tenor_months > 0; CASA không thuộc biểu đồ này).
    Lãi suất (int_rate, dạng thập phân 0.05 = 5%/năm) bình quân gia quyền theo số dư:
    lưu tử số / mẫu số để cộng qua chi nhánh / vùng, không AVG các tỷ lệ đã tính."""
    d = _deposits_vnd(accounts, products, fx).filter(_open() & (F.col("tenor_months") > 0))
    if branches is not None:
        d = d.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    else:
        d = d.withColumn("region", F.lit(None).cast("string"))
    lab, order = tenor_bucket_cols()
    d = d.withColumn("tenor_bucket", lab).withColumn("tenor_sort_order", order)
    return (
        d.groupBy(
            "group_class",
            "product_type",
            "tenor_months",
            "tenor_bucket",
            "tenor_sort_order",
            "currencycd",
            "region",
            "branchnbr",
        )
        .agg(
            F.count("*").alias("accounts"),
            F.sum("balance_vnd").alias("balance_vnd"),
            F.min("int_rate").alias("min_rate"),
            F.max("int_rate").alias("max_rate"),
            F.avg("int_rate").alias("avg_rate"),
            F.sum(F.col("int_rate") * F.col("balance_vnd")).alias("interest_weighted_numerator"),
            F.sum("balance_vnd").alias("interest_weighted_denominator"),
        )
        .withColumn(
            "weighted_rate",
            F.col("interest_weighted_numerator")
            / F.when(
                F.col("interest_weighted_denominator") != 0, F.col("interest_weighted_denominator")
            ),
        )
        .withColumn("as_of_date", F.lit(as_of_date).cast("date"))
    )


def build_mart_casa_customer(
    accounts: DataFrame,
    products: DataFrame,
    customers: DataFrame,
    as_of_date: str,
    branches: DataFrame | None = None,
) -> DataFrame:
    """customers: KH hiệu lực tại as_of_date (customers_as_of). Mỗi KH đếm 1 lần ở chi nhánh
    của KH. 'CASA hoạt động' = có >= 1 TK CASA ACTIVE; 'ngủ đông' = có CASA nhưng không TK nào
    ACTIVE. active + dormant = casa; casa <= retail. Vùng lưu theo chi nhánh tại ngày đó."""
    p = products.filter("product_group = '1-CASA'").select(F.col("prodcode").alias("product_type"))
    casa = (
        accounts.join(p, "product_type")
        .filter(_open())
        .groupBy("customer_id")
        .agg(F.max((F.col("status") == "ACTIVE").cast("int")).alias("has_active"))
    )
    retail = (
        customers_as_of(customers, as_of_date)
        .filter("cust_type = 'CN'")
        .select("customer_id", "branchnbr")
        .dropDuplicates(["customer_id"])
    )
    j = retail.join(casa, "customer_id", "left")
    out = (
        j.groupBy("branchnbr")
        .agg(
            F.count("*").alias("retail_customers"),
            F.count("has_active").alias("casa_customers"),
            F.sum(F.coalesce("has_active", F.lit(0))).alias("casa_active_customers"),
        )
        .withColumn(
            "casa_dormant_customers", F.col("casa_customers") - F.col("casa_active_customers")
        )
        .withColumn("non_casa_customers", F.col("retail_customers") - F.col("casa_customers"))
        .withColumn(
            "casa_penetration_pct", F.col("casa_customers") / F.col("retail_customers") * 100
        )
        .withColumn("as_of_date", F.lit(as_of_date).cast("date"))
    )
    if branches is not None:
        return out.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    return out.withColumn("region", F.lit(None).cast("string"))


def build_mart_deposit_new_accounts(
    accounts: DataFrame, as_of_date: str | None = None, branches: DataFrame | None = None
) -> DataFrame:
    """TK mở mới theo tháng mở + luỹ kế trong năm (reset tháng 1), tại ngày as_of_date.

    Mỗi TK đếm 1 lần (bảng nguồn có thể giữ nhiều snapshot của cùng TK -> dedupe theo
    account_id, lấy open_date sớm nhất). Bỏ TK mở sau as_of_date. Giữ từ tháng 1 năm trước
    (tổng năm trước + luỹ kế năm nay cho Study Saving)."""
    a = accounts.filter(F.col("product_type") != "LOAN")
    if as_of_date:
        a = a.filter(F.col("open_date") <= F.lit(as_of_date).cast("date"))
        start = date(_d(as_of_date).year - 1, 1, 1).isoformat()
        a = a.filter(F.col("open_date") >= F.lit(start).cast("date"))
    a = a.groupBy("account_id").agg(
        F.min("open_date").alias("open_date"),
        F.first("branchnbr", ignorenulls=True).alias("branchnbr"),
        F.first("product_type", ignorenulls=True).alias("product_type"),
    )
    m = (
        a.withColumn("open_month", F.date_format("open_date", "yyyy-MM"))
        .groupBy("open_month", "branchnbr", "product_type")
        .agg(F.count("*").alias("new_accounts"))
    )
    w = (
        Window.partitionBy("branchnbr", "product_type", F.substring("open_month", 1, 4))
        .orderBy("open_month")
        .rowsBetween(Window.unboundedPreceding, 0)
    )
    m = m.withColumn("new_accounts_ytd", F.sum("new_accounts").over(w))
    if branches is not None:
        m = m.join(branches.select("branchnbr", "region"), "branchnbr", "left")
    else:
        m = m.withColumn("region", F.lit(None).cast("string"))
    return m
