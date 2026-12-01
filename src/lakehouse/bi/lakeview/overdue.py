"""Dashboard Loan Overdue: chỉ sửa file này khi đổi dashboard này."""

from __future__ import annotations

from lakehouse.bi.lakeview import vega
from lakehouse.bi.lakeview.core import (
    BLUE,
    BLUE_D,
    LEAF,
    MULTI,
    ORANGE,
    ORANGE_D,
    USD_RATE,
    Dash,
    _q,
    kpi_cards_sql,
    lit,
)

# ============================================================ 2. OVERDUE (RAMC)
# Nguồn: gold.card_mart_overdue_daily (file credit_card_overdue_YYYYMMDD.txt), logic theo
# dashboard Chart.js gốc (đã xóa khỏi repo): tỷ lệ = sum(ovd_bal) / sum(port_bal),
# lọc chi nhánh theo mng_br, không lọc loại sản phẩm (All).
OVD_COLORS = {  # tông xanh lá "glossy" (theo ảnh mẫu người dùng duyệt), đường tỷ lệ vàng-xanh
    "amount": "#27ae60",
    "ratio": "#a4b82c",
    "fx": "#1e8449",
    "ratio_bar": "#ed8936",  # cam: Overdue Ratio by Product Groups
    "ticker": {"ratio": "#27ae60", "overdue": "#1e8449", "ending": "#2d3748"},
    "products": MULTI,
    "branch": "#27ae60",
}


DEBT_GROUPS = ["1-10", "11-90", "91-180", "181-360", "361+"]  # theo file nguồn (DEL_GRP)
DEBT_COLORS = dict(
    zip(DEBT_GROUPS, [LEAF, BLUE, ORANGE, BLUE_D, ORANGE_D], strict=True)
)  # nhóm nợ: xanh lá nhạt -> đậm (nhẹ -> nặng)
EXCLUDED_BRANCH = "000"  # bỏ CN hội sở (000, giả) khỏi Top 5 chi nhánh
BRANCH_MIN_OVERDUE_USD = 10_000  # API gốc: chỉ CN có dư nợ quá hạn > 10.000 USD


def overdue_sql(catalog: str) -> dict[str, str]:
    """SQL các dataset Overdue. Nguyên tắc: chọn ngày từ lịch báo cáo (nhỏ) TRƯỚC, rồi mới lọc
    đúng các snapshot cần đọc trong mart, rồi mới tổng hợp. Không quét lịch sử mart để tìm ngày.

    Lịch `gold_serving.overdue_report_calendar` chỉ chứa ngày có batch Overdue đã kích hoạt.
    Ngày báo cáo = ngày publish gần nhất <= :report_date (không bao giờ đọc tương lai).
    Tỷ lệ = sum(ovd_bal) / sum(port_bal) * 100 trên tử / mẫu đã tổng hợp (không cộng tỷ lệ);
    mẫu = 0 -> NULL. Kỳ so sánh không có dữ liệu -> NULL / '–', không coi là 0.
    USD = VND / tỷ giá USD gần nhất <= :report_date (cùng 1 tỷ giá cho mọi kỳ, như bản gốc)."""
    G = _q(catalog, "gold_serving")  # view batch đang dùng (lakehouse.control.serving)
    T, CAL = f"{G}.card_mart_overdue_daily", f"{G}.overdue_report_calendar"
    usd = USD_RATE.format(silver=_q(catalog, "silver"))
    # lịch: dòng của ngày báo cáo hiện tại (1 dòng) + tỷ giá
    cal = f"""
WITH cal AS (SELECT report_date, previous_date, previous_month_date, previous_year_date
             FROM {CAL} WHERE report_date <= :report_date),
cur AS (SELECT c.report_date, c.previous_date, c.previous_month_date, c.previous_year_date,
               {usd} AS usd
        FROM cal c WHERE c.report_date = (SELECT max(report_date) FROM cal))"""
    br = "(:branch = 'all' OR f.mng_br = :branch)"

    def agg(dates: str, extra_cols: str = "", extra_group: str = "") -> str:
        """Tổng hợp mart CHỈ trên tập ngày `dates` (CTE có cột d), có lọc chi nhánh."""
        return f"""
SELECT f.as_of_date{extra_cols}, sum(f.ovd_bal) AS ovd, sum(f.port_bal) AS port
FROM {T} f JOIN {dates} x ON f.as_of_date = x.d
WHERE {br}
GROUP BY f.as_of_date{extra_group}"""

    periods = (
        cal
        + f"""
, per AS (
  SELECT stack(4, 0, 'CURRENT', 'Current', report_date,
                  1, 'D1', 'vs Last Day', previous_date,
                  2, 'M1', 'vs Last Month', previous_month_date,
                  3, 'Y1', 'vs Last Year', previous_year_date) AS (ord, period, cmp, d)
  FROM cur),
v AS ({agg("(SELECT DISTINCT d FROM per WHERE d IS NOT NULL)")}),
k AS (
  SELECT per.ord, per.period, per.cmp, per.d AS actual_date, v.port AS port_bal, v.ovd AS ovd_bal,
         v.ovd / nullif(v.port, 0) * 100 AS overdue_ratio,
         v.ovd / cur.usd AS overdue_usd, v.port / cur.usd AS ending_balance_usd, cur.usd
  FROM per CROSS JOIN cur LEFT JOIN v ON v.as_of_date = per.d)"""
    )

    def arrow(e: str, places: int, unit: str = "") -> str:
        return (
            f"CASE WHEN {e} IS NULL THEN '–' ELSE concat(CASE WHEN {e} > 0 THEN '▲ ' "
            f"WHEN {e} < 0 THEN '▼ ' ELSE '▪ ' END, format_number(abs({e}), {places}), "
            f"'{unit}') END"
        )

    month_snaps = lambda cond: (  # noqa: E731
        f"""
, m AS (SELECT max(c.report_date) AS d FROM cal c, cur
        WHERE {cond} GROUP BY date_trunc('MONTH', c.report_date))"""
    )
    return {
        # 3 KPI + tỷ giá + ngày thực tế đang hiển thị (1 dòng: kỳ CURRENT)
        "ovd_kpi": periods
        + """
SELECT actual_date, usd AS fx_vnd_usd, overdue_ratio, overdue_usd,
       ending_balance_usd AS ending_usd
FROM k WHERE period = 'CURRENT'""",
        # D-1 / M-1 / Y-1: chênh lệch so với CURRENT + ngày thực tế của kỳ so sánh
        "ovd_compare": periods
        + f"""
, c AS (SELECT * FROM k WHERE period = 'CURRENT')
SELECT k.ord, k.period, k.actual_date,
       CASE WHEN k.actual_date IS NULL THEN k.cmp
            ELSE concat(k.cmp, ' (', date_format(k.actual_date, 'yyyy-MM-dd'), ')') END AS cmp,
       round(c.overdue_ratio - k.overdue_ratio, 2) AS ratio_pp,
       round(c.overdue_usd - k.overdue_usd, 0) AS overdue_usd,
       round(c.ending_balance_usd - k.ending_balance_usd, 0) AS ending_usd,
       {arrow("round(c.overdue_ratio - k.overdue_ratio, 2)", 2, " pp")} AS ratio_txt,
       {arrow("round(c.overdue_usd - k.overdue_usd, 0)", 0)} AS overdue_txt,
       {arrow("round(c.ending_balance_usd - k.ending_balance_usd, 0)", 0)} AS ending_txt
FROM k CROSS JOIN c WHERE k.period <> 'CURRENT'
ORDER BY k.ord""",
        # 5 ngày đã publish gần nhất <= ngày báo cáo (chọn ngày từ lịch, KHÔNG theo chi nhánh)
        "ovd_daily_trend": cal
        + f"""
, dd AS (SELECT c.report_date AS d FROM cal c ORDER BY c.report_date DESC LIMIT 5),
v AS ({agg("dd")})
SELECT date_format(dd.d, 'MM-dd') AS day, dd.d AS actual_date,
       v.ovd / cur.usd / 1000 AS overdue_k_usd,
       v.ovd / nullif(v.port, 0) * 100 AS overdue_ratio
FROM dd CROSS JOIN cur LEFT JOIN v ON v.as_of_date = dd.d
ORDER BY dd.d""",
        # 6 tháng tính cả tháng đang chọn: mỗi tháng 1 snapshot (ngày cuối có data, tháng hiện
        # tại = ngày báo cáo). Dư nợ là số dư (stock) -> KHÔNG cộng các ngày trong tháng.
        "ovd_monthly_trend": cal
        + month_snaps("c.report_date > last_day(add_months(cur.report_date, -6))")
        + f"""
, v AS ({agg("m")})
SELECT date_format(m.d, 'yyyy-MM') AS month, m.d AS actual_date,
       v.ovd / cur.usd / 1000 AS overdue_k_usd,
       v.ovd / nullif(v.port, 0) * 100 AS overdue_ratio
FROM m CROSS JOIN cur LEFT JOIN v ON v.as_of_date = m.d
ORDER BY m.d""",
        # Stacked bar: tháng 1 năm báo cáo -> tháng báo cáo; MỘT ngày chốt chung cho mọi nhóm
        # nợ trong tháng; bỏ nhóm '0' (không quá hạn).
        "ovd_debt_groups": cal
        + month_snaps("year(c.report_date) = year(cur.report_date)")
        + f"""
, v AS ({agg("m", ", f.del_grp", ", f.del_grp")})
SELECT date_format(v.as_of_date, 'yyyy-MM') AS month, v.as_of_date AS actual_date,
       v.del_grp, v.ovd / cur.usd / 1000 AS overdue_k_usd
FROM v CROSS JOIN cur
WHERE v.del_grp <> '0'
ORDER BY month, v.del_grp""",
        # Theo nhóm SP, snapshot hiện tại: amount (pie) + ratio
        "ovd_product": cal
        + f"""
, v AS ({
            agg(
                "(SELECT report_date AS d FROM cur)",
                ", initcap(lower(coalesce(f.product_group, 'Other'))) AS pg",
                ", initcap(lower(coalesce(f.product_group, 'Other')))",
            )
        })
SELECT pg AS product_group, ovd / cur.usd / 1000 AS overdue_k_usd,
       ovd / nullif(port, 0) * 100 AS overdue_ratio
FROM v CROSS JOIN cur""",
        "ovd_product_top5": cal
        + f"""
, v AS ({
            agg(
                "(SELECT report_date AS d FROM cur)",
                ", initcap(lower(coalesce(f.product_group, 'Other'))) AS pg",
                ", initcap(lower(coalesce(f.product_group, 'Other')))",
            )
        })
SELECT pg AS product_group, ovd / nullif(port, 0) * 100 AS overdue_ratio
FROM v WHERE port > 0
ORDER BY overdue_ratio DESC, product_group LIMIT 5""",
        # Treemap chi nhánh của API gốc: bỏ CN hội sở 000, overdue > 10.000 USD, Top 5 theo tỷ lệ
        "ovd_branch_top5": cal
        + f"""
, v AS ({agg("(SELECT report_date AS d FROM cur)", ", f.mng_br", ", f.mng_br")})
SELECT v.mng_br AS branch, v.ovd / cur.usd AS overdue_usd,
       v.ovd / cur.usd / 1000 AS overdue_k_usd,
       v.ovd / nullif(v.port, 0) * 100 AS overdue_ratio
FROM v CROSS JOIN cur
WHERE v.mng_br <> '{EXCLUDED_BRANCH}' AND v.ovd / cur.usd > {BRANCH_MIN_OVERDUE_USD}
ORDER BY overdue_ratio DESC, branch LIMIT 5""",
        # danh sách CN: chỉ đọc snapshot publish mới nhất (không quét toàn lịch sử)
        "ovd_branch_options": f"""
SELECT 'all' AS branch UNION ALL
SELECT DISTINCT mng_br FROM {T}
WHERE as_of_date = (SELECT max(report_date) FROM {CAL}) AND mng_br IS NOT NULL""",
    }


def _with_kpi_cards(sql: dict[str, str]) -> dict[str, str]:
    """Thẻ KPI (Custom Viz): giá trị từ ovd_kpi + chênh lệch D-1 / M-1 / Y-1 từ ovd_compare."""
    cols = [
        ("overdue_ratio", "ratio_pp", "Overdue Ratio", ".2f", " pp", ".2f"),
        ("overdue_usd", "overdue_usd", "Overdue Balance (USD)", ",.0f", "", ",.0f"),
        ("ending_usd", "ending_usd", "Ending Balance (USD)", ",.0f", "", ",.0f"),
    ]
    piv = ", ".join(
        f"max(CASE WHEN period = '{p}' THEN {d} END) AS {d}_{p}"
        for _, d, *_ in cols
        for p in ("D1", "M1", "Y1")
    )
    sql["ovd_kpi_cards"] = kpi_cards_sql(
        {"k": sql["ovd_kpi"], "c": f"SELECT {piv} FROM ({sql['ovd_compare']})"},
        [
            {
                "kpi": lit(v),
                "title": lit(t),
                "value": f"k.{v}",
                "value_fmt": lit(vf),
                "cmp1": f"c.{d}_D1",
                "cmp1_label": lit("vs Last Day"),
                "cmp2": f"c.{d}_M1",
                "cmp2_label": lit("vs Last Month"),
                "cmp3": f"c.{d}_Y1",
                "cmp3_label": lit("vs Last Year"),
                "cmp_unit": lit(u),
                "cmp_fmt": lit(cf),
                "note1": "concat('Report date ', date_format(k.actual_date, 'yyyy-MM-dd'))",
                "note2": "concat('FX ', format_number(k.fx_vnd_usd, 0), ' VND/USD')",
            }
            for v, d, t, vf, u, cf in cols
        ],
    )
    return sql


def overdue_dashboard(catalog: str) -> dict:
    d = Dash("overdue", "Card Overdue Tracking")
    d.glossy_style()  # phong cách chung (core.Dash.glossy_style)
    d.param("report_date", "Report date", "DATE", "now/d")
    d.param("branch", "Branch", "STRING", "all")
    sql = _with_kpi_cards(overdue_sql(catalog))
    rb = ["report_date", "branch"]
    titles = {
        "ovd_kpi": "KPI (current) + FX",
        "ovd_compare": "KPI vs Last Day / Month / Year",
        "ovd_daily_trend": "Overdue Trend (Last 5 Days)",
        "ovd_monthly_trend": "Overdue Trend (Monthly)",
        "ovd_debt_groups": "Overdue Amount by Debt Groups",
        "ovd_product": "Overdue by Product Groups",
        "ovd_product_top5": "Overdue Ratio by Product Groups - Top5",
        "ovd_branch_top5": "Overdue by Branch - Top5",
        "ovd_kpi_cards": "KPI cards (Custom Viz)",
    }
    ds = {n: d.dataset(n, t, sql[n], rb) for n, t in titles.items()}
    ds_br = d.dataset("ovd_branch_options", "Branch options", sql["ovd_branch_options"], [])

    c = OVD_COLORS
    d.text("# RETAIL LOAN OVERDUE TRACKING", 0, 0, 3, 2)
    d.custom_viz(
        ds["ovd_kpi"], "", vega.stat_tile("fx_vnd_usd", "FX (VND/USD)", c["fx"]), 3, 0, 1, 2
    )
    # Thẻ KPI (Custom Viz): giá trị + 3 dòng so sánh D-1 / M-1 / Y-1 xanh / đỏ (thay ô + bảng)
    for i, (kpi, key, bad) in enumerate(
        [
            ("overdue_ratio", "ratio", True),
            ("overdue_usd", "overdue", True),
            ("ending_usd", "ending", False),
        ]
    ):
        d.custom_viz(
            ds["ovd_kpi_cards"],
            "",
            vega.kpi_card(
                kpi,
                c["ticker"][key],
                lower_is_better=bad,
                stacked=True,
                notes=False,
                center_head=True,
                compact=True,
            ),
            2 * i,
            2,
            2,
            4,
        )
    # Custom Viz: cột (trục trái) + đường tỷ lệ (trục phải) có nhãn, 2 biểu đồ rộng bằng nhau
    trends = [
        ("ovd_daily_trend", "Overdue Trend (Last 5 Days)", "day"),
        ("ovd_monthly_trend", "Overdue Trend (Monthly)", "month"),
    ]
    for i, (name, title, cat) in enumerate(trends):
        d.custom_viz(
            ds[name],
            title,
            vega.dual_axis_combo(
                cat,
                "overdue_k_usd",
                "overdue_ratio",
                "Overdue Amount (1000 USD)",
                "Overdue Ratio (%)",
                c["amount"],
                c["ratio"],
                glossy=True,
            ),
            3 * i,
            6,
            3,
            7,
        )
    d.custom_viz(
        ds["ovd_debt_groups"],
        "Overdue Amount by Debt Groups",
        vega.bars(
            "month",
            "overdue_k_usd",
            "del_grp",
            DEBT_COLORS,
            layout="stack",
            y_title="Overdue Amount (1000 USD)",
            glossy=True,
        ),
        0,
        13,
        6,
        7,
    )
    # product-groups-grid 1fr 1fr
    d.custom_viz(
        ds["ovd_product"],
        "Overdue Amount by Product Groups",
        vega.donut("product_group", "overdue_k_usd", palette=c["products"], glossy=True, big=True),
        0,
        20,
        3,
        7,
    )
    d.custom_viz(
        ds["ovd_product_top5"],
        "Overdue Ratio by Product Groups",
        vega.bars(
            "product_group",
            "overdue_ratio",
            color=c["ratio_bar"],
            horizontal=True,
            labels=True,
            fmt=".2f",
            sort_desc=True,
            y_title="Overdue Ratio (%)",
            glossy=True,
            big=True,
        ),
        3,
        20,
        3,
        7,
    )
    # Treemap gốc -> bar ngang Top 5 (Lakeview: giữ nguyên quy tắc nghiệp vụ, xem overdue_sql)
    d.custom_viz(
        ds["ovd_branch_top5"],
        "Top 5 Branches by Overdue Ratio",
        vega.bars(
            "branch",
            "overdue_ratio",
            color=c["amount"],
            horizontal=True,
            labels=True,
            fmt=".2f",
            sort_desc=True,
            y_title="Overdue Ratio (%)",
            glossy=True,
            big=True,
        ),
        0,
        27,
        3,
        7,
    )
    d.custom_viz(
        ds["ovd_branch_top5"],
        "Top 5 Branches - Overdue Amount",
        vega.bars(
            "branch",
            "overdue_k_usd",
            color=c["amount"],
            horizontal=True,
            labels=True,
            sort_desc=True,
            y_title="Overdue Amount (1000 USD)",
            glossy=True,
            big=True,
        ),
        3,
        27,
        3,
        7,
    )
    d.param_filter("report_date", "Report date", "filter-date-picker", 4, 0)
    d.param_filter(
        "branch", "Branch", "filter-single-select", 5, 0, options_ds=ds_br, options_col="branch"
    )
    return d.to_json()
