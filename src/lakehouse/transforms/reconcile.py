"""Đối soát Gold với Silver / file tổng hợp của hệ thống nguồn, dùng ở gate Gold
(pipelines/gold_steps.py: `run_gate`).

    reconcile_card_kpi      KPI thẻ Gold vs file card_kpi nguồn, có dung sai theo loại chỉ tiêu
    deposit_reconciliation  tiền gửi Gold (dep_mart_daily) vs file deposit_summary
    totals_by               tổng nhiều chỉ tiêu theo 1 khoá (vd chi nhánh), giữ Decimal
    mismatched_keys         khoá (chi nhánh) lệch giữa 2 bên
    overdue_reconciliation  thẻ quá hạn Silver vs Gold, khớp tuyệt đối từng chi nhánh quản lý

Mọi phép so tiền dùng Decimal (lakehouse.common.money.as_money), không qua float.
"""

from __future__ import annotations

from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.common.money import as_money

# Lệch cho phép (đơn vị của chỉ tiêu) khi so chỉ tiêu tồn / số thẻ: file nguồn làm tròn.
STOCK_ABS_TOLERANCE = 1.0
# Chỉ tiêu dựa trên giao dịch: lệch tương đối cho phép (%), lý do xem chú thích TXN_BASED.
TXN_REL_TOLERANCE_PCT = 1.0
# Chỉ tiêu dạng tỷ lệ %: nguồn làm tròn 2 số lẻ -> cho lệch 0.01 điểm % (thêm 0.001 cho sai số).
RATE_TOLERANCE_PP = 0.011
# Tiền gửi so ở đơn vị triệu VND, nguồn làm tròn 2 số lẻ.
DEPOSIT_TOLERANCE_MIL_VND = 0.01
VND_PER_MILLION = 1_000_000


# Dung sai mặc định: chỉ tiêu tồn / số thẻ phải khớp tuyệt đối (sai lệch do làm tròn file nguồn
# <= 1 đơn vị). Chỉ tiêu dựa trên giao dịch cho lệch <= 1%: khi 2 giao dịch trùng txn_id,
# Silver đưa CẢ HAI vào quarantine (không biết bản nào đúng) còn hệ thống nguồn giữ bản đầu.
TXN_BASED = (
    "Using_",
    "Usage_",
    "_Spending_Amt",
    "Purchasing_Amt",
    "Cash_Advance_Amt",
    "Installment_Amt",
    "Flexi_Amt",
    "Avg_Spending",
    "Domestic_Rate",
    "XBorder_Rate",
    "Offline_Rate",
    "Online_Rate",
)


def reconcile_card_kpi(
    gold: DataFrame,
    source: DataFrame,
    abs_tol: float = STOCK_ABS_TOLERANCE,
    txn_rel_tol_pct: float = TXN_REL_TOLERANCE_PCT,
) -> DataFrame:
    """So từng chỉ tiêu thẻ Gold với file card_kpi của nguồn.

    Input : gold = (as_of_date, metric_code, gold_value) từ gold_cards.card_kpi_metrics,
            source = silver.card_kpi_source (trx_date, metric_code, metric_value, is_rate).
    Output: 1 dòng / (as_of_date, metric_code): gold_value, source_value, diff = gold - nguồn,
            diff_pct = |diff| / |nguồn| x 100 (NULL khi nguồn = 0), status theo thứ tự xét:
              MISSING_IN_GOLD   Gold không có chỉ tiêu này
              MISSING_IN_SOURCE nguồn không có
              MATCH             |diff| <= dung sai (tỷ lệ %: RATE_TOLERANCE_PP, khác: abs_tol)
              WITHIN_TOLERANCE  chỉ tiêu dựa trên giao dịch (TXN_BASED) và diff_pct <= 1%
              MISMATCH          còn lại
    Ví dụ: Total_Spending_Amt Gold 995, nguồn 1000 -> diff -5 > 1 nhưng 0.5% <= 1%
        -> WITHIN_TOLERANCE. EOP_Total Gold 995, nguồn 1000 -> MISMATCH (không phải TXN_BASED).
    """
    src = source.select(
        F.col("trx_date").alias("as_of_date"),
        "metric_code",
        F.col("metric_value").alias("source_value"),
        "is_rate",
    )
    # FULL JOIN: chỉ tiêu chỉ có ở 1 bên vẫn ra dòng (để báo MISSING_IN_...)
    both = gold.join(src, ["as_of_date", "metric_code"], "full")

    # Chỉ tiêu dựa trên giao dịch: tên mã chứa 1 trong các cụm của TXN_BASED
    is_txn = F.lit(False)
    for code_part in TXN_BASED:
        is_txn = is_txn | F.col("metric_code").contains(code_part)

    diff = F.col("gold_value") - F.col("source_value")
    diff_pct = F.when(F.col("source_value") != 0, F.abs(diff) / F.abs(F.col("source_value")) * 100)
    is_rate = F.coalesce(F.col("is_rate"), F.lit(False))  # chỉ có ở nguồn; thiếu -> không phải %
    tolerance = F.when(is_rate, F.lit(RATE_TOLERANCE_PP)).otherwise(abs_tol)

    status = F.when(F.col("gold_value").isNull(), "MISSING_IN_GOLD")
    status = status.when(F.col("source_value").isNull(), "MISSING_IN_SOURCE")
    status = status.when(F.abs(diff) <= tolerance, "MATCH")
    status = status.when(
        is_txn & (F.coalesce(diff_pct, F.lit(0)) <= txn_rel_tol_pct), "WITHIN_TOLERANCE"
    )
    status = status.otherwise("MISMATCH")

    return both.select(
        "as_of_date",
        "metric_code",
        "gold_value",
        "source_value",
        diff.alias("diff"),
        F.round(diff_pct, 4).alias("diff_pct"),
        status.alias("status"),
    )


def deposit_reconciliation(
    mart_deposit: DataFrame, deposit_summary: DataFrame, fx: DataFrame, group_of: dict[str, str]
) -> DataFrame:
    """Số dư tiền gửi Gold vs file deposit_summary của nguồn, đơn vị triệu VND.

    Input : mart_deposit = gold dep_mart_daily (số dư nguyên tệ theo branchnbr x product_type x
            currencycd), deposit_summary = silver.dep_summary_source, fx = tỷ giá,
            group_of = product_type -> ACCOUNT_GROUP (vd {"TD": "Term Deposit"}).
    Output: 1 dòng / (as_of_date, account_group, currencycd, branchnbr): gold_mil_vnd,
            source_mil_vnd, diff, status = MATCH / MISMATCH / MISSING_IN_GOLD /
            MISSING_IN_SOURCE. Gate Gold dừng ngày nếu có dòng khác MATCH.
    """
    # Bước 1: product_type -> account_group. create_map cần list phẳng [k1, v1, k2, v2, ...]
    map_entries = []
    for product_type, account_group in group_of.items():
        map_entries.append(F.lit(product_type))
        map_entries.append(F.lit(account_group))
    product_to_group = F.create_map(*map_entries)

    # Bước 2: Gold -> triệu VND, gộp về grain của file nguồn
    fx_rate = fx.select(F.col("rate_date").alias("as_of_date"), "currencycd", "rate_to_vnd")
    gold = mart_deposit.join(fx_rate, ["as_of_date", "currencycd"], "left")
    gold = gold.withColumn("account_group", product_to_group[F.col("product_type")])
    # Decimal: balance (decimal) x tỷ giá (decimal) / 10^6 (số nguyên) -> không qua double
    balance_mil_vnd = (F.col("balance") * F.col("rate_to_vnd") / F.lit(VND_PER_MILLION)).cast(
        "decimal(38,6)"
    )
    gold = gold.groupBy("as_of_date", "account_group", "currencycd", "branchnbr").agg(
        F.sum(balance_mil_vnd).alias("gold_mil_vnd")
    )

    # Bước 3: nguồn, đổi tên cột cho cùng grain
    source = deposit_summary.select(
        F.col("stnd_dt").alias("as_of_date"),
        "account_group",
        "currencycd",
        "branchnbr",
        F.col("balance_mil_vnd").alias("source_mil_vnd"),
    )

    # Bước 4: FULL JOIN -> thấy cả dòng chỉ có ở 1 bên
    grain = ["as_of_date", "account_group", "currencycd", "branchnbr"]
    joined = gold.join(source, grain, "full")
    diff = F.col("gold_mil_vnd") - F.col("source_mil_vnd")
    status = (
        F.when(F.col("gold_mil_vnd").isNull(), "MISSING_IN_GOLD")
        .when(F.col("source_mil_vnd").isNull(), "MISSING_IN_SOURCE")
        .when(F.abs(diff) <= DEPOSIT_TOLERANCE_MIL_VND, "MATCH")
        .otherwise("MISMATCH")
    )
    return joined.withColumn("diff", diff).withColumn("status", status)


OVD_MEASURES = ("port_acc", "ovd_acc", "port_bal", "ovd_bal")


def totals_by(df: DataFrame, key: str, measures: tuple[str, ...]) -> dict[str, dict]:
    """Cộng nhiều chỉ tiêu theo 1 khóa, trả về dict Python để so 2 bên.

    Output: {giá trị key: {measure: Decimal}}. Ví dụ key = "branchnbr", measures = ("_bal",):
            {"001": {"_bal": Decimal("1500.00")}, "002": {"_bal": Decimal("700.00")}}
    Một lần agg cho mọi chỉ tiêu. Số nhóm nhỏ (vài chục chi nhánh) nên collect về driver an
    toàn. Tiền giữ Decimal (as_money), không qua float.
    """
    sums = [F.sum(m).alias(m) for m in measures]
    rows = df.groupBy(key).agg(*sums).collect()

    totals = {}
    for row in rows:
        totals[row[key]] = {m: as_money(row[m], m) for m in measures}
    return totals


def mismatched_keys(silver: dict[str, dict], gold: dict[str, dict]) -> list[str]:
    """Các khóa (vd chi nhánh) có số liệu khác nhau giữa 2 bên, sắp xếp tăng dần.

    Khóa chỉ có ở 1 bên coi như bên kia = 0 ở mọi chỉ tiêu. Ví dụ:
        silver {"A": 100, "B": 50}   gold {"A": 150, "C": 0}
        -> A lệch (100 vs 150), B lệch (50 vs 0), C khớp (0 vs 0) -> ["A", "B"]
    Đúng tổng nhưng sai từng chi nhánh (A +50, B -50) vẫn bị bắt.
    """
    # Giá trị "không có" của 1 khóa: mọi chỉ tiêu xuất hiện ở 2 bên = 0
    all_measures = set()
    for values in (*silver.values(), *gold.values()):
        all_measures.update(values)
    zero = {m: Decimal(0) for m in all_measures}

    bad = []
    for k in set(silver) | set(gold):
        if silver.get(k, zero) != gold.get(k, zero):
            bad.append(str(k))
    return sorted(bad)


def overdue_reconciliation(silver: DataFrame, gold: DataFrame) -> dict[str, dict]:
    """Đối soát Silver (card_overdue_source, 1 ngày) vs Gold (card_mart_overdue_daily, cùng
    ngày): 4 chỉ tiêu OVD_MEASURES phải khớp TUYỆT ĐỐI cho TỪNG chi nhánh quản lý (mng_br),
    không chỉ tổng.

    Output: {measure: {"silver": tổng Silver, "gold": tổng Gold,
                       "bad_branches": [chi nhánh lệch], "match": True nếu không CN nào lệch}}
    Ví dụ ovd_bal: Silver {"001": 50, "002": 30}, Gold {"001": 50, "002": 20}
        -> {"silver": 80, "gold": 70, "bad_branches": ["002"], "match": False}.
    """
    # {chi nhánh: {measure: tổng}} cho cả 4 measure, mỗi bên 1 lần đọc
    silver_totals = totals_by(silver, "mng_br", OVD_MEASURES)
    gold_totals = totals_by(gold, "mng_br", OVD_MEASURES)

    out = {}
    for measure in OVD_MEASURES:
        # chỉ giữ measure đang xét: {chi nhánh: {measure: giá trị}}
        silver_by_branch = {}
        for branch, values in silver_totals.items():
            silver_by_branch[branch] = {measure: values[measure]}
        gold_by_branch = {}
        for branch, values in gold_totals.items():
            gold_by_branch[branch] = {measure: values[measure]}

        bad_branches = mismatched_keys(silver_by_branch, gold_by_branch)

        # tổng toàn hàng (Decimal, bắt đầu từ Decimal(0) để không lẫn int / float)
        silver_total = Decimal(0)
        for values in silver_by_branch.values():
            silver_total += values[measure]
        gold_total = Decimal(0)
        for values in gold_by_branch.values():
            gold_total += values[measure]

        out[measure] = {
            "silver": silver_total,
            "gold": gold_total,
            "bad_branches": bad_branches,
            "match": not bad_branches,
        }
    return out
