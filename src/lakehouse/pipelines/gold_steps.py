"""Các bước Gold của 1 ngày dữ liệu, mỗi bước 1 hàm (điều phối ở pipelines/gold.py):

    build_stage -> run_gate -> publish_dims -> publish_loan | publish_card | publish_deposit
                -> activate

- build_stage: dựng dim / fact / mart cần cho đối soát, đóng băng vào `gold_stage` (Staged).
- run_gate: đối soát trên bản stage; lệch -> GateFailed, bảng `gold` chưa bị đụng.
- publish_*: ghi THÊM dòng của batch vào `gold` (vô hình với người đọc cho tới khi kích hoạt).
  Mỗi hàm publish đúng các bảng khai báo cho nhánh đó trong control/gold_tables.py.
- activate: 1 dòng append vào ops.published_batches = người đọc thấy batch mới (nguyên tử).
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import date
from decimal import Decimal

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.common.delta_io import overwrite, overwrite_date
from lakehouse.common.money import as_money
from lakehouse.common.names import fq
from lakehouse.control import serving
from lakehouse.control.gold_tables import BY_NAME
from lakehouse.transforms import gold, gold_cards, gold_deposit, reconcile


class GateFailed(RuntimeError):
    """Gate đối soát chặn publish (dư nợ / KPI thẻ / tiền gửi / Overdue lệch). Lỗi nghiệp vụ:
    chạy lại vẫn lệch -> không retry; xem ops.recon_* và nguồn của ngày đó."""


# ---------------------------------------------------------------- ngữ cảnh 1 ngày
@dataclass
class DayContext:
    """Mọi thứ 1 bước cần để đọc / ghi bảng của ngày `day_s` trong batch `batch_id`.
    `day_s` là chuỗi 'YYYY-MM-DD' (truyền thẳng vào builder); `day_col` là cùng ngày dạng cột."""

    spark: SparkSession
    catalog: str
    day_s: str
    batch_id: str
    written: list[str] = field(default_factory=list)  # bảng gold đã publish (để kiểm tra)

    @property
    def day_col(self) -> Column:
        """`day_s` dạng cột date, để so sánh trong filter Spark."""
        return F.lit(self.day_s).cast("date")

    @property
    def year(self) -> int:
        return date.fromisoformat(self.day_s).year

    def silver(self, table: str) -> DataFrame:
        return self.spark.table(fq(self.catalog, "silver", table))

    def silver_day(self, table: str, date_col: str) -> DataFrame:
        return self.silver(table).filter(F.col(date_col) == self.day_col)

    def gold_name(self, table: str) -> str:
        return fq(self.catalog, "gold", table)

    def ops_name(self, table: str) -> str:
        return fq(self.catalog, "ops", table)

    def gold_exists(self, table: str) -> bool:
        return self.spark.catalog.tableExists(self.gold_name(table))

    def stage(self, df: DataFrame, table: str) -> DataFrame:
        """Ghi bản ứng viên vào gold_stage rồi đọc lại (đóng băng kết quả, thay cho cache:
        serverless không hỗ trợ cache)."""
        name = fq(self.catalog, "gold_stage", table)
        overwrite(df, name)
        return self.spark.table(name)

    def put(self, df: DataFrame, table: str) -> None:
        """Ghi THÊM dòng của batch vào bảng gold (chưa kích hoạt -> người đọc chưa thấy)."""
        serving.write_batch(
            df, self.catalog, table, self.batch_id, BY_NAME[table].merge_key, day_s=self.day_s
        )
        self.written.append(table)

    def candidate(self, table: str) -> DataFrame:
        """Bảng như SAU khi batch này được kích hoạt (để mart luỹ kế đọc lại Gold)."""
        return serving.candidate(self.spark, self.catalog, table, self.day_s, self.batch_id)

    def previous_snapshot(self, table: str) -> DataFrame | None:
        """Snapshot của ngày publish gần nhất TRƯỚC ngày này (mart tháng tính incremental);
        None nếu bảng chưa có / chưa có ngày nào trước."""
        if not self.gold_exists(table):
            return None
        prev = self.candidate(table).filter(F.col("as_of_date") < self.day_col)
        last = prev.agg(F.max("as_of_date")).first()[0]
        return None if last is None else prev.filter(F.col("as_of_date") == F.lit(last))


# ---------------------------------------------------------------- 1) build
@dataclass(frozen=True)
class Staged:
    """Kết quả build_stage: bản ứng viên đã đóng băng, dùng cho gate và publish."""

    dim_date: DataFrame
    dim_branch: DataFrame
    dim_product: DataFrame
    dim_customer: DataFrame
    loans_day: DataFrame  # silver.loan_snapshots của ngày (nguồn đối soát dư nợ)
    n_loans: int
    fact_loan: DataFrame
    n_fact_loan: int
    overdue: DataFrame
    accounts_day: DataFrame
    fx_day: DataFrame
    fact_deposit: DataFrame
    deposit_daily: DataFrame
    cards_day: DataFrame
    fact_card: DataFrame
    fact_card_txn: DataFrame
    card_daily: DataFrame
    card_overdue_src: DataFrame
    card_overdue: DataFrame


def build_stage(ctx: DayContext) -> Staged:
    """Dựng dim + fact + mart cần cho gate. Star schema: fact trước (grain chi tiết + khoá
    dim), mart tổng hợp đọc từ fact."""
    year = ctx.year
    first = ctx.silver("loan_snapshots").agg(F.min("as_of_date")).first()[0]
    dim_date = gold.build_dim_date(
        ctx.spark, min(str(first), f"{year - 1}-01-01"), f"{year + 1}-12-31"
    )
    dim_branch = gold.build_dim_branch(ctx.silver("ref_branches"))
    dim_product = ctx.stage(gold.build_dim_product(ctx.silver("ref_products")), "dim_product")
    dim_customer = ctx.stage(gold.build_dim_customer(ctx.silver("core_customers")), "dim_customer")

    # loan
    loans_day = ctx.silver_day("loan_snapshots", "as_of_date")
    fact_loan = ctx.stage(gold.build_fact_loan_daily(loans_day, dim_customer), "loan_fact_daily")
    overdue = ctx.stage(
        gold.build_mart_loan_overdue_daily(fact_loan, dim_product), "loan_mart_overdue_daily"
    )

    # deposit: snapshot TK đúng ngày (TK bị cách ly hôm nay vẫn còn dòng cũ trong silver,
    # với `_as_of_date` cũ -> lọc theo `_as_of_date` thì không lấy nhầm số dư hôm trước)
    accounts_day = ctx.silver_day("core_accounts", "_as_of_date")
    fx_day = ctx.silver_day("ref_fx_rates", "rate_date")
    fact_deposit = ctx.stage(
        gold.build_fact_deposit_daily(accounts_day, fx_day, dim_customer, ctx.day_s),
        "fact_deposit_daily",
    )
    deposit_daily = ctx.stage(
        gold.build_mart_deposit_daily(fact_deposit, ctx.day_s), "dep_mart_daily"
    )

    # card
    # 1. Silver của ngày: snapshot thẻ + sao kê cuối ngày
    cards_day = ctx.silver_day("card_master", "_as_of_date")
    statements_day = ctx.silver_day("card_statements_hist", "stnd_dt")
    # 2. fact: thẻ của ngày (kèm số dư sao kê) + giao dịch của ngày
    fact_card = ctx.stage(
        gold.build_fact_card_daily(cards_day, statements_day, dim_customer, ctx.day_s),
        "fact_card_daily",
    )
    card_txns_day = ctx.silver_day("card_transactions_hist", "_as_of_date")
    fact_card_txn = ctx.stage(
        gold.build_fact_card_transaction(card_txns_day, cards_day, dim_customer),
        "fact_card_transaction",
    )
    # 3. mart KPI ngày, đọc từ fact.
    #    Giao dịch: bỏ cột của thẻ (mart tự gắn DIMS từ thẻ, tránh trùng tên cột khi join).
    #    Sao kê: thẻ có số dư (= thẻ có sao kê), chỉ lấy cột mart cần.
    txns_for_mart = fact_card_txn.drop("branchnbr", "customer_id", "customer_sk")
    has_statement = F.col("outstanding_balance").isNotNull()
    statements_for_mart = fact_card.filter(has_statement).select(
        "card_no", "outstanding_balance", "revolving_balance", "dpd"
    )
    card_daily = ctx.stage(
        gold_cards.build_mart_card_kpi_daily(
            fact_card, txns_for_mart, statements_for_mart, ctx.day_s
        ),
        "card_mart_kpi_daily",
    )
    # 4. mart Overdue: gộp thẳng từ file overdue nguồn (đối soát lại với chính file này ở gate)
    card_overdue_src = ctx.silver_day("card_overdue_source", "report_dt")
    card_overdue = ctx.stage(
        gold_cards.build_mart_card_overdue_daily(card_overdue_src), "card_mart_overdue_daily"
    )

    return Staged(
        dim_date=dim_date,
        dim_branch=dim_branch,
        dim_product=dim_product,
        dim_customer=dim_customer,
        loans_day=loans_day,
        n_loans=loans_day.count(),
        fact_loan=fact_loan,
        n_fact_loan=fact_loan.count(),
        overdue=overdue,
        accounts_day=accounts_day,
        fx_day=fx_day,
        fact_deposit=fact_deposit,
        deposit_daily=deposit_daily,
        cards_day=cards_day,
        fact_card=fact_card,
        fact_card_txn=fact_card_txn,
        card_daily=card_daily,
        card_overdue_src=card_overdue_src,
        card_overdue=card_overdue,
    )


# ---------------------------------------------------------------- 2) gate
@dataclass(frozen=True)
class GateChecks:
    """Kết quả đối soát 1 ngày. Lưu dạng JSON cùng dòng kích hoạt (ops.published_batches)."""

    silver_balance: Decimal  # tổng dư nợ Silver (Decimal: tổng VND có thể > 2^53)
    gold_balance: Decimal  # tổng dư nợ Gold
    recon_card_bad: int = 0  # số chỉ tiêu KPI thẻ lệch (ops.recon_card_kpi)
    recon_deposit_bad: int = 0  # số dòng tiền gửi lệch (ops.recon_deposit)
    silver_loan_rows: int | None = None  # None = không đếm
    balance_bad_branches: list[str] = field(default_factory=list)
    recon_overdue_bad: list[str] = field(default_factory=list)  # chỉ tiêu Overdue lệch

    def as_dict(self) -> dict:
        return asdict(self)


def gate_errors(checks: GateChecks) -> list[str]:
    """Quyết định publish (thuần Python, test được không cần Spark)."""
    errors = []
    if checks.silver_loan_rows == 0:
        # 2 bên cùng rỗng thì "khớp", nhưng ngày báo cáo không có khoản vay nào là bất thường
        errors.append("Silver không có khoản vay nào trong ngày: không publish số 0")
    if checks.balance_bad_branches:
        errors.append(
            "Dư nợ Silver != Gold tại chi nhánh: " + ", ".join(checks.balance_bad_branches)
        )
    if checks.silver_balance != checks.gold_balance:
        errors.append(
            f"Dư nợ Silver ({checks.silver_balance:,.0f}) != Gold ({checks.gold_balance:,.0f})"
        )
    if checks.recon_card_bad:
        errors.append(
            f"Đối soát KPI thẻ lệch {checks.recon_card_bad} chỉ tiêu (ops.recon_card_kpi)"
        )
    if checks.recon_deposit_bad:
        errors.append(f"Đối soát tiền gửi lệch {checks.recon_deposit_bad} dòng (ops.recon_deposit)")
    if checks.recon_overdue_bad:
        errors.append("Đối soát Overdue Silver-Gold lệch: " + ", ".join(checks.recon_overdue_bad))
    return errors


def _loan_balance_checks(st: Staged) -> dict:
    """Dư nợ Silver = Gold: tổng toàn hàng và từng chi nhánh.

    Silver: silver.loan_snapshots của ngày, dư nợ VND = coalesce(ducuoiqd, ducuoi) (cùng công
    thức với balance_vnd của loan_fact_daily). Gold: SUM(portfolio_balance) của
    loan_mart_overdue_daily. Đặt cùng tên cột `_bal` cho 2 bên để dùng chung 1 hàm cộng.

    Decimal (không float): tổng dư nợ VND có thể > 2^53, float mất đơn vị lẻ và phép so bằng
    nhau không còn chính xác.
    Trả về dict đúng tên trường của GateChecks.
    """
    silver_balance = st.loans_day.withColumn("_bal", F.coalesce("ducuoiqd", "ducuoi"))
    gold_balance = st.overdue.withColumnRenamed("portfolio_balance", "_bal")

    # tổng toàn hàng
    silver_total = as_money(silver_balance.agg(F.sum("_bal")).first()[0])
    gold_total = as_money(gold_balance.agg(F.sum("_bal")).first()[0])

    # từng chi nhánh: đúng tổng nhưng lệch giữa chi nhánh (A +50, B -50) vẫn bị bắt
    silver_by_branch = reconcile.totals_by(silver_balance, "branchnbr", ("_bal",))
    gold_by_branch = reconcile.totals_by(gold_balance, "branchnbr", ("_bal",))
    bad_branches = reconcile.mismatched_keys(silver_by_branch, gold_by_branch)

    return {
        "silver_balance": silver_total,
        "gold_balance": gold_total,
        "silver_loan_rows": st.n_loans,
        "balance_bad_branches": bad_branches,
    }


def _card_kpi_bad(ctx: DayContext, st: Staged) -> int:
    """KPI thẻ Gold vs file KPI nguồn. Trả về số chỉ tiêu lệch (0 = khớp); chi tiết từng chỉ
    tiêu ghi ops.recon_card_kpi để tra lại. MATCH và WITHIN_TOLERANCE đều tính là khớp."""
    gold_metrics = gold_cards.card_kpi_metrics(st.card_daily)
    source_day = ctx.silver_day("card_kpi_source", "trx_date")
    recon = reconcile.reconcile_card_kpi(gold_metrics, source_day)
    overwrite_date(recon, ctx.ops_name("recon_card_kpi"), "as_of_date", ctx.day_s)

    # đếm từ bảng vừa ghi, không chạy lại phép đối soát lần nữa
    recon_today = ctx.spark.table(ctx.ops_name("recon_card_kpi")).filter(
        F.col("as_of_date") == ctx.day_col
    )
    is_ok = F.col("status").isin("MATCH", "WITHIN_TOLERANCE")
    return recon_today.filter(~is_ok).count()


def _deposit_bad(ctx: DayContext, st: Staged) -> int:
    """Tiền gửi Gold vs báo cáo deposit_summary nguồn. Trả về số dòng lệch (0 = khớp);
    chi tiết từng dòng ghi ops.recon_deposit để tra lại."""
    # product_type -> tên nhóm TK như cột ACCOUNT_GROUP của file nguồn (vd TD -> Term Deposit).
    # dim_product nhỏ (vài dòng) -> collect về driver an toàn
    deposit_products = st.dim_product.filter("product_family = 'DEPOSIT'").collect()
    group_of = {row.prodcode: row.product_name for row in deposit_products}

    source_day = ctx.silver_day("dep_summary_source", "stnd_dt")
    recon = reconcile.deposit_reconciliation(st.deposit_daily, source_day, st.fx_day, group_of)
    overwrite_date(recon, ctx.ops_name("recon_deposit"), "as_of_date", ctx.day_s)

    # đếm từ bảng vừa ghi, không chạy lại phép đối soát lần nữa
    recon_today = ctx.spark.table(ctx.ops_name("recon_deposit")).filter(
        F.col("as_of_date") == ctx.day_col
    )
    return recon_today.filter(F.col("status") != "MATCH").count()


def run_gate(ctx: DayContext, st: Staged) -> GateChecks:
    """Đối soát bản stage; lệch -> GateFailed. Trả về GateChecks (lưu cùng dòng kích hoạt).

    4 phép đối soát: dư nợ vay (Silver vs Gold), KPI thẻ (Gold vs file KPI nguồn), tiền gửi
    (Gold vs file deposit_summary), Overdue thẻ (Silver vs Gold, khớp tuyệt đối 4 chỉ tiêu
    Decimal / BIGINT theo từng chi nhánh quản lý).
    """
    overdue = reconcile.overdue_reconciliation(st.card_overdue_src, st.card_overdue)
    overdue_bad_measures = []  # vd ["ovd_bal"] nếu dư nợ quá hạn lệch ở ít nhất 1 chi nhánh
    for measure, result in overdue.items():
        if not result["match"]:
            overdue_bad_measures.append(measure)

    checks = GateChecks(
        **_loan_balance_checks(st),
        recon_card_bad=_card_kpi_bad(ctx, st),
        recon_deposit_bad=_deposit_bad(ctx, st),
        recon_overdue_bad=overdue_bad_measures,
    )
    errors = gate_errors(checks)
    if errors:
        raise GateFailed(f"Gate chặn publish {ctx.day_s}: {errors}")
    return checks


# ---------------------------------------------------------------- 3) publish
def publish_dims(ctx: DayContext, st: Staged) -> None:
    """Ghi dimension + bảng tham chiếu (dùng chung cho mọi nhánh vay / thẻ / tiền gửi)."""
    ctx.put(st.dim_date, "dim_date")
    ctx.put(st.dim_branch, "dim_branch")
    ctx.put(st.dim_product, "dim_product")
    ctx.put(st.dim_customer, "dim_customer")
    ctx.put(gold.build_ref_fx_rates(ctx.silver("ref_fx_rates")), "ref_fx_rates")
    ctx.put(gold.build_ref_targets(ctx.silver("ref_targets")), "ref_targets")


def publish_loan(ctx: DayContext, st: Staged) -> None:
    """Ghi 5 bảng Gold nhánh vay của ngày (danh sách ở control/gold_tables.py, nhánh "loan").

    loan_fact_daily và loan_mart_overdue_daily đã dựng + qua gate ở build_stage / run_gate.
    """
    # 1. fact dư nợ. Snapshot ngày: batch mới thay cả ngày -> khoản vay bị nguồn rút khỏi
    # file sửa biến mất khỏi Gold
    ctx.put(st.fact_loan, "loan_fact_daily")

    # 2. fact giao dịch tài khoản của ngày. accounts đọc cả bảng (không lọc ngày) để giao dịch
    # của TK không có trong snapshot hôm nay vẫn tìm được khách hàng
    fact_txn = gold.build_fact_transaction(
        ctx.silver_day("core_transactions", "_as_of_date"),
        ctx.silver("core_accounts"),
        st.dim_customer,
    )
    ctx.put(fact_txn, "core_fact_transaction")

    # 3. mart nợ quá hạn (đã qua gate)
    ctx.put(st.overdue, "loan_mart_overdue_daily")

    # 4. tỷ lệ nợ xấu + so sánh D-1 / M-1 / Y-1: cần lịch sử mart quá hạn, gồm cả ngày vừa ghi
    # ở bước 3 -> đọc candidate (bảng như sau khi batch này kích hoạt)
    npl_daily = gold.build_mart_npl_daily(ctx.candidate("loan_mart_overdue_daily"))
    ctx.put(npl_daily, "loan_mart_npl_daily")

    # 5. khách hàng 360: vay + tiền gửi của ngày + giao dịch 30 ngày (đọc candidate: có ngày nay)
    customer_360 = gold.build_mart_customer_360(
        st.dim_customer,
        ctx.candidate("loan_fact_daily"),
        st.accounts_day,
        ctx.candidate("core_fact_transaction"),
        ctx.day_s,
    )
    ctx.put(customer_360, "cust_mart_360")


def _card_monthly(ctx: DayContext, st: Staged) -> DataFrame:
    """Mart KPI thẻ tháng, chỉ tính lại tháng của ngày báo cáo: MTD từ mart ngày + giao dịch
    MTD (số thẻ dùng phải distinct); tháng trước chép từ mart tháng của ngày publish trước.
    Lần đầu / sau nâng cấp schema: dựng lại từ lịch sử (từ tháng 1 năm trước).

    Ví dụ ngày 20/11/2026: tháng 11 tính từ mart ngày 01/11..20/11 và giao dịch 01/11..20/11;
    tháng 01/2025..10/2026 chép từ mart tháng của lần publish trước.
    """
    month_start = F.trunc(ctx.day_col, "month")  # ngày 1 của tháng báo cáo
    from_month_start = (F.col("as_of_date") >= month_start) & (F.col("as_of_date") <= ctx.day_col)

    # 1. tháng hiện tại: mart ngày + số thẻ dùng distinct từ ngày 1 tới ngày báo cáo
    #    (candidate = dữ liệu đã kích hoạt + batch đang publish)
    daily_hist = ctx.candidate("card_mart_kpi_daily")
    month_daily = daily_hist.filter(from_month_start)
    txns_mtd = ctx.candidate("fact_card_transaction").filter(
        (F.col("txn_date") >= month_start) & (F.col("txn_date") <= ctx.day_col)
    )
    using_mtd = gold_cards.using_members_by_month(txns_mtd, st.cards_day, date_col="txn_date")

    # 2. các tháng trước: chép từ mart tháng của ngày publish trước (incremental)
    previous = ctx.previous_snapshot("card_mart_kpi_monthly")
    if previous is not None and "flow_complete" not in previous.columns:
        previous = None  # bảng cũ (trước nâng cấp) -> dựng lại từ lịch sử
    if previous is not None:
        return gold_cards.build_mart_card_kpi_monthly(
            month_daily, ctx.day_s, using_mtd=using_mtd, previous=previous
        )

    # 3. lần đầu: dựng các tháng trước từ lịch sử, từ ngày 1/1 năm trước tới hết tháng trước
    start = F.lit(f"{ctx.year - 1}-01-01").cast("date")
    history_daily = daily_hist.filter(
        (F.col("as_of_date") >= start) & (F.col("as_of_date") < month_start)
    )
    history_txns = ctx.silver("card_transactions_hist").filter(
        (F.col("_as_of_date") >= start) & (F.col("_as_of_date") < month_start)
    )
    history_using = gold_cards.using_members_by_month(history_txns, ctx.silver("card_master"))
    return gold_cards.build_mart_card_kpi_monthly(
        month_daily,
        ctx.day_s,
        using_mtd=using_mtd,
        previous=None,
        history_daily=history_daily,
        history_using=history_using,
    )


def publish_card(ctx: DayContext, st: Staged) -> None:
    """Ghi 7 bảng Gold thẻ của ngày (danh sách ở control/gold_tables.py, nhánh "card").

    Mart KPI ngày, 2 fact và mart Overdue đã dựng + qua gate ở build_stage / run_gate.
    """
    # 1. đã qua đối soát
    ctx.put(st.card_daily, "card_mart_kpi_daily")
    # 2. dim_card: bản mới nhất mỗi thẻ trên toàn bộ lịch sử card_master (SCD1)
    ctx.put(gold.build_dim_card(ctx.silver("card_master")), "dim_card")
    # 3. fact
    ctx.put(st.fact_card, "fact_card_daily")
    ctx.put(st.fact_card_txn, "fact_card_transaction")
    # 4. mart cho dashboard: cơ cấu chi tiêu + KPI tháng
    spend_mix = gold_cards.build_mart_card_spend_mix(st.fact_card_txn, ctx.day_s)
    ctx.put(spend_mix, "card_mart_spend_mix")
    ctx.put(_card_monthly(ctx, st), "card_mart_kpi_monthly")
    ctx.put(st.card_overdue, "card_mart_overdue_daily")


def publish_deposit(ctx: DayContext, st: Staged) -> None:
    """Ghi 7 bảng Gold tiền gửi của ngày (danh sách ở control/gold_tables.py, nhánh "deposit").

    fact_deposit_daily và dep_mart_daily đã dựng + qua gate ở build_stage / run_gate. Các mart
    dashboard (transforms/gold_deposit.py) dựng từ fact_deposit_daily ở đây.
    """
    # 1. fact + mart đã qua đối soát
    ctx.put(st.fact_deposit, "fact_deposit_daily")
    ctx.put(st.deposit_daily, "dep_mart_daily")

    branches = ctx.silver("ref_branches")
    customers = gold_deposit.customers_as_of(st.dim_customer, ctx.day_s)  # KH hiệu lực tại ngày

    # 2. trend: cần lịch sử của chính nó (D-1 / M-1 / Y-1). Lần đầu chưa có bảng -> None
    trend_hist = ctx.candidate("dep_mart_trend") if ctx.gold_exists("dep_mart_trend") else None
    trend = gold_deposit.build_mart_deposit_trend(
        st.fact_deposit,
        st.dim_product,
        st.fx_day,
        branches,
        ctx.day_s,
        history=trend_hist,
        customers=customers,
    )
    # stage = đóng băng kết quả: mart tháng ở bước 3 đọc lại trend, không tính lại cả plan
    trend = ctx.stage(trend, "dep_mart_trend")
    ctx.put(trend, "dep_mart_trend")

    # 3. tháng: incremental từ mart tháng của ngày publish trước (chỉ tính lại tháng hiện tại);
    # lần đầu / sau nâng cấp: dựng từ lịch sử dep_mart_trend
    previous = ctx.previous_snapshot("dep_mart_monthly")
    monthly = gold_deposit.build_mart_deposit_monthly(
        trend,
        ctx.day_s,
        previous=previous,
        trend_history=trend_hist if previous is None else None,
    )
    ctx.put(monthly, "dep_mart_monthly")

    # 4. kỳ hạn (TD / ISA)
    by_tenor = gold_deposit.build_mart_deposit_by_tenor(
        st.fact_deposit, st.dim_product, st.fx_day, ctx.day_s, branches
    )
    ctx.put(by_tenor, "dep_mart_by_tenor")

    # 5. khách hàng CASA
    casa_customer = gold_deposit.build_mart_casa_customer(
        st.fact_deposit, st.dim_product, customers, ctx.day_s, branches
    )
    ctx.put(casa_customer, "dep_mart_casa_customer")

    # 6. TK mở mới: đọc cả silver.core_accounts (mọi TK, không chỉ snapshot hôm nay) vì đếm
    # theo tháng mở từ 1/1 năm trước
    new_accounts = gold_deposit.build_mart_deposit_new_accounts(
        ctx.silver("core_accounts"), ctx.day_s, branches
    )
    ctx.put(new_accounts.withColumn("as_of_date", ctx.day_col), "dep_mart_new_accounts")


BRANCHES = {"loan": publish_loan, "card": publish_card, "deposit": publish_deposit}


# ---------------------------------------------------------------- 4) kích hoạt
def activate(ctx: DayContext, checks: GateChecks) -> None:
    """KÍCH HOẠT batch: từ commit này người đọc gold_serving thấy toàn bộ batch mới."""
    (
        ctx.spark.createDataFrame(
            [(ctx.day_s, ctx.batch_id, json.dumps(checks.as_dict(), default=str))],
            "as_of_date string, run_id string, checks string",
        )
        .select(
            F.col("as_of_date").cast("date"),
            "run_id",
            F.current_timestamp().alias("published_at"),
            "checks",
        )
        .write.format("delta")
        .mode("append")
        .saveAsTable(ctx.ops_name("published_batches"))
    )
