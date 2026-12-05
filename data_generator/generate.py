"""Sinh dữ liệu core banking GIẢ LẬP (không có thông tin KH thật) cho project Lakehouse.

Mỗi ngày 1 thư mục: <out>/<table>/as_of_date=YYYY-MM-DD/<file>

Bảng chi tiết (Bronze -> Silver -> Gold):
    branches, products         : danh mục (chỉ ngày đầu)
    customers                  : snapshot, ~3% KH đổi tỉnh/segment/SĐT mỗi ngày (test SCD2)
    accounts                   : tiền gửi + tài khoản vay (acctnbr của loans = account_id)
    loans                      : layout file dư nợ - cột tiếng Việt, ngày MM/DD/YYYY
    transactions               : giao dịch tài khoản (JSON lines)
    cards, card_transactions,  : thẻ tín dụng (MCC, merchant, kênh, trong nước/nước ngoài),
    card_statements              dư nợ thẻ, DPD
    insurance_policies         : hợp đồng bảo hiểm -> label cho ML cross-sell
    targets, fx_rates          : chỉ tiêu kế hoạch theo chi nhánh x kỳ, tỷ giá về VND

File tổng hợp để đối soát (tính từ bản ghi hợp lệ):
    card_kpi                   : 9 file KPI thẻ dạng dọc (tab, số có dấu phẩy, tỷ lệ %)
    deposit_summary            : số dư tiền gửi theo nhóm TK x chi nhánh (layout deposit_summary)
    card_overdue               : nợ quá hạn thẻ theo nhóm SP x chi nhánh x nhóm nợ
                                 (layout credit_card_overdue_YYYYMMDD.txt, dashboard Overdue)

Lỗi cài cố ý (~2% mỗi loại, dưới ngưỡng dừng Job 5%): xem docstring từng module.

Chạy:  python -m data_generator.generate --out ./data/landing --start-date 2026-11-01 --days 3
Demo Overdue (13 snapshot cuối tháng + 30 ngày gần nhất, đủ cho D-1 / M-1 / Y-1, Monthly,
Last 5 Days, Debt Group theo năm):
       python -m data_generator.generate --start-date 2026-10-30 --days 30 --history-months 13
Demo Retail Deposit (30 ngày daily phủ sang tháng trước + cuối tháng từ tháng 1 năm trước):
       python -m data_generator.generate --start-date 2026-10-30 --days 30 \
           --history-from-prev-january
Đây là cấu hình dữ liệu DEMO, không phải chính sách retention production; dữ liệu đủ từng ngày
vẫn chạy được (dashboard tự chọn ngày từ lịch báo cáo).
"""

from __future__ import annotations

import argparse
import random
from dataclasses import dataclass, fields
from datetime import date, timedelta
from pathlib import Path

from data_generator import cards as cd
from data_generator import core
from data_generator import reference as ref
from data_generator import summaries as sm
from data_generator.common import BRANCHES, USD_RATE, write_csv, write_jsonl


@dataclass
class Sizes:
    customers: int = 20_000
    accounts: int = 30_000  # tài khoản tiền gửi (chưa tính TK vay)
    loans: int = 12_000
    txns_per_day: int = 100_000
    # Mốc cuối tháng sinh span (28-31) lần số này -> ~1,5 triệu giao dịch thẻ / tháng
    # lịch sử. Giảm bằng --scale nếu cần nhẹ hơn.
    card_txns_per_day: int = 50_000


# Tăng trưởng số thẻ mỗi tháng theo đúng tỷ lệ mở / đóng của cards.evolve_cards
# (mở 0,15% - đóng 0,05% mỗi ngày, 30 ngày). Dùng để chiếu chỉ tiêu của các năm sau.
CARD_MONTH_GROWTH = (1 + 0.0015 - 0.0005) ** 30
# TK tiền gửi mở mới: tính theo THÁNG rồi chia cho số ngày mốc đại diện (span), để 22 mốc cuối
# tháng lịch sử và 30 ngày thật cùng một nhịp. Trước đây là `accounts // 100` cho MỖI ngày
# (~30% số TK / tháng) -> số dư tăng gấp mấy lần một năm, gauge "% chỉ tiêu tăng trưởng" vọt
# lên hơn 1.000% so với chỉ tiêu 8%/năm.
ACCOUNTS_OPENED_PER_MONTH = 0.004  # 0,4% số TK mỗi tháng (~5%/năm)
NEW_CUSTOMER_SHARE = 0.6  # 60% TK mở mới thuộc về KH MỚI -> "Retail Customers" mới tăng
# Tỷ lệ sử dụng hạn mức đặt làm chỉ tiêu dư nợ thẻ (cards.gen_card_transactions đẩy dư nợ
# lên rồi trả bớt mỗi ngày, cân bằng quanh 0,52 - đo trên bộ sinh thử).
CARD_UTILIZATION = 0.52


def card_targets(cards: list[dict], sizes: Sizes, nb: int, growth: float = 1.0) -> dict[str, float]:
    """Chỉ tiêu tháng / chi nhánh cho 5 KPI thẻ, tách theo loại KH theo tỷ trọng thẻ.

    growth: hệ số chiếu quy mô thẻ của kỳ đặt chỉ tiêu so với ngày đầu sinh dữ liệu (số thẻ
    tăng dần theo tháng). Chỉ áp cho chỉ tiêu đi theo số thẻ (mở mới, số thẻ, dư nợ); thẻ
    doanh số đi theo số giao dịch mỗi tháng (cố định) nên giữ nguyên."""
    out = {}
    n = max(1, len(cards))
    for t in ("CN", "TC"):
        cards_t = [c for c in cards if c["cust_type"] == t]
        share = len(cards_t) / n
        out[f"CARD_NEW_ACQ_{t}"] = len(cards) * growth * 0.0015 * 30 / nb * share
        out[f"CARD_CUSTOMER_BASE_{t}"] = len(cards) * growth * 1.02 / nb * share
        out[f"CARD_USING_{t}"] = len(cards) * growth * cd.MONTHLY_ACTIVE_RATE / nb * share
        out[f"CARD_SALES_VOLUME_{t}"] = sizes.card_txns_per_day * 2.5e6 * 30 / nb * share
        # Dư nợ: theo TỔNG HẠN MỨC của chính nhóm thẻ đó, không theo hằng số mỗi thẻ -
        # hạn mức chênh nhau tới 200 lần giữa CLASSIC và CORPORATE (common.CARD_PRODUCTS).
        out[f"CARD_BALANCE_{t}"] = sum(c["limit"] for c in cards_t) * growth * CARD_UTILIZATION / nb
    return out


def months_since_prev_january(start: date) -> int:
    """Số mốc cuối tháng từ tháng 1 năm trước tới tháng liền trước `start` (đủ so sánh năm
    trước / năm nay cho Monthly Ending Balance của Retail Deposit)."""
    return 12 + start.month - 1


def month_ends_before(start: date, months: int) -> list[date]:
    """`months` ngày cuối tháng liền trước `start` (cũ -> mới)."""
    out, d = [], start.replace(day=1) - timedelta(days=1)
    for _ in range(months):
        out.append(d)
        d = d.replace(day=1) - timedelta(days=1)
    return out[::-1]


def generate(
    out: Path,
    start: date,
    days: int,
    seed: int = 42,
    sizes: Sizes | None = None,
    history_months: int = 0,
) -> dict[str, int]:
    """Sinh `days` ngày dữ liệu bắt đầu từ `start`. Trả về tổng số dòng theo bảng.

    history_months > 0: trước đó sinh thêm snapshot CUỐI THÁNG của N tháng liền trước
    (cho so sánh MoM / YoY, xu hướng 7-13 tháng). Mỗi mốc là 1 bước tiến hoá trạng thái
    (KH đổi thông tin, thẻ mở/đóng, DPD tăng...), giống 1 ngày thường.
    """
    sizes = sizes or Sizes()
    hist = month_ends_before(start, history_months)
    dates = hist + [start + timedelta(days=d) for d in range(days)]
    # Mốc cuối tháng của lịch sử đại diện CẢ THÁNG -> sinh luồng của đủ số ngày trong tháng
    # (mở / đóng thẻ, giao dịch). Ngày thường: span = 1. Nhờ vậy MoM / vs Year-end của các
    # chỉ tiêu luồng là số THẬT, không phải 1 ngày đem so với cả tháng.
    span_of = {d: d.day for d in hist}  # d là ngày cuối tháng -> d.day = số ngày của tháng
    start = dates[0]
    rnd = random.Random(seed)  # seed cố định: chạy lại ra đúng bộ data cũ
    out = Path(out)
    counts: dict[str, int] = {}

    def add(table: str, n: int) -> None:
        counts[table] = counts.get(table, 0) + n

    # ---- thực thể gốc ----
    customers = core.base_customers(rnd, sizes.customers, start)
    accounts = core.base_deposit_accounts(rnd, sizes.accounts, customers, start)
    loans, loan_accounts = core.base_loans(
        rnd, sizes.loans, customers, start, first_acct=300_000_000
    )
    accounts += loan_accounts
    acc_ids = [a["account_id"] for a in accounts]
    new_accounts: list[dict] = []  # TK mở sau ngày đầu (xem core.open_new_accounts)
    cards = cd.base_cards(rnd, customers, start)
    policies = cd.base_insurance(rnd, customers, cards, start)
    dep_prev: dict = {}
    seen_cust: set[str] = set()  # KH đã vào Silver ở các ngày trước (FK Silver dùng cả lịch sử)
    dep_month: dict = {}

    for d, as_of in enumerate(dates):
        span = span_of.get(as_of, 1)
        part = f"as_of_date={as_of.isoformat()}"

        def path(table: str, fname: str, _part: str = part) -> Path:
            return out / table / _part / fname

        if d == 0:
            add(
                "branches",
                write_csv(
                    path("branches", "branches.csv"), core.HEADERS["branches"], core.branch_rows()
                ),
            )
            add(
                "products",
                write_csv(
                    path("products", "products.csv"), core.HEADERS["products"], core.product_rows()
                ),
            )
            nb = len(BRANCHES)

            def dep_sum(types=None):
                return sum(
                    a["balance"] * (USD_RATE if a["currencycd"] == "USD" else 1)
                    for a in accounts
                    if a["product_type"] != "LOAN" and (types is None or a["product_type"] in types)
                )

            dep_vnd = dep_sum()
            add(
                "targets",
                write_csv(
                    path("targets", "targets.csv"),
                    ref.TARGET_HEADER,
                    [
                        r
                        for y in sorted({x.year for x in dates})
                        for r in ref.target_rows(
                            seed,
                            y,
                            {
                                # chỉ tiêu thẻ của năm y: quy mô chiếu tới giữa năm đó
                                **card_targets(
                                    cards,
                                    sizes,
                                    nb,
                                    CARD_MONTH_GROWTH
                                    ** max(0, (y - start.year) * 12 + 6 - start.month),
                                ),
                                # tăng trưởng năm ~8% số dư / chi nhánh
                                "DEPOSIT_GROWTH_ALL": 0.08 * dep_vnd / nb,
                                "DEPOSIT_GROWTH_CASA": 0.08
                                * dep_sum({"CASA", "PAYROLL", "SAVING", "STUDYSAVE"})
                                / nb,
                                "DEPOSIT_GROWTH_TD_ISA": 0.08 * dep_sum({"TD", "ISA"}) / nb,
                            },
                        )
                    ],
                ),
            )
        else:
            core.evolve_customers(rnd, customers)
            cd.evolve_cards(rnd, cards, customers, as_of, span)
            cd.evolve_insurance(rnd, policies, customers, cards, as_of)
            # TK mở mới trong kỳ: danh sách RIÊNG + rnd riêng (cả lúc mở lẫn lúc snapshot),
            # nên chuỗi ngẫu nhiên của mọi dữ liệu khác (thẻ, giao dịch...) giữ nguyên
            # mốc cuối tháng mở TK của CẢ THÁNG, ngày thường mở phần của 1 ngày
            n_open = max(1, round(sizes.accounts * ACCOUNTS_OPENED_PER_MONTH * span / 30))
            fresh = core.add_new_customers(
                random.Random(f"{seed}-newcust-{as_of}"),
                customers,
                round(n_open * NEW_CUSTOMER_SHARE),
                as_of,
            )
            core.open_new_accounts(
                random.Random(f"{seed}-{as_of}"),
                new_accounts,
                customers,
                as_of,
                n_open,
                fresh,
            )

        add(
            "fx_rates",
            write_csv(path("fx_rates", "fx_rates.csv"), ref.FX_HEADER, ref.fx_rows(as_of)),
        )
        cust_rows, cust_failed = core.snap_customers(rnd, customers, as_of)
        add(
            "customers",
            write_csv(path("customers", "customers.csv"), core.HEADERS["customers"], cust_rows),
        )
        acc_rows, acc_failed = core.snap_accounts(rnd, accounts, span)
        if new_accounts:
            new_rows, new_failed = core.snap_accounts(
                random.Random(f"{seed}-snap-{as_of}"), new_accounts
            )
            acc_rows, acc_failed = acc_rows + new_rows, acc_failed | new_failed
        all_accounts = accounts + new_accounts
        # KH bị NULL id hôm nay -> TK của KH đó rơi vào quarantine (FK) ở Silver, TRỪ KHI
        # KH đã có trong Silver từ ngày trước (Silver lấy khóa FK = silver hiện có + lô hôm nay)
        # Silver kiểm FK bằng `known_keys`: khóa có trong lô hôm nay (KỂ CẢ dòng bị quarantine
        # vì lỗi thuộc tính khác) + khóa đã có trong silver. Vì vậy phải tách 2 tập:
        #   seen_cust  - khách THỰC SỰ vào được silver (qua DQ), dùng cho các ngày sau;
        #   batch_cust - mọi khóa xuất hiện hôm nay, đủ để tài khoản qua FK ngay hôm nay.
        # Khách bị NULL id hôm nay không có khóa trong lô: tài khoản của họ chỉ qua FK nếu
        # khách đã vào silver từ ngày trước, nếu không Gold loại -> gate đối soát chặn publish.
        batch_cust = {r[0] for r in cust_rows if r[0]}
        seen_cust |= batch_cust - cust_failed
        cust_ok = seen_cust | batch_cust
        acc_failed |= {a["account_id"] for a in all_accounts if a["customer_id"] not in cust_ok}
        add(
            "accounts",
            write_csv(path("accounts", "accounts.csv"), core.HEADERS["accounts"], acc_rows),
        )
        add(
            "loans",
            write_csv(
                path("loans", "loans.csv"),
                core.HEADERS["loans"],
                core.snap_loans(rnd, loans, as_of, span),
            ),
        )
        add(
            "transactions",
            write_jsonl(
                path("transactions", "transactions.json"),
                core.gen_transactions(rnd, sizes.txns_per_day, acc_ids, as_of),
            ),
        )
        # ---- thẻ + bảo hiểm ----
        add(
            "cards",
            write_csv(
                path("cards", "cards.csv"), cd.HEADERS["cards"], cd.snap_cards(rnd, cards, as_of)
            ),
        )
        ctx, ctx_clean = cd.gen_card_transactions(rnd, sizes.card_txns_per_day, cards, as_of, span)
        add(
            "card_transactions",
            write_jsonl(path("card_transactions", "card_transactions.json"), ctx),
        )
        stm = cd.snap_card_statements(rnd, cards, as_of)
        add(
            "card_statements",
            write_csv(
                path("card_statements", "card_statements.csv"), cd.HEADERS["card_statements"], stm
            ),
        )
        add(
            "insurance_policies",
            write_csv(
                path("insurance_policies", "insurance_policies.csv"),
                cd.HEADERS["insurance_policies"],
                cd.snap_insurance(rnd, policies),
            ),
        )
        # ---- file tổng hợp để đối soát ----
        kpis = sm.card_kpis(cards, ctx_clean, stm, as_of)
        add("card_kpi", sm.write_card_kpis(out / "card_kpi" / part, kpis, as_of))
        add(
            "deposit_summary",
            write_csv(
                path("deposit_summary", f"deposit_summary_{as_of:%Y%m%d}.txt"),
                sm.DEPOSIT_HEADER,
                sm.deposit_summary(all_accounts, acc_failed, as_of, dep_prev, dep_month),
                delimiter="\t",
            ),
        )
        ovd_rows = sm.card_overdue(cards, as_of)
        errs = sm.card_overdue_errors(ovd_rows)
        if errs:  # file Overdue hợp lệ: sai quy tắc nghiệp vụ là lỗi generator
            raise ValueError(f"card_overdue {as_of}: {errs[:3]}")
        add(
            "card_overdue",
            write_csv(
                path("card_overdue", f"credit_card_overdue_{as_of:%Y%m%d}.txt"),
                sm.CARD_OVERDUE_HEADER,
                ovd_rows,
                delimiter="\t",
            ),
        )
    return counts


def main() -> None:
    p = argparse.ArgumentParser(description="Sinh data core banking giả lập")
    p.add_argument("--out", default="data/landing")
    p.add_argument("--start-date", default="2026-11-01")
    p.add_argument("--days", type=int, default=3)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--scale", type=float, default=1.0, help="nhân số dòng (0.1 = 10%%)")
    p.add_argument(
        "--history-months",
        type=int,
        default=0,
        help="thêm snapshot cuối tháng của N tháng trước start-date (13 = YoY)",
    )
    p.add_argument(
        "--history-from-prev-january",
        action="store_true",
        help="lịch sử cuối tháng từ tháng 1 năm trước (ghi đè --history-months)",
    )
    a = p.parse_args()
    if a.history_from_prev_january:
        a.history_months = max(
            a.history_months, months_since_prev_january(date.fromisoformat(a.start_date))
        )
    sizes = Sizes(*(max(1, int(getattr(Sizes(), f.name) * a.scale)) for f in fields(Sizes)))
    counts = generate(
        Path(a.out), date.fromisoformat(a.start_date), a.days, a.seed, sizes, a.history_months
    )
    for t, n in counts.items():
        print(f"{t:<19} {n:>9,} rows")


if __name__ == "__main__":
    main()
