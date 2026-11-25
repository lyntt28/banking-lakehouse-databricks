"""Dữ liệu tham chiếu cho dashboard: chỉ tiêu kế hoạch (targets) và tỷ giá (fx_rates).

- targets  : chỉ tiêu theo chi nhánh x kỳ (tháng YYYY-MM và năm YYYY), gửi 1 lần ngày đầu.
             Giá trị ước từ quy mô dữ liệu sinh ra, nhân hệ số ngẫu nhiên 0.9-1.2
             -> % hoàn thành kế hoạch dao động quanh 100%.
- fx_rates : tỷ giá quy đổi về VND mỗi ngày. Cố định = USD_RATE, đúng tỷ giá hệ thống nguồn
             dùng khi lập file tổng hợp (deposit_summary) -> Gold đối soát khớp tuyệt đối.

Dùng Random riêng (seed + offset) để không làm đổi chuỗi ngẫu nhiên của các bảng khác.
"""

from __future__ import annotations

import random
from datetime import date

from data_generator.common import BRANCHES, USD_RATE

TARGET_HEADER = ["metric_code", "period_type", "period", "branchnbr", "target_value"]
FX_HEADER = ["rate_date", "currencycd", "rate_to_vnd"]

# metric_code -> đơn vị
TARGET_METRICS = {
    "CARD_NEW_ACQ": "cards",          # số thẻ mở mới trong kỳ
    "CARD_SALES_VOLUME": "VND",       # doanh số chi tiêu thẻ trong kỳ
    "DEPOSIT_BALANCE": "VND",         # số dư tiền gửi cuối kỳ
    "DEPOSIT_CASA": "VND",            # số dư CASA cuối kỳ (đồng hồ CASA)
    "DEPOSIT_TD_ISA": "VND",          # số dư có kỳ hạn + ISA cuối kỳ (đồng hồ TDA/ISA)
}


def target_rows(seed: int, year: int, per_branch_month: dict[str, float]) -> list[list]:
    """per_branch_month: giá trị kỳ vọng 1 chi nhánh / 1 tháng cho từng metric."""
    rnd = random.Random(seed + 101)
    rows = []
    for b in BRANCHES:
        for code, base in per_branch_month.items():
            year_total = 0.0
            for m in range(1, 13):
                v = round(base * rnd.uniform(0.9, 1.2) * (1 + 0.01 * m), 0)
                year_total += v
                rows.append([code, "MONTH", f"{year}-{m:02d}", b[0], f"{v:.0f}"])
            if code.startswith("DEPOSIT_"):   # số dư: chỉ tiêu năm = cuối năm, không cộng dồn
                year_total = v
            rows.append([code, "YEAR", str(year), b[0], f"{year_total:.0f}"])
    return rows


def fx_rows(as_of: date) -> list[list]:
    return [[as_of.isoformat(), "VND", "1"], [as_of.isoformat(), "USD", f"{USD_RATE}"]]
