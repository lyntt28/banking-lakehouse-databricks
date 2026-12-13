"""Danh mục bảng Gold được publish: MỘT nơi khai báo tên, loại batch, nhánh và khoá.

Mọi chỗ cần danh sách bảng Gold (publish, rollback, view gold_serving, dọn batch cũ, test) đọc
từ đây. Thêm bảng Gold mới = thêm 1 dòng `GoldTable` + code dựng bảng trong nhánh tương ứng
của `lakehouse/pipelines/gold.py`; test kiểm tra nhánh publish đúng các bảng khai báo.

Loại batch (xem control/serving.py):
    snapshot - cả bảng tính lại mỗi batch; người đọc thấy batch mới nhất toàn bảng
    daily    - 1 snapshot / as_of_date; người đọc thấy batch mới nhất của từng ngày
    append   - fact bất biến (MERGE insert-only theo `key`); thấy mọi batch đã kích hoạt
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from lakehouse.transforms.gold import GOLD_KEYS

Kind = Literal["snapshot", "daily", "append"]
# dims ghi trước (tuần tự); 3 nhánh nghiệp vụ ghi bảng khác nhau nên chạy song song được
Branch = Literal["dims", "loan", "card", "deposit"]


@dataclass(frozen=True)
class GoldTable:
    name: str
    kind: Kind
    branch: Branch

    @property
    def merge_key(self) -> list[str] | None:
        """Khoá MERGE insert-only cho bảng append; bảng khác ghi append theo batch."""
        return GOLD_KEYS[self.name] if self.kind == "append" else None


GOLD_TABLES: tuple[GoldTable, ...] = (
    GoldTable("dim_date", "snapshot", "dims"),
    GoldTable("dim_branch", "snapshot", "dims"),
    GoldTable("dim_product", "snapshot", "dims"),
    GoldTable("dim_customer", "snapshot", "dims"),
    # tham chiếu cho dashboard: người đọc chỉ đọc gold_serving, không đọc thẳng Silver
    GoldTable("ref_fx_rates", "snapshot", "dims"),
    GoldTable("ref_targets", "snapshot", "dims"),
    # loan
    GoldTable("loan_fact_daily", "daily", "loan"),
    GoldTable("core_fact_transaction", "append", "loan"),
    GoldTable("loan_mart_overdue_daily", "daily", "loan"),
    GoldTable("loan_mart_npl_daily", "snapshot", "loan"),
    GoldTable("cust_mart_360", "snapshot", "loan"),
    # card
    GoldTable("card_mart_kpi_daily", "daily", "card"),
    GoldTable("dim_card", "snapshot", "card"),
    GoldTable("fact_card_daily", "daily", "card"),
    GoldTable("fact_card_transaction", "append", "card"),
    GoldTable("card_mart_spend_mix", "daily", "card"),
    GoldTable("card_mart_kpi_monthly", "daily", "card"),
    GoldTable("card_mart_overdue_daily", "daily", "card"),
    # deposit
    GoldTable("fact_deposit_daily", "daily", "deposit"),
    GoldTable("dep_mart_daily", "daily", "deposit"),
    GoldTable("dep_mart_trend", "daily", "deposit"),
    GoldTable("dep_mart_monthly", "daily", "deposit"),
    GoldTable("dep_mart_by_tenor", "daily", "deposit"),
    GoldTable("dep_mart_casa_customer", "daily", "deposit"),
    GoldTable("dep_mart_new_accounts", "daily", "deposit"),
)

BY_NAME = {t.name: t for t in GOLD_TABLES}
PUBLISHED_TABLES = [t.name for t in GOLD_TABLES]
TABLE_KIND: dict[str, Kind] = {t.name: t.kind for t in GOLD_TABLES}


def tables_of(branch: Branch) -> list[str]:
    return [t.name for t in GOLD_TABLES if t.branch == branch]
