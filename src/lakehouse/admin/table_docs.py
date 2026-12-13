"""Mô tả bảng / cột trong Unity Catalog (`COMMENT`), để Catalog Explorer (và Genie / AI) hiển thị
ý nghĩa dữ liệu ngay cạnh bảng.

Nguồn mô tả (1 nơi, không chép tay 2 lần):
    - bảng Gold / Ops : mục "Gold" / "Ops" của docs/data_dictionary.md (grain, cách ghi, nguồn)
    - bảng Silver     : sinh từ spec `SilverTable` (nguồn bronze, khoá, cách ghi)
    - cột             : mục "Cột dùng chung" của docs/data_dictionary.md, áp cho mọi bảng có cột
                        đó; cột PII (governance.PII_COLUMNS) ghi thêm "(PII, có column mask)"
    - view gold_serving.<bảng>: cùng mô tả với bảng gold.<bảng>

Chạy hằng ngày (task `table_docs`) nhưng chỉ ghi khi mô tả khác bản đang có: so với metadata
hiện tại (`spark.catalog`, không chạy job Spark) -> ngày thường không có ALTER nào.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from lakehouse.admin.governance import PII_COLUMNS
from lakehouse.common.names import fq
from lakehouse.control.gold_tables import PUBLISHED_TABLES
from lakehouse.control.lock import LOCK_TABLE
from lakehouse.control.report_calendar import CALENDARS
from lakehouse.control.runs import OPS_DDL
from lakehouse.control.serving import VIEW_STATE_TABLE
from lakehouse.transforms.silver_tables import TABLES as SILVER_TABLES

PII_NOTE = "(PII, có column mask)"
# bảng job ML (src/04_ml) ghi vào gold, ngoài luồng publish nguyên tử
ML_TABLES = ("ins_feature_customer", "ins_propensity_scores")


# ---------------------------------------------------------------- đọc data dictionary
def _plain(cell: str) -> str:
    """Bỏ định dạng markdown (`code`, **đậm**) khỏi 1 ô bảng."""
    return re.sub(r"[`*]", "", cell).strip()


def markdown_table(md: str, heading: str) -> list[list[str]]:
    """Các dòng dữ liệu (đã bỏ markdown) của bảng đầu tiên dưới `## heading`."""
    section = re.search(rf"^## {re.escape(heading)}\s*$(.*?)(?=^## |\Z)", md, re.M | re.S)
    if not section:
        raise ValueError(f"data_dictionary.md thiếu mục '## {heading}'")
    rows = [line for line in section.group(1).splitlines() if line.startswith("|")]
    return [[_plain(c) for c in r.strip("|").split("|")] for r in rows[2:]]  # bỏ header + ---


def _table_names(cell: str) -> list[str]:
    """'recon_card_kpi, recon_deposit' -> 2 bảng; 'gold_serving.x (view)' -> 'gold_serving.x'."""
    return [n.replace("(view)", "").strip() for n in cell.split(",") if n.strip()]


def gold_comments(md: str) -> dict[str, str]:
    """'schema.bảng' -> mô tả, từ mục Gold (Bảng | Grain | Ghi | Nguồn | Ghi chú)."""
    out = {}
    for name, grain, write, source, note in markdown_table(md, "Gold"):
        text = f"Grain: {grain}. Ghi: {write}. Nguồn: {source}." + (f" {note}" if note else "")
        for t in _table_names(name):
            out[t if "." in t else f"gold.{t}"] = text
    return out


def ops_comments(md: str) -> dict[str, str]:
    out = {}
    for name, grain, purpose in markdown_table(md, "Ops"):
        for t in _table_names(name):
            out[f"ops.{t}"] = f"{purpose}. Grain: {grain}."
    return out


def silver_comments() -> dict[str, str]:
    return {
        f"silver.{name}": (
            f"Silver từ bronze.{spec.bronze}: ép kiểu, khử trùng, qua DQ gate. "
            f"Khoá: {', '.join(spec.key)}. Ghi: {spec.write_mode}."
        )
        for name, spec in SILVER_TABLES.items()
    }


def column_glossary(md: str) -> dict[str, str]:
    return {col: meaning for col, meaning in markdown_table(md, "Cột dùng chung")}


def table_comments(md: str) -> dict[str, str]:
    """Mọi bảng cần mô tả, kể cả view gold_serving.<bảng Gold>."""
    gold = gold_comments(md)
    views = {
        f"gold_serving.{t.split('.', 1)[1]}": c for t, c in gold.items() if t.startswith("gold.")
    }
    return {**silver_comments(), **gold, **views, **ops_comments(md)}


def column_comment(table: str, column: str, glossary: dict[str, str]) -> str | None:
    meaning = glossary.get(column)
    pii = PII_COLUMNS.get(table, {}).get(column)
    if pii:
        return f"{meaning or f'Dữ liệu cá nhân loại {pii}'} {PII_NOTE}"
    return meaning


# ---------------------------------------------------------------- so với bản đang có
@dataclass(frozen=True)
class CurrentDocs:
    is_view: bool
    comment: str | None
    columns: dict[str, str | None] = field(default_factory=dict)


def _sql_str(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def comment_statements(
    full_name: str, table: str, desired: str | None, glossary: dict[str, str], current: CurrentDocs
) -> list[str]:
    """Câu lệnh để mô tả bảng / cột khớp `desired` / glossary; [] nếu đã khớp.
    `table` = 'schema.bảng' (tra PII), `full_name` = tên đầy đủ có catalog."""
    out = []
    if desired and current.comment != desired:
        out.append(
            f"ALTER VIEW {full_name} SET TBLPROPERTIES ('comment' = {_sql_str(desired)})"
            if current.is_view
            else f"COMMENT ON TABLE {full_name} IS {_sql_str(desired)}"
        )
    if current.is_view:  # cột của view kế thừa từ SELECT; đổi cột phải tạo lại view
        return out
    for col, now in current.columns.items():
        want = column_comment(table, col, glossary)
        if want and now != want:
            out.append(f"ALTER TABLE {full_name} ALTER COLUMN `{col}` COMMENT {_sql_str(want)}")
    return out


def current_docs(spark, full_name: str) -> CurrentDocs | None:
    """Mô tả hiện tại (metadata, không chạy job Spark); None nếu bảng chưa có."""
    if not spark.catalog.tableExists(full_name):
        return None
    t = spark.catalog.getTable(full_name)
    is_view = t.tableType == "VIEW"
    columns = (
        {} if is_view else {c.name: c.description for c in spark.catalog.listColumns(full_name)}
    )
    return CurrentDocs(is_view, t.description, columns)


def apply(spark, catalog: str, md: str, dry_run: bool = False) -> list[str]:
    """Ghi mô tả còn thiếu / đã đổi cho mọi bảng đang tồn tại. Trả về các câu đã chạy (hoặc
    sẽ chạy nếu dry_run)."""
    glossary = column_glossary(md)
    done = []
    for table, desired in table_comments(md).items():
        full_name = fq(catalog, *table.split("."))
        current = current_docs(spark, full_name)
        if current is None:
            continue
        for sql in comment_statements(full_name, table, desired, glossary, current):
            if not dry_run:
                spark.sql(sql)
            done.append(sql)
    return done


def undocumented_tables(md: str) -> list[str]:
    """Bảng / view code tạo ra mà data dictionary chưa mô tả (test chặn quên cập nhật docs):
    bảng Gold được publish, bảng của job ML, view lịch báo cáo, bảng ops do control/* tạo."""
    expected = (
        [f"gold.{t}" for t in [*PUBLISHED_TABLES, *ML_TABLES]]
        + [f"gold_serving.{v}" for v in CALENDARS]
        + [f"ops.{t}" for t in [*OPS_DDL, LOCK_TABLE, VIEW_STATE_TABLE]]
    )
    documented = table_comments(md)
    return [t for t in expected if t not in documented]
