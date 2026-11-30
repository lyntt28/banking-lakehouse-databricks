"""Tên bảng đầy đủ. catalog rỗng -> `schema.table` (Spark local trong test), có catalog ->
`catalog.schema.table` (Unity Catalog). Nhờ vậy pipeline Silver/Gold chạy được end-to-end
trên Spark + Delta local (tests/integration) với đúng code chạy trên Databricks.

Tên được ghép thẳng vào câu SQL, nên mọi phần tên phải là identifier hợp lệ: catalog đến từ
tham số job / widget, chặn ở đây để không có đường chèn SQL qua tên bảng."""

from __future__ import annotations

import re

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def check_identifier(name: str) -> str:
    """Trả về `name` nếu là identifier hợp lệ (chữ, số, gạch dưới), ngược lại ValueError."""
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"Tên không hợp lệ: {name!r} (chỉ chữ, số, gạch dưới)")
    return name


def fq(catalog: str, schema: str, table: str | None = None) -> str:
    parts = [catalog] if catalog else []
    parts += [schema] + ([table] if table else [])
    return ".".join(check_identifier(p) for p in parts)
