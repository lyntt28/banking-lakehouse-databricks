"""Số tiền / số lượng từ Spark sang Python để so sánh tuyệt đối (gate, đối soát).

Tổng dư nợ VND có thể > 2^53: đi qua float là mất đơn vị lẻ và phép so sánh bằng nhau không
còn đúng. Vì vậy mọi giá trị đối soát phải là DECIMAL / BIGINT ở Spark và Decimal ở Python.
"""

from __future__ import annotations

from decimal import Decimal


def as_money(value, name: str = "value") -> Decimal:
    """Giá trị Spark (Decimal / int / None) -> Decimal; None -> 0. Gặp float -> TypeError."""
    if value is None:
        return Decimal(0)
    if isinstance(value, float):
        raise TypeError(f"{name}: số tiền / số lượng phải là DECIMAL / BIGINT, không float")
    return Decimal(value)
