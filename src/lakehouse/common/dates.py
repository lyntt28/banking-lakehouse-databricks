"""Kiểm tra tham số ngày trước khi chèn vào câu SQL (widget / tham số job là chuỗi tự do)."""

from __future__ import annotations

import datetime as dt

# Múi giờ nghiệp vụ mặc định (ngày dự kiến, hạn SLA, "hôm nay"). Mọi nơi dùng giờ địa phương
# lấy mặc định từ đây và nhận giá trị thật qua tham số job `timezone` (databricks.yml), để
# không có chuỗi múi giờ rải rác trong logic.
DEFAULT_TZ = "Asia/Ho_Chi_Minh"


def check_date(value: str) -> str:
    """Trả về 'YYYY-MM-DD' nếu hợp lệ, ngược lại ValueError. Chặn chuỗi lạ lọt vào SQL."""
    s = str(value).strip()
    try:
        d = dt.date.fromisoformat(s)
    except ValueError as e:
        raise ValueError(f"Ngày không hợp lệ (cần YYYY-MM-DD): {value!r}") from e
    if d.isoformat() != s:
        raise ValueError(f"Ngày không hợp lệ (cần YYYY-MM-DD): {value!r}")
    return s
