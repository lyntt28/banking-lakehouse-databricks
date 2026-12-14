"""Lịch báo cáo của dashboard: mỗi ngày đã publish kèm ngày so sánh D-1, M-1, Y-1.

`CALENDARS` = view lịch -> bảng Gold quyết định "ngày đã publish" của dashboard đó. Danh sách
ngày lấy từ batch đã kích hoạt (`serving.published_dates_sql`); view được tạo cùng các view
gold_serving khác (`serving.create_serving_views`).
"""

from __future__ import annotations

OVERDUE_CALENDAR = "overdue_report_calendar"
DEPOSIT_CALENDAR = "deposit_report_calendar"
CARD_CALENDAR = "card_report_calendar"
# view lịch báo cáo -> bảng Gold quyết định "ngày đã publish" của dashboard đó
CALENDARS = {
    OVERDUE_CALENDAR: "card_mart_overdue_daily",
    DEPOSIT_CALENDAR: "dep_mart_trend",
    CARD_CALENDAR: "card_mart_kpi_daily",
}


def report_calendar_body(dates_sql: str) -> str:
    """Lịch báo cáo từ danh sách ngày có dữ liệu (`dates_sql` trả cột as_of_date).

    Mỗi report_date (ngày đã publish) kèm ngày so sánh THỰC TẾ (NULL = không có dữ liệu kỳ đó,
    không giả định bằng 0):
      previous_date       : ngày có dữ liệu liền trước (D-1; trên lịch sử chỉ có cuối tháng thì
                            đây là snapshot trước đó, dashboard hiển thị ngày thật)
      previous_month_date : ngày cuối có dữ liệu TRONG tháng trước (M-1)
      previous_year_date  : ngày cuối có dữ liệu TRONG năm trước (Y-1)
      is_month_last       : report_date là ngày cuối có dữ liệu của tháng đó
    Không bao giờ chọn ngày > report_date. Lịch nhỏ (vài trăm dòng) -> self join rẻ."""
    return f"""
WITH d AS ({dates_sql})
SELECT c.as_of_date AS report_date,
       date_trunc('MONTH', c.as_of_date) AS month_start,
       max(CASE WHEN p.as_of_date < c.as_of_date THEN p.as_of_date END) AS previous_date,
       max(CASE WHEN p.as_of_date <= last_day(add_months(c.as_of_date, -1))
                 AND p.as_of_date > last_day(add_months(c.as_of_date, -2))
                THEN p.as_of_date END) AS previous_month_date,
       max(CASE WHEN year(p.as_of_date) = year(c.as_of_date) - 1
                THEN p.as_of_date END) AS previous_year_date,
       c.as_of_date = max(c.as_of_date) OVER (PARTITION BY date_trunc('MONTH', c.as_of_date))
           AS is_month_last
FROM d c JOIN d p ON p.as_of_date <= c.as_of_date
GROUP BY c.as_of_date""".strip()
