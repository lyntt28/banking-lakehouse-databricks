"""Lịch xử lý: ngày nào phải có dữ liệu, ngày nào đang chờ, quá hạn SLA chưa, ngày nào nhận
file sửa. Thuần Python (không cần Spark) -> test được hết bằng unit test.

Watermark = ngày lớn nhất đã SUCCESS của 1 layer (control/runs.py). Job xử lý MỌI ngày theo lịch
sau watermark, tăng dần; ngày chưa có file thì dừng ở đó (không nhảy qua), nên job bị gián đoạn
2 ngày thì lần chạy sau tự bù đủ.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from lakehouse.common.dates import check_date


def business_dates(start: str, end: str, holidays: frozenset[str] = frozenset()) -> list[str]:
    """Lịch ngày nghiệp vụ dự kiến [start, end]: nguồn phải gửi file MỖI ngày (kể cả cuối tuần,
    hệ thống core chốt số hằng ngày), trừ ngày trong `holidays`."""
    d, last = date.fromisoformat(check_date(start)), date.fromisoformat(check_date(end))
    out = []
    while d <= last:
        if d.isoformat() not in holidays:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def daily_start(received: list[str]) -> str | None:
    """Ngày bắt đầu lịch gửi HẰNG NGÀY, suy ra từ ngày đã nhận: ngày đầu tiên KHÔNG phải cuối
    tháng, hoặc ngày kế tiếp cũng có file. Trước đó là lịch sử chỉ có snapshot CUỐI THÁNG
    (generator --history-months, nguồn cấp lịch sử theo tháng) -> không đòi các ngày giữa tháng.
    Chỉ có ngày cuối tháng rời rạc -> lịch hằng ngày bắt đầu từ ngày nhận mới nhất."""
    days = sorted({check_date(str(d)) for d in received})
    have = set(days)
    for d in days:
        if not _is_month_end(d) or (date.fromisoformat(d) + timedelta(days=1)).isoformat() in have:
            return d
    return days[-1] if days else None


def _is_month_end(d: str) -> bool:
    return (date.fromisoformat(d) + timedelta(days=1)).day == 1


def expected_dates(
    start: str, end: str, daily_from: str | None, holidays: frozenset[str] = frozenset()
) -> list[str]:
    """Ngày nguồn PHẢI gửi file trong [start, end]: trước `daily_from` chỉ ngày cuối tháng
    (lịch snapshot lịch sử), từ `daily_from` mọi ngày nghiệp vụ (lịch xử lý hằng ngày)."""
    out = business_dates(start, end, holidays)
    if not daily_from:
        return out
    return [d for d in out if d >= daily_from or _is_month_end(d)]


def pending_dates(
    bronze_dates: list[str],
    watermark: str | None,
    requested: str | None = None,
    holidays: frozenset[str] = frozenset(),
    daily_from: str | None = None,
    expected_until: str | None = None,
) -> list[str]:
    """Danh sách ngày cần xử lý (tăng dần).

    - requested: chạy đúng 1 ngày (rerun / backfill thủ công).
    - không requested: mọi ngày theo lịch (`expected_dates`) từ sau watermark (chưa có
      watermark: từ ngày bronze đầu tiên) tới max(ngày bronze mới nhất, expected_until).
      Ngày không có file vẫn nằm trong danh sách -> Silver dừng ở đó với SourceFilesMissing
      thay vì nhảy qua (watermark không vượt ngày thiếu, file trễ vẫn được xử lý khi về).
    - daily_from: ngày bắt đầu lịch hằng ngày (trống = suy ra bằng `daily_start`).
    - expected_until: ngày dữ liệu PHẢI có theo lịch chạy (vd hôm qua). Nhờ đó hôm nay chưa có
      file nào về vẫn bị phát hiện thiếu (không chỉ dừng ở ngày bronze mới nhất).
    """
    if requested:
        return [check_date(requested)]
    received = sorted({check_date(str(d)) for d in bronze_dates})
    if not received:
        return [check_date(expected_until)] if expected_until and not watermark else []
    if watermark:
        start = (date.fromisoformat(check_date(str(watermark))) + timedelta(days=1)).isoformat()
    else:
        start = received[0]
    end = max(received[-1], check_date(expected_until)) if expected_until else received[-1]
    first_daily = check_date(daily_from) if daily_from else daily_start(received)
    return expected_dates(start, end, first_daily, holidays) if start <= end else []


def expected_processing_date(now_local, lag_days: int = 1) -> str:
    """Ngày dữ liệu mà lần chạy lúc `now_local` phải xử lý: nguồn chốt số cuối ngày, gửi file
    sáng hôm sau -> job sáng nay xử lý ngày hôm qua (lag_days = 1)."""
    return (now_local.date() - timedelta(days=lag_days)).isoformat()


def sla_deadline(as_of_date: str, lag_days: int, sla_hour: int):
    """Hạn chót file của ngày `as_of_date` về: (as_of_date + lag_days) lúc sla_hour.

    Giờ địa phương theo múi giờ nghiệp vụ (`SilverConfig.tz`); `now_local` đã quy về cùng gốc.
    """
    d = date.fromisoformat(check_date(as_of_date)) + timedelta(days=lag_days)
    return datetime.combine(d, time(hour=sla_hour))


def missing_status(as_of_date: str, now_local, lag_days: int, sla_hour: int) -> str:
    """Ngày thiếu file: WAITING (chưa tới hạn, chờ file về - không báo lỗi) hoặc
    LATE (quá hạn SLA -> FAILED + cảnh báo)."""
    deadline = sla_deadline(as_of_date, lag_days, sla_hour)
    return "WAITING" if now_local.replace(tzinfo=None) < deadline else "LATE"


def corrected_days(last_loaded: dict[str, object], silver_done_at: dict[str, object]) -> list[str]:
    """Ngày đã Silver SUCCESS nhưng Bronze lại nhận file SAU lần SUCCESS đó (nguồn gửi file
    sửa / correction) -> Silver của ngày đó đã cũ, phải xử lý lại Silver trước khi dựng Gold.

    last_loaded:    ngày -> _load_ts lớn nhất trong Bronze (mọi bảng nguồn)
    silver_done_at: ngày -> finished_at của lần Silver SUCCESS gần nhất
    """
    return sorted(
        d for d, done in silver_done_at.items() if d in last_loaded and last_loaded[d] > done
    )


def correction_window_start(watermark: str, window_days: int) -> str:
    """Ngày sớm nhất còn soi file sửa: `watermark` - `window_days`.

    Vì sao có cửa sổ: so `_load_ts` của MỌI ngày Bronze trong mỗi lần chạy làm chi phí tăng theo
    số ngày đã nạp. Mà file sửa cho ngày cũ hơn watermark Silver không tự xử lý được (job dừng
    với `CorrectionNeedsReplay`), nên phát hiện sớm hay muộn thì cách xử lý vẫn là replay do
    người vận hành khởi động (ADR-023).
    """
    if window_days < 0:
        raise ValueError(f"correction_window_days phải >= 0, nhận {window_days}")
    return (date.fromisoformat(check_date(watermark)) - timedelta(days=window_days)).isoformat()


def skip_reason(
    latest_published: str | None,
    expected_date: str | None,
    as_of_date: str = "",
    require_progress: bool = False,
    force: bool = False,
) -> str | None:
    """Lần chạy theo lịch có được bỏ qua không (tiết kiệm compute)?

    Trả về lý do bỏ qua, None = chạy.

    Prod chạy 5 lần / sáng (06:30 -> 10:30) để đợi file. Khi Gold của ngày dự kiến đã publish,
    4 lần còn lại chỉ dựng compute để thấy "không có việc" (setup + Auto Loader 15 nguồn +
    lập kế hoạch + view + governance + comment) -> bỏ qua từ đầu.
    Không bao giờ bỏ qua khi: chạy tay 1 ngày (`as_of_date`), smoke test (`require_progress`),
    `force`, hoặc không có ngày dự kiến (dev / test chạy theo file có sẵn).
    File sửa (correction) về SAU khi đã publish được xử lý ở lần chạy của ngày hôm sau, hoặc
    ngay khi chạy tay với `force=true` (runbook).
    """
    if as_of_date or require_progress or force or not expected_date:
        return None
    if latest_published and latest_published >= check_date(expected_date):
        return f"Gold đã publish {latest_published} (ngày dự kiến {expected_date})"
    return None
