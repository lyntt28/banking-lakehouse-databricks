"""Giám sát độc lập với job daily: chạy theo lịch riêng, có vấn đề -> job FAILED -> email.

Vì sao là job riêng: nếu job daily không chạy (lịch bị tắt, workspace lỗi, job treo), không task
nào bên trong nó báo được. Job này chỉ ĐỌC bảng ops.* và trả lời 2 câu hỏi:

    1. freshness - batch Gold mới nhất có đủ mới không? (dashboard đang hiện số cũ?)
    2. dq_spike  - tỷ lệ lỗi của 1 rule DQ có tăng đột biến so với các lần chạy trước không?
                   Bắt cả rule WARN (không chặn pipeline) và rule FAIL còn dưới ngưỡng dừng:
                   lỗi tăng dần từ 0.5% lên 4% vẫn "pass" gate 5% nhưng là dấu hiệu nguồn hỏng.

Quyết định (có vấn đề hay không) là hàm thuần Python -> test không cần Spark.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from statistics import median

from lakehouse.common.dates import check_date
from lakehouse.common.names import fq


@dataclass(frozen=True)
class Issue:
    check: str  # freshness | dq_spike
    detail: str

    def __str__(self) -> str:
        return f"[{self.check}] {self.detail}"


# ---------------------------------------------------------------- quy tắc (thuần Python)
def freshness_issues(latest_published: str | None, today: str, max_age_days: int) -> list[Issue]:
    """Batch Gold mới nhất phải trong `max_age_days` ngày (nguồn chốt số cuối ngày, gửi file
    sáng hôm sau -> prod: 1)."""
    if latest_published is None:
        return [
            Issue("freshness", "chưa có batch Gold nào được kích hoạt (ops.published_batches rỗng)")
        ]
    age = (
        date.fromisoformat(check_date(today))
        - date.fromisoformat(check_date(str(latest_published)))
    ).days
    if age > max_age_days:
        return [
            Issue(
                "freshness",
                f"Gold cũ {age} ngày (batch mới nhất {latest_published}, "
                f"cho phép {max_age_days}): job daily lỗi / trễ / không chạy?",
            )
        ]
    return []


@dataclass(frozen=True)
class DqRun:
    table_name: str
    rule_name: str
    run_ts: str  # chỉ dùng để sắp thứ tự
    fail_pct: float


def dq_spike_issues(
    history: list[DqRun], factor: float = 2.0, min_pct: float = 0.5, baseline_runs: int = 7
) -> list[Issue]:
    """Rule nào có lần chạy MỚI NHẤT >= `min_pct` % VÀ > `factor` x trung vị `baseline_runs`
    lần trước đó. Cần ít nhất 3 lần chạy trước để có mốc so sánh.

    `min_pct` tránh báo động vì dao động nhỏ (0.01% -> 0.03% là "gấp 3" nhưng vô nghĩa)."""
    by_rule: dict[tuple[str, str], list[DqRun]] = {}
    for r in history:
        by_rule.setdefault((r.table_name, r.rule_name), []).append(r)
    issues = []
    for (table, rule), runs in sorted(by_rule.items()):
        runs = sorted(runs, key=lambda r: r.run_ts)
        latest, previous = runs[-1], runs[:-1][-baseline_runs:]
        if len(previous) < 3 or latest.fail_pct < min_pct:
            continue
        base = median(r.fail_pct for r in previous)
        if latest.fail_pct > factor * base:
            issues.append(
                Issue(
                    "dq_spike",
                    f"{table}.{rule}: {latest.fail_pct:.2f}% lỗi, "
                    f"trung vị {len(previous)} lần trước {base:.2f}%",
                )
            )
    return issues


# ---------------------------------------------------------------- đọc ops.*
def latest_published_date(spark, catalog: str) -> str | None:
    t = fq(catalog, "ops", "published_batches")
    if not spark.catalog.tableExists(t):
        return None
    v = spark.sql(f"SELECT max(as_of_date) FROM {t}").first()[0]
    return str(v) if v else None


def dq_history(spark, catalog: str, days: int = 30) -> list[DqRun]:
    t = fq(catalog, "ops", "dq_results")
    if not spark.catalog.tableExists(t):
        return []
    rows = spark.sql(
        f"SELECT table_name, rule_name, CAST(run_ts AS STRING) AS run_ts, fail_pct "
        f"FROM {t} WHERE run_ts >= current_timestamp() - INTERVAL {int(days)} DAYS"
    ).collect()
    return [DqRun(r.table_name, r.rule_name, r.run_ts, float(r.fail_pct or 0)) for r in rows]


def check_all(spark, catalog: str, today: str, max_age_days: int) -> list[Issue]:
    return freshness_issues(
        latest_published_date(spark, catalog), today, max_age_days
    ) + dq_spike_issues(dq_history(spark, catalog))
