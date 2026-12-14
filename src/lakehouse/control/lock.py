"""Khoá ghi (writer lock) dùng chung cho MỌI job ghi Silver / Gold / bảo trì.

`max_concurrent_runs: 1` chỉ chặn 2 lần chạy của CÙNG một job. Job daily, backfill, bảo trì
(OPTIMIZE / VACUUM) và chạy tay notebook Gold vẫn có thể ghi đồng thời -> RESTORE của rollback
có thể xoá dữ liệu job khác vừa ghi, VACUUM có thể xoá file mà RESTORE cần.

Cách làm: bảng `ops.writer_lock`, 1 dòng / tên khoá. Lấy khoá = 1 MERGE (1 commit Delta):
    - chưa có dòng            -> INSERT (mình giữ khoá)
    - có dòng nhưng hết hạn   -> UPDATE sang mình (job trước chết không nhả khoá)
    - có dòng còn hạn          -> không đổi -> đọc lại thấy chủ khác -> WriterBusy
Hai job MERGE cùng lúc: Delta optimistic concurrency cho 1 commit thắng, commit kia lỗi xung
đột -> cũng là WriterBusy. Nhả khoá = DELETE dòng của chính mình.

Re-entrant trong cùng process: daily -> silver.run / gold.run không tự khoá lại chính mình.

Fencing: khoá có hạn (TTL). Job chạy quá hạn có thể đã bị job khác lấy khoá. Trước mỗi commit
quan trọng (publish Silver, kích hoạt batch Gold) job gọi `ensure_held`: gia hạn khoá nếu còn là
chủ, ngược lại dừng với `LockLost` -> không bao giờ ghi khi đã mất khoá. Gọi ở đầu mỗi ngày dữ
liệu cũng là heartbeat: job chạy nhiều ngày liên tiếp không bị hết hạn giữa chừng.
"""

from __future__ import annotations

import contextlib
import uuid
from dataclasses import dataclass

from lakehouse.common.names import fq

LOCK_NAME = "lakehouse_writer"
LOCK_TABLE = "writer_lock"
DEFAULT_TTL_HOURS = 6  # > timeout dài nhất (backfill 4h); job chết -> khoá tự hết hạn

LOCK_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  lock_name STRING,
  owner STRING,
  job STRING,
  acquired_at TIMESTAMP,
  expires_at TIMESTAMP
) USING DELTA
"""


@dataclass
class _HeldLock:
    """Khoá process này đang giữ. `depth` đếm số `writer_lock` lồng nhau (re-entrant)."""

    owner: str
    ttl_hours: int
    depth: int = 1


# (catalog, lock_name) -> khoá đang giữ
_held: dict[tuple[str, str], _HeldLock] = {}


class WriterBusy(RuntimeError):
    """Job ghi khác đang giữ khoá: dừng, không ghi chồng (runbook: chờ / kiểm tra khoá treo)."""


class LockLost(RuntimeError):
    """Khoá đã hết hạn / bị job khác lấy trong lúc job này còn chạy: dừng trước khi ghi."""


def _table(catalog: str) -> str:
    return fq(catalog, "ops", LOCK_TABLE)


def acquire(
    spark, catalog: str, job: str, ttl_hours: int = DEFAULT_TTL_HOURS, lock_name: str = LOCK_NAME
) -> str:
    t = _table(catalog)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fq(catalog, 'ops')}")
    spark.sql(LOCK_DDL.format(table=t))
    me = f"{job}:{uuid.uuid4()}"
    src = (
        f"SELECT '{lock_name}' AS lock_name, '{me}' AS owner, '{job}' AS job, "
        f"current_timestamp() AS acquired_at, "
        f"current_timestamp() + INTERVAL {int(ttl_hours)} HOURS AS expires_at"
    )
    try:
        spark.sql(
            f"MERGE INTO {t} t USING ({src}) s ON t.lock_name = s.lock_name "
            "WHEN MATCHED AND t.expires_at < current_timestamp() THEN UPDATE SET * "
            "WHEN NOT MATCHED THEN INSERT *"
        )
    except Exception as e:  # xung đột commit Delta: job khác vừa lấy khoá
        if "Concurrent" in type(e).__name__ or "Concurrent" in str(e):
            raise WriterBusy(f"Job khác vừa lấy khoá {lock_name}: {e}") from e
        raise
    row = spark.sql(
        f"SELECT owner, job, expires_at FROM {t} WHERE lock_name = '{lock_name}'"
    ).first()
    if row is None or row.owner != me:
        raise WriterBusy(
            f"Khoá {lock_name} đang do job '{row.job if row else '?'}' giữ tới "
            f"{row.expires_at if row else '?'} (ops.writer_lock). Chờ job đó xong; "
            "khoá treo do job chết -> xem docs/incident_runbook.md"
        )
    return me


def release(spark, catalog: str, owner: str, lock_name: str = LOCK_NAME) -> None:
    spark.sql(
        f"DELETE FROM {_table(catalog)} WHERE lock_name = '{lock_name}' AND owner = '{owner}'"
    )


def renew(
    spark, catalog: str, owner: str, ttl_hours: int = DEFAULT_TTL_HOURS, lock_name: str = LOCK_NAME
) -> None:
    """Gia hạn khoá nếu mình vẫn là chủ và khoá chưa hết hạn; ngược lại LockLost."""
    t = _table(catalog)
    spark.sql(
        f"UPDATE {t} SET expires_at = current_timestamp() + INTERVAL {int(ttl_hours)} HOURS "
        f"WHERE lock_name = '{lock_name}' AND owner = '{owner}' "
        "AND expires_at >= current_timestamp()"
    )
    row = spark.sql(
        f"SELECT owner, job, expires_at, expires_at >= current_timestamp() AS valid "
        f"FROM {t} WHERE lock_name = '{lock_name}'"
    ).first()
    if row is None or row.owner != owner or not row.valid:
        holder = f"job '{row.job}'" if row is not None and row.owner != owner else "không ai"
        raise LockLost(
            f"Mất khoá {lock_name} (hiện do {holder} giữ): dừng, không ghi tiếp. "
            "Kiểm tra job đang chạy rồi chạy lại (docs/incident_runbook.md mục 5b)"
        )


def ensure_held(spark, catalog: str, lock_name: str = LOCK_NAME) -> None:
    """Gọi ngay trước commit quan trọng: gia hạn khoá nếu process đang giữ; ngược lại LockLost.

    Fail-closed: process KHÔNG giữ khoá (gọi thẳng hàm publish mà không qua `writer_lock`) cũng
    dừng, vì không có gì chứng minh không có job khác đang ghi cùng lúc."""
    held = _held.get((catalog, lock_name))
    if not held:
        raise LockLost(
            f"Process không giữ khoá {lock_name}: mọi lệnh ghi Silver / Gold phải "
            "chạy trong `writer_lock` (pipelines.*.run làm việc này)"
        )
    renew(spark, catalog, held.owner, held.ttl_hours, lock_name)


def still_held(spark, catalog: str, lock_name: str = LOCK_NAME) -> bool:
    """Job này còn giữ khoá không (gia hạn nếu còn). Dùng trước thao tác dọn dẹp như RESTORE:
    mất khoá / không giữ khoá -> job khác có thể đã ghi, RESTORE sẽ xoá dữ liệu của job đó."""
    try:
        ensure_held(spark, catalog, lock_name)
        return True
    except LockLost:
        return False


@contextlib.contextmanager
def writer_lock(
    spark, catalog: str, job: str, ttl_hours: int = DEFAULT_TTL_HOURS, lock_name: str = LOCK_NAME
):
    key = (catalog, lock_name)
    if held := _held.get(key):
        held.depth += 1
        try:
            yield
        finally:
            held.depth -= 1
        return
    owner = acquire(spark, catalog, job, ttl_hours, lock_name)
    _held[key] = _HeldLock(owner, ttl_hours)
    try:
        yield
    finally:
        _held.pop(key, None)
        release(spark, catalog, owner, lock_name)
