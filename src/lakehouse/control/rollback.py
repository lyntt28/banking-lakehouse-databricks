"""Rollback sau lỗi publish (Silver và Gold dùng chung).

Trước khi ghi, publish lưu version Delta của từng bảng (`ops.publish_versions`). Lỗi giữa chừng
-> RESTORE các bảng đã ghi về version đó, nhưng CHỈ khi an toàn (`rollback_decision`).
"""

from __future__ import annotations

from lakehouse.common.names import fq
from lakehouse.common.ops_log import log
from lakehouse.control.lock import still_held
from lakehouse.control.runs import table_version


def rollback_statements(versions: list[tuple[str, int | None, int | None]]) -> list[str]:
    """SQL đưa các bảng về trạng thái TRƯỚC publish. versions: (bảng, version_before, hiện tại).

    - version_before NULL + bảng đang tồn tại: bảng được tạo trong lần publish lỗi -> DROP
    - hiện tại == version_before: bảng chưa bị ghi -> bỏ qua
    - còn lại: RESTORE về version_before
    """
    out = []
    for table, before, current in versions:
        if before is None:
            if current is not None:
                out.append(f"DROP TABLE IF EXISTS {table}")
        elif current != before:
            out.append(f"RESTORE TABLE {table} TO VERSION AS OF {int(before)}")
    return out


def rollback_decision(lock_held: bool, activated: bool) -> str:
    """Publish lỗi: có được RESTORE các bảng đã ghi không (thuần Python, test được).

    - mất khoá ghi  -> "skip_lock_lost": job khác có thể đã ghi sau mình, RESTORE sẽ xoá dữ
      liệu của job đó. Phần ghi dở của mình để lần chạy sau / người vận hành dọn.
    - đã kích hoạt  -> "skip_activated": con trỏ đang trỏ batch này (Gold), RESTORE làm view
      trỏ vào batch không còn dữ liệu.
    - còn lại       -> "rollback".
    """
    if not lock_held:
        return "skip_lock_lost"
    if activated:
        return "skip_activated"
    return "rollback"


def safe_rollback(spark, catalog: str, run_id: str, activated: bool = False) -> tuple[str, list]:
    """Rollback sau lỗi publish, chỉ khi an toàn (xem `rollback_decision`). Trả về
    (quyết định, các lệnh đã chạy)."""
    decision = rollback_decision(still_held(spark, catalog), activated)
    if decision != "rollback":
        return decision, []
    return decision, rollback_publish(spark, catalog, run_id)


def rollback_after_failure(spark, catalog: str, layer: str, day: str, run_id: str,
                   activated: bool = False) -> str:
    """Rollback an toàn sau lỗi publish; trả về ghi chú để nối vào message của run.
    Dùng chung cho Silver và Gold."""
    try:
        decision, undone = safe_rollback(spark, catalog, run_id, activated)
    except Exception as rb:  # rollback cũng lỗi: xử lý tay (incident runbook mục 5)
        log(f"{layer}_rollback_failed", as_of_date=day, run_id=run_id, error=str(rb))
        return f" | ROLLBACK FAILED {type(rb).__name__}: {rb}"
    if decision == "skip_lock_lost":
        log(f"{layer}_lock_lost", as_of_date=day, run_id=run_id)
        return " | mất khoá ghi: KHÔNG rollback (job khác có thể đã ghi), xem runbook mục 5b"
    if decision == "skip_activated":
        return " | batch ĐÃ kích hoạt: không rollback (runbook mục 5)"
    if undone:
        log(f"{layer}_rolled_back", as_of_date=day, run_id=run_id, statements=undone)
        return f" | rollback {len(undone)} bảng về version trước publish"
    return ""


def rollback_publish(spark, catalog: str, run_id: str) -> list[str]:
    """Publish Gold lỗi TRƯỚC khi kích hoạt batch (vd: bảng thứ 3/18): đưa mọi bảng đã ghi về
    version trước publish -> dọn dòng của batch lỗi. Không gọi sau khi đã kích hoạt (con trỏ
    sẽ trỏ vào batch bị xoá, xem pipelines/gold.py). Trả về các lệnh đã chạy."""
    t = fq(catalog, "ops", "publish_versions")
    rows = spark.sql(f"SELECT table_name, version_before FROM {t} "
                     f"WHERE run_id = '{run_id}'").collect()
    stmts = rollback_statements([(r.table_name, r.version_before,
                                  table_version(spark, r.table_name)) for r in rows])
    for sql in stmts:
        spark.sql(sql)
    return stmts
