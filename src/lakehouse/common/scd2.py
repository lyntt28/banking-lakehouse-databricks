"""SCD Type 2 - lưu lịch sử thay đổi của dimension (vd: khách hàng đổi địa chỉ).

Cột kỹ thuật trong bảng đích:
    row_hash     : hash các cột theo dõi, để phát hiện thay đổi
    valid_from   : ngày bắt đầu hiệu lực
    valid_to     : ngày hết hiệu lực (NULL = đang hiệu lực)
    is_current   : TRUE nếu là bản ghi hiện hành

Cách làm (1 lệnh MERGE, chạy lại an toàn):
    1. build_scd2_staging: so sánh dữ liệu mới với bản hiện hành, tìm bản ghi mới/đổi.
       Bản ghi đổi được nhân đôi: 1 dòng để ĐÓNG bản cũ (merge_key = business key),
       1 dòng để CHÈN bản mới (merge_key = NULL nên không khớp, đi vào nhánh INSERT).
    2. apply_scd2: chạy MERGE vào bảng Delta.

Ngữ nghĩa "daily snapshot": mỗi khách hàng tối đa 1 phiên bản / ngày. Nếu bản hiện hành đã
bắt đầu đúng ngày hiệu lực (file sửa lại / chạy lại cùng ngày có thay đổi) thì CẬP NHẬT TẠI
CHỖ phiên bản đó (_action = 'correct'), không đóng + chèn bản mới. Nhờ vậy khoảng hiệu lực
[valid_from, valid_to] (đóng 2 đầu, theo ngày) không bao giờ chồng lấn và
(customer_id, valid_from) - nguồn của customer_sk - luôn duy nhất.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.common.dates import check_date


def add_row_hash(df: DataFrame, tracked_cols: list[str]) -> DataFrame:
    """Thêm cột row_hash = SHA-256 của các cột theo dõi, để so 1 cột thay vì từng cột.

    NULL đổi thành chữ '<NULL>' trước khi nối: concat_ws bỏ qua NULL, nên không đổi thì
    ('A', NULL) và (NULL, 'A') cùng ra chuỗi 'A' -> cùng hash dù dữ liệu khác nhau.
    Ví dụ: phone='0901', email=NULL -> chuỗi '0901||<NULL>' -> hash.
    """
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in tracked_cols]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *parts), 256))


def build_scd2_staging(
    incoming: DataFrame,
    current: DataFrame,
    key: str,
    tracked_cols: list[str],
    effective_date: str | None = None,
) -> DataFrame:
    """Dựng bảng staging cho lệnh MERGE SCD2 (apply_scd2).

    Input : incoming = dữ liệu mới, mỗi key 1 dòng; current = bản is_current = TRUE của bảng
            đích; key = business key (vd customer_id); tracked_cols = cột theo dõi thay đổi.
    Output: các cột của incoming + row_hash, thêm:
                merge_key  giá trị khóa để MERGE khớp bản cũ; NULL = cố ý KHÔNG khớp
                _action    'close' (đóng bản cũ) | 'insert' (chèn bản mới) |
                           'correct' (sửa tại chỗ bản đã bắt đầu đúng effective_date)

    Ví dụ effective_date = 2026-11-02, bản hiện hành bắt đầu 2026-10-01:
        C1 không đổi          -> không có dòng nào (không đụng bảng đích)
        C2 đổi địa chỉ        -> 2 dòng: (merge_key=C2, close) + (merge_key=NULL, insert)
        C3 khách mới          -> 1 dòng: (merge_key=NULL, insert)
        C4 đổi, nhưng bản hiện hành đã bắt đầu 2026-11-02 (chạy lại cùng ngày)
                              -> 1 dòng: (merge_key=C4, correct)
    """
    # Bước 1: hash dữ liệu mới, lấy hash + ngày bắt đầu của bản hiện hành
    incoming_hashed = add_row_hash(incoming, tracked_cols)
    if "valid_from" in current.columns:
        current_from = F.col("valid_from")
    else:
        current_from = F.lit(None).cast("date")  # bảng đích chưa có cột (lần đầu)
    current_version = current.select(
        F.col(key).alias("_cur_key"),
        F.col("row_hash").alias("_cur_hash"),
        current_from.alias("_cur_from"),
    )

    # Bước 2: so mới với hiện hành
    joined = incoming_hashed.join(
        current_version, incoming_hashed[key] == current_version["_cur_key"], "left"
    )
    is_new_key = F.col("_cur_key").isNull()
    is_changed = F.col("_cur_key").isNotNull() & (F.col("row_hash") != F.col("_cur_hash"))
    new_rows = joined.filter(is_new_key)
    changed_rows = joined.filter(is_changed)

    # Bước 3: trong số dòng đổi, tách dòng mà bản hiện hành bắt đầu đúng effective_date
    # (chạy lại / file sửa cùng ngày) -> sửa tại chỗ, không sinh phiên bản thứ 2 cùng ngày
    if effective_date:
        effective = F.lit(check_date(effective_date)).cast("date")
        started_same_day = F.coalesce(F.col("_cur_from") == effective, F.lit(False))
    else:
        started_same_day = F.lit(False)
    correct_rows = changed_rows.filter(started_same_day)
    changed_rows = changed_rows.filter(~started_same_day)

    # Bước 4: gắn merge_key + _action
    data_cols = incoming_hashed.columns
    key_type = incoming_hashed.schema[key].dataType
    correct = correct_rows.select(
        F.col(key).alias("merge_key"), F.lit("correct").alias("_action"), *data_cols
    )
    close_old = changed_rows.select(
        F.col(key).alias("merge_key"), F.lit("close").alias("_action"), *data_cols
    )
    # merge_key NULL không bao giờ khớp -> MERGE đi vào nhánh INSERT
    insert_new = changed_rows.unionByName(new_rows).select(
        F.lit(None).cast(key_type).alias("merge_key"), F.lit("insert").alias("_action"), *data_cols
    )
    return correct.unionByName(close_old).unionByName(insert_new)


def apply_scd2(staging: DataFrame, target_table: str, key: str, effective_date: str) -> None:
    """MERGE staging vào bảng Delta đích. Chỉ chạy trên Databricks (cần Delta Lake)."""
    from delta.tables import DeltaTable

    effective_date = check_date(effective_date)

    spark = staging.sparkSession
    target = DeltaTable.forName(spark, target_table)
    data_cols = [c for c in staging.columns if c not in ("merge_key", "_action")]
    insert_values = {c: f"s.{c}" for c in data_cols}
    insert_values.update(
        {"valid_from": f"DATE'{effective_date}'", "valid_to": "NULL", "is_current": "TRUE"}
    )

    (
        target.alias("t")
        .merge(staging.alias("s"), f"t.{key} = s.merge_key AND t.is_current = TRUE")
        # sửa tại chỗ phiên bản cùng ngày (giữ valid_from) -> không sinh phiên bản trùng ngày
        .whenMatchedUpdate(
            condition="s._action = 'correct' AND t.row_hash <> s.row_hash",
            set={c: f"s.{c}" for c in data_cols},
        )
        # bản cũ bắt đầu TRƯỚC effective_date nên valid_to = ngày trước >= valid_from
        .whenMatchedUpdate(
            condition="s._action = 'close' AND t.row_hash <> s.row_hash",
            set={
                "valid_to": f"DATE'{effective_date}' - INTERVAL 1 DAY",
                "is_current": "FALSE",
            },
        )
        .whenNotMatchedInsert(condition="s._action = 'insert'", values=insert_values)
        .execute()
    )
