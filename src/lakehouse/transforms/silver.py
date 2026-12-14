"""Silver: bronze (mọi cột STRING) -> dữ liệu đã ép kiểu, khử trùng, qua DQ gate.

Luồng cho mỗi bảng (xem `prepare_silver`):
    0. Nguồn gửi lại file cho cùng ngày (correction): file nạp SAU CÙNG thay thế TOÀN BỘ file
       trước của cùng bảng (cùng nhóm file theo data contract) -> đếm `superseded`. Không làm
       vậy thì khóa có giá trị sửa xuất hiện 2 lần -> cả 2 bị quarantine (trùng khóa) và Silver
       giữ nguyên giá trị CŨ; dòng nguồn rút khỏi file sửa cũng không mất.
    1. Lọc theo _as_of_date, bỏ dòng trùng HOÀN TOÀN (trong 1 file) -> đếm `exact_dupes`.
    2. Ép kiểu an toàn bằng try_cast / try_to_timestamp: giá trị sai định dạng thành NULL
       (không làm hỏng job khi Databricks bật ANSI mode).
    3. Thêm cột hỗ trợ cho rule: `_dup_key_count` (trùng khóa nhưng khác nội dung),
       `_fk_ok` (khóa ngoại tồn tại), `_raw_*` (giá trị gốc: phân biệt "trống" / "sai định dạng").
    4. `apply_dq` tách valid / quarantine. Đối soát: bronze = silver + quarantine + exact_dupes
       + superseded.

Cấu hình từng bảng (ép kiểu, khóa, rule DQ) ở transforms/silver_tables.py.
Module này chỉ biến đổi DataFrame, không ghi bảng. Phần ghi Delta (MERGE / SCD2 / ghi đè
ngày) ở pipelines/silver.py (`publish`, `write_silver`) và common/delta_io.py.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.contract import REQUIRED_FILE_GROUPS
from lakehouse.transforms.dq import apply_dq
from lakehouse.transforms.silver_tables import TECH_COLS, SilverTable, blank_to_null


# ---------------------------------------------------------------- các bước
def latest_delivery(df: DataFrame, table: str, total: int | None = None) -> tuple[DataFrame, int]:
    """Giữ dòng của file nạp SAU CÙNG (max `_load_ts`, hoà thì tên file lớn hơn) trong từng nhóm
    file của ngày: bảng 1 file / ngày -> cả bảng là 1 nhóm; bảng nhiều nhóm (data contract
    `REQUIRED_FILE_GROUPS`, vd 9 file KPI thẻ) -> mỗi nhóm thay thế riêng.
    Trả về (df, số dòng bị thay thế). Không có cột lineage (test thuần) -> giữ nguyên.
    `total` = số dòng của `df` nếu đã biết (manifest) -> bớt 1 lần đếm."""
    if not {"_source_file", "_load_ts"} <= set(df.columns):
        return df, 0
    groups = REQUIRED_FILE_GROUPS.get(table, ())
    base = F.regexp_extract(F.col("_source_file"), r"([^/]*)$", 1)
    grp = F.regexp_extract(base, "^(" + "|".join(groups) + ")", 1) if groups else F.lit("")
    w = (
        Window.partitionBy("_as_of_date", "_grp")
        if "_as_of_date" in df.columns
        else Window.partitionBy("_grp")
    )
    # 2 bước cột phẳng (không dùng struct: plan lớn + struct làm optimizer Spark tốn bộ nhớ)
    kept = (
        df.withColumn("_grp", grp)
        .withColumn("_latest", F.max("_load_ts").over(w))
        .filter(F.col("_load_ts") == F.col("_latest"))
        .withColumn("_latest", F.max("_source_file").over(w))
        .filter(F.col("_source_file") == F.col("_latest"))
        .drop("_grp", "_latest")
    )
    return kept, (df.count() if total is None else total) - kept.count()


def drop_exact_duplicates(df: DataFrame, total: int | None = None) -> tuple[DataFrame, int]:
    """Bỏ dòng trùng y hệt (không tính cột kỹ thuật). Trả về (df, số dòng đã bỏ).
    `total` = số dòng của `df` nếu đã biết -> bớt 1 lần đếm."""
    data_cols = [c for c in df.columns if c not in TECH_COLS]
    deduped = df.dropDuplicates(data_cols)
    return deduped, (df.count() if total is None else total) - deduped.count()


def cast_columns(df: DataFrame, spec: SilverTable) -> DataFrame:
    """Chọn cột đích đã ép kiểu + _raw_* + cột kỹ thuật (_source_file, _as_of_date, _load_ts)."""
    for c in spec.optional:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    sel = [make().alias(name) for name, make in spec.cast.items()]
    sel += [blank_to_null(c).alias(f"_raw_{c}") for c in spec.raw_cols]
    sel += [F.col(c) for c in ["_source_file", "_as_of_date", "_load_ts"] if c in df.columns]
    # giữ để kiểm tra SCHEMA_DRIFT (bỏ khỏi bản valid ở helper_cols); bronze cũ không có -> NULL
    sel.append(
        F.col("_rescued_data")
        if "_rescued_data" in df.columns
        else F.lit(None).cast("string").alias("_rescued_data")
    )
    out = df.select(*sel)
    return spec.derive_for_dq(out) if spec.derive_for_dq else out


def add_dup_key_count(df: DataFrame, key: list[str]) -> DataFrame:
    """Số dòng cùng khóa trong lô. NULL key đếm riêng từng dòng (đã có rule not_null)."""
    w = Window.partitionBy(*key)
    any_null = (
        F.greatest(*[F.col(k).isNull() for k in key]) if len(key) > 1 else F.col(key[0]).isNull()
    )
    return df.withColumn(
        "_dup_key_count", F.when(any_null, F.lit(1)).otherwise(F.count(F.lit(1)).over(w))
    )


def add_fk_flag(df: DataFrame, col: str, ref_keys: DataFrame) -> DataFrame:
    """_fk_ok = TRUE nếu df[col] có trong ref_keys (DataFrame 1 cột cùng tên)."""
    ref = (
        ref_keys.select(F.col(ref_keys.columns[0]).alias("_ref_key"))
        .distinct()
        .withColumn("_fk_hit", F.lit(True))
    )
    return (
        df.join(ref, df[col] == ref["_ref_key"], "left")
        .withColumn("_fk_ok", F.coalesce(F.col("_fk_hit"), F.lit(False)))
        .drop("_ref_key", "_fk_hit")
    )


HELPER_PREFIXES = ("_raw_", "_dup_key_count", "_fk_ok", "_rescued_data")


def helper_cols(df: DataFrame) -> list[str]:
    return [c for c in df.columns if c.startswith(HELPER_PREFIXES) or c == "debt_group_calc"]


@dataclass
class SilverResult:
    valid: DataFrame  # sẵn sàng MERGE (đã bỏ cột phụ, có debt_group/is_npl cho loans)
    quarantine: DataFrame  # mọi cột + _failed_rules
    checked: DataFrame  # bản trước DQ, để dq_summary
    exact_dupes: int  # số dòng trùng y hệt đã bỏ
    superseded: int = 0  # số dòng của lần giao file cũ hơn đã bỏ

    def known_keys(self, col: str) -> DataFrame:
        """Mọi khóa có trong lô nguồn (kể cả bản ghi bị quarantine vì lỗi thuộc tính khác).

        Dùng làm tham chiếu FK: tài khoản của KH có ngày sinh sai định dạng vẫn là tài khoản
        của một KH CÓ THẬT -> không quarantine theo; chỉ quarantine khi KH không tồn tại.
        """
        return self.checked.select(col).filter(F.col(col).isNotNull()).distinct()

    def control_totals(self, expr: str) -> tuple[float, float]:
        """(tổng |expr| của lô nguồn, tổng |expr| của phần bị cách ly). Giá trị trị tuyệt đối:
        dòng dư nợ âm bị cách ly vẫn là một khoản tiền bị loại khỏi báo cáo."""
        amount = F.abs(F.expr(expr))

        def total(df: DataFrame) -> float:
            return float(df.agg(F.sum(amount)).first()[0] or 0)

        return total(self.checked), total(self.quarantine)


def prepare_silver(
    bronze: DataFrame,
    spec: SilverTable,
    ref_keys: DataFrame | None = None,
    total: int | None = None,
) -> SilverResult:
    """Toàn bộ logic Silver cho 1 lô bronze (thuần Spark, test được không cần Delta).
    `total` = số dòng bronze nếu đã biết (manifest): 2 lần đếm thay vì 4."""
    df, superseded = latest_delivery(bronze, spec.name, total)
    df, dupes = drop_exact_duplicates(df, None if total is None else total - superseded)
    df = cast_columns(df, spec)
    df = add_dup_key_count(df, spec.key)
    if spec.fk:
        if ref_keys is None:
            raise ValueError(f"{spec.name}: cần ref_keys cho khóa ngoại {spec.fk}")
        df = add_fk_flag(df, spec.fk[0], ref_keys)
    valid, quarantine = apply_dq(df, spec.dq_rules, keep_warnings=spec.keep_warnings)
    valid = valid.drop(*helper_cols(valid))
    if spec.derive_output:
        valid = spec.derive_output(valid)
    return SilverResult(
        valid=valid, quarantine=quarantine, checked=df, exact_dupes=dupes, superseded=superseded
    )


def quarantine_records(quarantine: DataFrame, table: str, run_id: str) -> DataFrame:
    """Định dạng bảng ops.dq_quarantine (record_json giữ nguyên bản ghi lỗi)."""
    data_cols = [c for c in quarantine.columns if c != "_failed_rules"]
    return quarantine.select(
        F.lit(run_id).alias("run_id"),
        F.lit(table).alias("table_name"),
        F.col("_failed_rules").alias("failed_rules"),
        F.to_json(F.struct(*data_cols)).alias("record_json"),
        F.col("_source_file")
        if "_source_file" in data_cols
        else F.lit(None).cast("string").alias("_source_file"),
        F.current_timestamp().alias("quarantined_at"),
    )
