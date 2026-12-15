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
    """Nguồn gửi lại file cho cùng ngày -> chỉ giữ dòng của file nạp SAU CÙNG.

    Input : bronze của 1 bảng (cột STRING + `_source_file`, `_load_ts`, `_as_of_date`).
    Output: (bronze chỉ còn file mới nhất của mỗi nhóm file trong ngày, số dòng bị thay thế).

    "Nhóm file": bảng 1 file / ngày (vd accounts) -> cả bảng là 1 nhóm. Bảng nhiều file / ngày
    theo data contract (`REQUIRED_FILE_GROUPS`, vd 9 file KPI thẻ) -> mỗi nhóm thay thế riêng.

    Ví dụ, ngày 2026-11-02 của bảng accounts:
        _source_file         _load_ts  -> kết quả
        accounts.csv         06:00     bỏ (có file mới hơn)
        accounts_fix.csv     09:00     giữ
    Hai file cùng `_load_ts` -> giữ file có tên lớn hơn (so sánh chuỗi).

    Không có cột lineage (test thuần) -> giữ nguyên. `total` = số dòng của `df` nếu đã biết
    (manifest) -> bớt 1 lần đếm.
    """
    has_lineage_cols = "_source_file" in df.columns and "_load_ts" in df.columns
    if not has_lineage_cols:
        return df, 0
    rows_before = df.count() if total is None else total

    # Bước 1: mỗi dòng thuộc nhóm file nào (cột tạm `_grp`)
    file_groups = REQUIRED_FILE_GROUPS.get(table, ())
    file_name = F.regexp_extract(F.col("_source_file"), r"([^/]*)$", 1)  # bỏ thư mục
    if file_groups:
        # "05_balance_eop_20261102_v2.txt" -> nhóm "05_balance_eop"
        group_pattern = "^(" + "|".join(file_groups) + ")"
        file_group = F.regexp_extract(file_name, group_pattern, 1)
    else:
        file_group = F.lit("")  # 1 file / ngày: cả bảng là 1 nhóm
    df = df.withColumn("_grp", file_group)

    # Bước 2: cửa sổ = 1 ngày dữ liệu x 1 nhóm file
    if "_as_of_date" in df.columns:
        same_day_same_group = Window.partitionBy("_as_of_date", "_grp")
    else:
        same_day_same_group = Window.partitionBy("_grp")

    # Bước 3: giữ file nạp sau cùng trong cửa sổ
    df = df.withColumn("_latest_load_ts", F.max("_load_ts").over(same_day_same_group))
    df = df.filter(F.col("_load_ts") == F.col("_latest_load_ts"))

    # Bước 4: hoà `_load_ts` -> giữ file có tên lớn hơn
    # (2 bước cột phẳng, không dùng struct: plan lớn + struct làm optimizer Spark tốn bộ nhớ)
    df = df.withColumn("_latest_file", F.max("_source_file").over(same_day_same_group))
    df = df.filter(F.col("_source_file") == F.col("_latest_file"))

    kept = df.drop("_grp", "_latest_load_ts", "_latest_file")
    return kept, rows_before - kept.count()


def drop_exact_duplicates(df: DataFrame, total: int | None = None) -> tuple[DataFrame, int]:
    """Bỏ dòng trùng y hệt trong lô (so mọi cột dữ liệu, bỏ qua cột kỹ thuật như `_load_ts`).

    Output: (df đã bỏ trùng, số dòng đã bỏ). `total` = số dòng của `df` nếu đã biết.
    Dòng trùng KHÓA nhưng khác nội dung KHÔNG bỏ ở đây: rule `*_key_unique` sẽ cách ly chúng.
    """
    rows_before = df.count() if total is None else total
    data_cols = [c for c in df.columns if c not in TECH_COLS]
    deduped = df.dropDuplicates(data_cols)
    return deduped, rows_before - deduped.count()


def cast_columns(df: DataFrame, spec: SilverTable) -> DataFrame:
    """Bronze (mọi cột STRING) -> cột đích đã ép kiểu, theo cấu hình `spec.cast`.

    Cột output, theo thứ tự:
        1. cột đích trong `spec.cast` (vd account_id string, balance decimal(22,2), open_date date)
        2. `_raw_<c>` cho cột trong `spec.raw_cols`: giá trị gốc, để rule phân biệt
           "nguồn để trống" với "nguồn có giá trị nhưng sai định dạng"
        3. cột kỹ thuật `_source_file`, `_as_of_date`, `_load_ts` (nếu có)
        4. `_rescued_data`: cột lạ của nguồn (rule SCHEMA_DRIFT kiểm tra)
    Sau đó chạy `spec.derive_for_dq` nếu bảng có (cột phụ cho rule, vd nhóm nợ tính lại).
    """
    # Cột mới thêm ở nguồn: file cũ chưa có -> thêm cột NULL để ép kiểu không lỗi
    for col_name in spec.optional:
        if col_name not in df.columns:
            df = df.withColumn(col_name, F.lit(None).cast("string"))

    # 1. cột đích. `make_column` là hàm lưu trong cấu hình (vd _num("balance")), gọi mới ra Column
    selected = []
    for target_name, make_column in spec.cast.items():
        selected.append(make_column().alias(target_name))

    # 2. giá trị gốc cho rule
    for col_name in spec.raw_cols:
        selected.append(blank_to_null(col_name).alias(f"_raw_{col_name}"))

    # 3. cột kỹ thuật từ Bronze
    for tech_col in ["_source_file", "_as_of_date", "_load_ts"]:
        if tech_col in df.columns:
            selected.append(F.col(tech_col))

    # 4. giữ để kiểm tra SCHEMA_DRIFT (bỏ khỏi bản valid ở helper_cols); bronze cũ không có
    # cột này -> NULL
    if "_rescued_data" in df.columns:
        selected.append(F.col("_rescued_data"))
    else:
        selected.append(F.lit(None).cast("string").alias("_rescued_data"))

    out = df.select(*selected)
    if spec.derive_for_dq:
        out = spec.derive_for_dq(out)
    return out


def add_dup_key_count(df: DataFrame, key: list[str]) -> DataFrame:
    """Thêm `_dup_key_count` = số dòng trong lô có cùng khóa `key` (1 = khóa duy nhất).

    Rule `*_key_unique` ("_dup_key_count = 1") dùng cột này. Dòng có khóa NULL luôn được 1: không
    gộp các khóa NULL với nhau (khóa NULL đã có rule not_null riêng bắt).
    """
    rows_with_same_key = Window.partitionBy(*key)

    any_key_null = F.col(key[0]).isNull()
    for key_col in key[1:]:
        any_key_null = any_key_null | F.col(key_col).isNull()

    count_same_key = F.count(F.lit(1)).over(rows_with_same_key)
    return df.withColumn("_dup_key_count", F.when(any_key_null, F.lit(1)).otherwise(count_same_key))


def add_fk_flag(df: DataFrame, col: str, ref_keys: DataFrame) -> DataFrame:
    """Thêm `_fk_ok` = TRUE nếu giá trị `df[col]` có trong `ref_keys` (khóa ngoại tồn tại).

    `ref_keys`: DataFrame 1 cột, vd mọi customer_id của lô core_customers. Rule
    `customer_exists` ("_fk_ok") cách ly tài khoản của khách hàng không tồn tại.
    """
    ref_col = ref_keys.columns[0]
    known_keys = (
        ref_keys.select(F.col(ref_col).alias("_ref_key"))
        .distinct()  # distinct: LEFT JOIN không nhân bản dòng của df
        .withColumn("_fk_hit", F.lit(True))
    )
    joined = df.join(known_keys, df[col] == known_keys["_ref_key"], "left")
    # không khớp -> _fk_hit NULL -> FALSE
    joined = joined.withColumn("_fk_ok", F.coalesce(F.col("_fk_hit"), F.lit(False)))
    return joined.drop("_ref_key", "_fk_hit")


HELPER_PREFIXES = ("_raw_", "_dup_key_count", "_fk_ok", "_rescued_data")


def helper_cols(df: DataFrame) -> list[str]:
    """Cột phụ chỉ để chạy rule DQ, bỏ khỏi bản valid trước khi ghi Silver.

    Ví dụ [account_id, balance, _raw_balance, _dup_key_count, _fk_ok]
        -> [_raw_balance, _dup_key_count, _fk_ok]. debt_group_calc: nhóm nợ tính lại của loans.
    """
    helpers = []
    for c in df.columns:
        if c.startswith(HELPER_PREFIXES) or c == "debt_group_calc":
            helpers.append(c)
    return helpers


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

    Input : bronze của 1 bảng, cấu hình `spec` (silver_tables.py), `ref_keys` = khóa của bảng cha
            nếu bảng có khóa ngoại (vd core_accounts cần customer_id của core_customers).
    Output: SilverResult (valid -> ghi Silver, quarantine -> ops.dq_quarantine, các số đếm để
            đối soát bronze = silver + quarantine + exact_dupes + superseded).
    `total` = số dòng bronze nếu đã biết (manifest): 2 lần đếm thay vì 4.
    """
    # 1. file gửi lại cùng ngày: chỉ giữ file mới nhất
    df, superseded = latest_delivery(bronze, spec.name, total)

    # 2. bỏ dòng trùng y hệt
    rows_after_step_1 = None if total is None else total - superseded
    df, dupes = drop_exact_duplicates(df, rows_after_step_1)

    # 3. ép kiểu STRING -> kiểu đích (sai định dạng -> NULL, không làm hỏng job)
    df = cast_columns(df, spec)

    # 4. cột phụ cho rule: đếm trùng khóa, cờ khóa ngoại
    df = add_dup_key_count(df, spec.key)
    if spec.fk:
        if ref_keys is None:
            raise ValueError(f"{spec.name}: cần ref_keys cho khóa ngoại {spec.fk}")
        fk_col = spec.fk[0]
        df = add_fk_flag(df, fk_col, ref_keys)

    # 5. DQ: tách dòng hợp lệ / dòng bị cách ly
    valid, quarantine = apply_dq(df, spec.dq_rules, keep_warnings=spec.keep_warnings)

    # 6. bản valid: bỏ cột phụ, thêm cột nghiệp vụ riêng của bảng (nếu có)
    valid = valid.drop(*helper_cols(valid))
    if spec.derive_output:
        valid = spec.derive_output(valid)
    return SilverResult(
        valid=valid, quarantine=quarantine, checked=df, exact_dupes=dupes, superseded=superseded
    )


def quarantine_records(quarantine: DataFrame, table: str, run_id: str) -> DataFrame:
    """Định dạng bảng ops.dq_quarantine. Mọi bảng chung 1 schema: bản ghi lỗi giữ nguyên dưới
    dạng JSON (record_json) vì mỗi bảng có cột khác nhau.

    Output: run_id, table_name, failed_rules, record_json, _source_file, quarantined_at.
    Ví dụ dòng {"account_id": "A1", "balance": null} vi phạm balance_valid
        -> failed_rules ["balance_valid"], record_json '{"account_id":"A1"}' (to_json bỏ NULL).
    """
    data_cols = [c for c in quarantine.columns if c != "_failed_rules"]
    if "_source_file" in data_cols:
        source_file = F.col("_source_file")
    else:  # test thuần không có cột lineage
        source_file = F.lit(None).cast("string").alias("_source_file")
    return quarantine.select(
        F.lit(run_id).alias("run_id"),
        F.lit(table).alias("table_name"),
        F.col("_failed_rules").alias("failed_rules"),
        F.to_json(F.struct(*data_cols)).alias("record_json"),
        source_file,
        F.current_timestamp().alias("quarantined_at"),
    )
