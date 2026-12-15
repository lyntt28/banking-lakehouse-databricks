"""Quy tắc nghiệp vụ ngân hàng dùng chung.

Phân nhóm nợ theo số ngày quá hạn (DPD - days past due), phương pháp định lượng
theo Thông tư 11/2021/TT-NHNN:
    Nhóm 1 (đủ tiêu chuẩn):   DPD < 10
    Nhóm 2 (cần chú ý):       10 <= DPD < 90
    Nhóm 3 (dưới tiêu chuẩn): 90 <= DPD < 180
    Nhóm 4 (nghi ngờ):        180 <= DPD < 360
    Nhóm 5 (có khả năng mất vốn): DPD >= 360
Nợ xấu (NPL) = nhóm 3, 4, 5.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F

# Bản Python và bản Spark dưới đây phải cùng ngưỡng: tests/test_banking.py so 2 bản với nhau.


def debt_group_from_dpd(dpd: int | None) -> int | None:
    """Bản Python thuần, dùng để test và kiểm tra nhanh."""
    if dpd is None:
        return None
    if dpd < 0:
        raise ValueError("DPD must be >= 0")
    if dpd < 10:
        return 1
    if dpd < 90:
        return 2
    if dpd < 180:
        return 3
    if dpd < 360:
        return 4
    return 5


def debt_group_col(dpd: Column) -> Column:
    """Bản Spark, dùng trong pipeline: df.withColumn('debt_group', debt_group_col(F.col('dpd'))).

    CASE WHEN dừng ở điều kiện ĐÚNG ĐẦU TIÊN, nên mỗi nhánh chỉ cần cận trên.
    Ví dụ: DPD 0 -> 1, DPD 15 -> 2, DPD 90 -> 3, DPD 400 -> 5.
    """
    return (
        F.when(dpd.isNull(), F.lit(None))
        .when(dpd < 10, F.lit(1))
        .when(dpd < 90, F.lit(2))
        .when(dpd < 180, F.lit(3))
        .when(dpd < 360, F.lit(4))
        .otherwise(F.lit(5))
        .cast("int")
    )


def is_npl_col(debt_group: Column) -> Column:
    """Nợ xấu: nhóm 3 trở lên."""
    return debt_group >= 3
