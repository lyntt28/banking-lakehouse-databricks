"""Thao tác DataFrame dùng chung, viết sao cho chạy đúng cả trên Spark classic và serverless.

Trên Databricks serverless (và mọi Spark Connect) `spark.table(...)` trả về
`pyspark.sql.connect.dataframe.DataFrame`, KHÔNG phải `pyspark.sql.dataframe.DataFrame`.
Hai lớp có cùng API nhưng khác cài đặt, nên mọi thao tác phải gọi qua method của chính
object (bound method), không bao giờ qua hàm chưa bind của lớp classic.
"""

from __future__ import annotations

from collections.abc import Iterable
from functools import reduce

from pyspark.sql import DataFrame


def union_all(dfs: Iterable[DataFrame]) -> DataFrame:
    """Nối nhiều DataFrame theo TÊN cột (`unionByName`). Rỗng -> ValueError.

    KHÔNG viết `reduce(DataFrame.unionByName, dfs)`: `DataFrame` import ở đây là lớp
    classic, còn df trên serverless là lớp connect. Hàm chưa bind không kiểm tra kiểu của
    `self`, nên thân hàm classic vẫn chạy với df connect và chạm vào `self._jdf` ->
    `PySparkAttributeError: [JVM_ATTRIBUTE_NOT_SUPPORTED] ... '_jdf' ... not supported on
    serverless compute`. Test local dùng Spark classic nên lỗi này KHÔNG hiện ở CI, chỉ nổ
    khi chạy job thật (sự cố 2026-12-02, task backfill_reset).
    """
    frames = list(dfs)
    if not frames:
        raise ValueError("union_all cần ít nhất 1 DataFrame")
    return reduce(lambda acc, df: acc.unionByName(df), frames)
