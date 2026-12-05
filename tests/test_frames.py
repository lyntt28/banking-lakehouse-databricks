"""`union_all` phải chạy đúng trên cả Spark classic và Spark Connect (serverless).

Tái hiện sự cố 2026-12-02 (job `rebuild_bronze_silver_gold`, task `backfill_reset`):
`record_dq` gọi `reduce(DataFrame.unionByName, ...)`. Hàm chưa bind của lớp classic chạy
với df của Spark Connect -> `self._jdf` -> PySparkAttributeError JVM_ATTRIBUTE_NOT_SUPPORTED.
Spark local trong CI là classic nên lỗi không hiện; `ConnectLikeDataFrame` giả lập đúng
hành vi chặn `_jdf` của lớp connect để test bắt được bug ngay ở unit test.
"""

from functools import reduce

import pytest
from pyspark.sql import DataFrame

from lakehouse.common.frames import union_all

JVM_ATTRS = ("_jseq", "_jdf", "_jmap", "_jcols")


class ConnectLikeDataFrame:
    """Giống `pyspark.sql.connect.dataframe.DataFrame`: KHÔNG kế thừa lớp classic và chặn
    mọi truy cập vào thuộc tính JVM."""

    def __init__(self, rows: list):
        self.rows = rows

    def __getattr__(self, name: str):
        if name in JVM_ATTRS:
            raise AttributeError(
                f"[JVM_ATTRIBUTE_NOT_SUPPORTED] Directly accessing the underlying Spark "
                f"driver JVM using the attribute '{name}' is not supported on serverless "
                "compute."
            )
        raise AttributeError(name)

    def unionByName(self, other, allowMissingColumns: bool = False):  # noqa: N803
        return ConnectLikeDataFrame(self.rows + other.rows)


def test_unbound_classic_method_is_the_bug_being_fixed():
    """Chốt lại nguyên nhân gốc: cách viết cũ nổ với df kiểu connect."""
    frames = [ConnectLikeDataFrame([i]) for i in range(3)]
    with pytest.raises(AttributeError, match="JVM_ATTRIBUTE_NOT_SUPPORTED"):
        reduce(DataFrame.unionByName, frames)


def test_union_all_works_on_connect_like_dataframes():
    frames = [ConnectLikeDataFrame([i]) for i in range(3)]
    assert union_all(frames).rows == [0, 1, 2]


def test_union_all_single_frame_is_returned_unchanged():
    df = ConnectLikeDataFrame([1])
    assert union_all([df]) is df


def test_union_all_rejects_empty():
    with pytest.raises(ValueError):
        union_all([])


def test_union_all_accepts_generator():
    assert union_all(ConnectLikeDataFrame([i]) for i in range(2)).rows == [0, 1]


def test_union_all_on_real_spark_unions_by_name(spark):
    a = spark.createDataFrame([(1, "a")], "x int, y string")
    b = spark.createDataFrame([("b", 2)], "y string, x int")
    out = union_all([a, b])
    assert out.columns == ["x", "y"]
    assert sorted(r.x for r in out.collect()) == [1, 2]
