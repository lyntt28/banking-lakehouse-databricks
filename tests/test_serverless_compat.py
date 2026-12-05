"""Code chạy trên Databricks serverless (Free Edition) không được dùng API bị chặn ở đó."""

import re
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
# NOT_SUPPORTED_WITH_SERVERLESS: cache/persist, RDD / SparkContext
BANNED = re.compile(r"\.(cache|persist|unpersist)\(\)|\bsparkContext\b|\.rdd\b")

# Gọi method của *class* pyspark.sql cổ điển (unbound) thay vì của instance: dưới Spark Connect
# object là `pyspark.sql.connect.dataframe.DataFrame`, bản cổ điển lại với tới `self._jdf` ->
# PySparkAttributeError [JVM_ATTRIBUTE_NOT_SUPPORTED]. Viết `a.unionByName(b)`, đừng viết
# `DataFrame.unionByName(a, b)` hay `reduce(DataFrame.unionByName, dfs)`.
# `Window` không nằm trong danh sách: method của nó là static/classmethod, dùng được.
UNBOUND_CLASSES = (
    "DataFrame",
    "DataFrameNaFunctions",
    "DataFrameReader",
    "DataFrameStatFunctions",
    "DataFrameWriter",
    "DataFrameWriterV2",
    "Column",
    "GroupedData",
    "PandasCogroupedOps",
    "Observation",
    "Row",
    "UDFRegistration",
)
UNBOUND = re.compile(
    r"(?<!\w)(?:" + "|".join(UNBOUND_CLASSES) + r")\.[a-z_][A-Za-z0-9_]*",
)


def _code_lines():
    """(file, số dòng, nội dung, phần code đã bỏ comment) của mọi file .py trong src/."""
    for p in sorted(SRC.rglob("*.py")):
        for i, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            yield p, i, line, line.split("#", 1)[0]


def test_no_serverless_banned_calls_in_pipeline_code():
    hits = [
        f"{p.relative_to(SRC)}:{i}: {line.strip()}"
        for p, i, line, code in _code_lines()
        if BANNED.search(code)
    ]
    assert not hits, "\n".join(hits)


def test_no_unbound_classic_dataframe_methods():
    """`reduce(DataFrame.unionByName, dfs)` chạy được trên serverless client.6.6 (pyspark
    4.3.0.dev0) nhưng vỡ trên client.2.5 (pyspark 3.5.0, Spark Connect): lỗi tiềm ẩn, CI local
    (pyspark cổ điển) và job hằng ngày đều xanh nên không có gì chặn ngoài test này."""
    hits = [
        f"{p.relative_to(SRC)}:{i}: {line.strip()}"
        for p, i, line, code in _code_lines()
        if UNBOUND.search(code)
    ]
    assert not hits, (
        "Gọi method trên instance, đừng gọi trên class pyspark.sql (vỡ dưới Spark Connect):\n"
        + "\n".join(hits)
    )
