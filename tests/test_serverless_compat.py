"""Code chạy trên Databricks serverless (Free Edition) không được dùng API bị chặn ở đó."""

import ast
import re
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
# NOT_SUPPORTED_WITH_SERVERLESS: cache/persist, RDD / SparkContext
BANNED = re.compile(r"\.(cache|persist|unpersist)\(\)|\bsparkContext\b|\.rdd\b")

# Lớp của pyspark.sql: trên serverless df/column là lớp pyspark.sql.connect.* tương ứng,
# không kế thừa lớp classic. Lấy hàm chưa bind từ lớp classic (vd `DataFrame.unionByName`,
# để truyền vào reduce/map) rồi gọi với object connect -> thân hàm classic chạy và chạm
# `self._jdf` -> PySparkAttributeError JVM_ATTRIBUTE_NOT_SUPPORTED. Test local dùng Spark
# classic nên không thấy. Luôn gọi method qua chính object (bound), xem common/frames.py.
CLASSIC_CLASSES = {"DataFrame", "Column", "DataFrameWriter", "GroupedData"}
# Thuộc tính/classmethod đọc được, không phải hàm instance chạm JVM qua self
ALLOWED_ATTRS = {"fromInternal", "mro"}


def _sources() -> list[Path]:
    return sorted(SRC.rglob("*.py"))


def test_no_serverless_banned_calls_in_pipeline_code():
    hits = []
    for p in _sources():
        for i, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            code = line.split("#", 1)[0]
            if BANNED.search(code):
                hits.append(f"{p.relative_to(SRC)}:{i}: {line.strip()}")
    assert not hits, "\n".join(hits)


def test_no_unbound_classic_dataframe_methods():
    """Không dùng hàm chưa bind của lớp classic (vd `reduce(DataFrame.unionByName, dfs)`)."""
    hits = []
    for p in _sources():
        tree = ast.parse(p.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Attribute) or not isinstance(node.value, ast.Name):
                continue
            if node.value.id not in CLASSIC_CLASSES or node.attr in ALLOWED_ATTRS:
                continue
            hits.append(f"{p.relative_to(SRC)}:{node.lineno}: {node.value.id}.{node.attr}")
    assert not hits, (
        "Gọi method qua chính object (bound) thay vì qua lớp classic; "
        "nối nhiều DataFrame: lakehouse.common.frames.union_all\n" + "\n".join(hits)
    )
