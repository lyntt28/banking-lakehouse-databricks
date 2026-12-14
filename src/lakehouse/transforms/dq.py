"""Data Quality gate.

Ý tưởng:
- Mỗi rule là 1 điều kiện SQL mô tả bản ghi HỢP LỆ.
- severity = "FAIL": bản ghi vi phạm bị đưa vào quarantine, không đi tiếp.
- severity = "WARN": bản ghi vẫn đi tiếp, chỉ ghi log để theo dõi.
- Bản ghi lỗi không bị xóa: giữ lại kèm danh sách rule vi phạm.
- Ngưỡng dừng pipeline theo TỪNG rule FAIL (`max_fail_pct`): rule nghiêm trọng (khoá chính,
  schema nguồn đổi) = 0% -> 1 dòng vi phạm cũng dừng; rule khác dùng ngưỡng mặc định của
  pipeline. Lỗi dưới ngưỡng: bản ghi vào quarantine, pipeline chạy tiếp.
"""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SEVERITIES = ("FAIL", "WARN")


@dataclass(frozen=True)
class Rule:
    name: str
    condition: str  # SQL boolean expression, TRUE = hợp lệ
    severity: str = "FAIL"  # FAIL | WARN
    # % dòng vi phạm tối đa trước khi dừng pipeline. None = ngưỡng mặc định của pipeline.
    max_fail_pct: float | None = None

    def __post_init__(self):
        if self.severity not in SEVERITIES:
            raise ValueError(
                f"Rule {self.name}: severity phải là FAIL / WARN, không phải {self.severity!r}"
            )
        if self.max_fail_pct is not None:
            if self.severity != "FAIL":
                raise ValueError(f"Rule {self.name}: chỉ rule FAIL mới có ngưỡng dừng")
            if not 0 <= self.max_fail_pct <= 100:
                raise ValueError(f"Rule {self.name}: max_fail_pct phải trong [0, 100]")


def critical(name: str, condition: str) -> Rule:
    """Rule FAIL ngưỡng 0%: 1 dòng vi phạm cũng dừng pipeline (khoá chính, schema...)."""
    return Rule(name, condition, "FAIL", max_fail_pct=0.0)


def _violation_flags(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Thêm cột _failed_rules / _warned_rules (mảng tên rule bị vi phạm).

    NULL trong điều kiện được coi là vi phạm (coalesce về False).
    """

    def collect(sev: str):
        flags = [
            F.when(~F.coalesce(F.expr(r.condition), F.lit(False)), F.lit(r.name))
            for r in rules
            if r.severity == sev
        ]
        if not flags:
            return F.array().cast("array<string>")
        return F.filter(F.array(*flags), lambda x: x.isNotNull())

    return df.withColumn("_failed_rules", collect("FAIL")).withColumn(
        "_warned_rules", collect("WARN")
    )


WARNINGS_COL = "dq_warnings"


def apply_dq(
    df: DataFrame, rules: list[Rule], keep_warnings: bool = False
) -> tuple[DataFrame, DataFrame]:
    """Tách df thành (valid_df, quarantine_df).

    valid_df: giữ nguyên các cột gốc (bản ghi WARN vẫn nằm ở đây). `keep_warnings=True` -> thêm
    cột `dq_warnings` (mảng rule WARN bị vi phạm, rỗng = sạch) để dòng giữ lại vẫn có cờ.
    quarantine_df: cột gốc + _failed_rules.
    """
    flagged = _violation_flags(df, rules)
    is_bad = F.size("_failed_rules") > 0
    valid = flagged.filter(~is_bad).drop("_failed_rules")
    valid = (
        valid.withColumnRenamed("_warned_rules", WARNINGS_COL)
        if keep_warnings
        else valid.drop("_warned_rules")
    )
    quarantine = flagged.filter(is_bad).drop("_warned_rules")
    return valid, quarantine


def dq_summary(df: DataFrame, rules: list[Rule], table_name: str) -> DataFrame:
    """1 dòng cho mỗi rule: tổng số dòng, số dòng lỗi, % lỗi, trạng thái.

    Đếm mọi rule trong MỘT lần quét dữ liệu (1 agg), không count() riêng từng rule.
    """
    spark = df.sparkSession
    flagged = _violation_flags(df, rules)
    aggs = [F.count(F.lit(1)).alias("_total")]
    for i, r in enumerate(rules):
        col = "_failed_rules" if r.severity == "FAIL" else "_warned_rules"
        aggs.append(F.sum(F.array_contains(col, r.name).cast("long")).alias(f"_r{i}"))
    counts = flagged.agg(*aggs).first()
    total = counts["_total"]
    rows = []
    for i, r in enumerate(rules):
        failed = counts[f"_r{i}"] or 0
        pct = (failed / total * 100) if total else 0.0
        status = "PASS" if failed == 0 else r.severity
        rows.append((table_name, r.name, r.severity, total, failed, round(pct, 4), status))
    return spark.createDataFrame(
        rows,
        "table_name string, rule_name string, severity string, total_rows long, "
        "failed_rows long, fail_pct double, status string",
    )


def breached_rules(summary: DataFrame, rules: list[Rule], max_fail_pct: float = 5.0) -> list[str]:
    """Các rule FAIL vượt ngưỡng của chính nó (rỗng = được đi tiếp). `max_fail_pct` là ngưỡng
    mặc định cho rule không đặt riêng. Summary chỉ có 1 dòng / rule nên collect() nhỏ."""
    limit = {
        r.name: (r.max_fail_pct if r.max_fail_pct is not None else max_fail_pct)
        for r in rules
        if r.severity == "FAIL"
    }
    return [
        f"{r.rule_name} {r.fail_pct}% > {limit[r.rule_name]}%"
        for r in summary.filter(F.col("severity") == "FAIL").collect()
        if r.failed_rows > 0 and r.fail_pct > limit[r.rule_name]
    ]
