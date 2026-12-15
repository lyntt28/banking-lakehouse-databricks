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


def _violated_rule_names(rules: list[Rule], severity: str) -> F.Column:
    """Cột mảng tên các rule (mức `severity`) mà dòng hiện tại vi phạm. Rỗng = không vi phạm.

    NULL trong điều kiện được coi là vi phạm (coalesce về False): vd rule "amount > 0" với
    amount NULL -> vi phạm.
    Ví dụ rules FAIL = [id_not_null, amount_positive], dòng id = NULL, amount = 5
        -> ["id_not_null"].
    """
    flags = []
    for rule in rules:
        if rule.severity != severity:
            continue
        is_valid = F.coalesce(F.expr(rule.condition), F.lit(False))
        # vi phạm -> tên rule, hợp lệ -> NULL
        flags.append(F.when(~is_valid, F.lit(rule.name)))
    if not flags:
        return F.array().cast("array<string>")
    # [tên | NULL, ...] -> bỏ NULL, chỉ còn tên rule bị vi phạm
    return F.filter(F.array(*flags), lambda name: name.isNotNull())


def _violation_flags(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Thêm cột _failed_rules / _warned_rules (mảng tên rule FAIL / WARN bị vi phạm)."""
    df = df.withColumn("_failed_rules", _violated_rule_names(rules, "FAIL"))
    return df.withColumn("_warned_rules", _violated_rule_names(rules, "WARN"))


WARNINGS_COL = "dq_warnings"


def apply_dq(
    df: DataFrame, rules: list[Rule], keep_warnings: bool = False
) -> tuple[DataFrame, DataFrame]:
    """Tách df thành (valid_df, quarantine_df).

    valid_df: giữ nguyên các cột gốc (bản ghi WARN vẫn nằm ở đây). `keep_warnings=True` -> thêm
    cột `dq_warnings` (mảng rule WARN bị vi phạm, rỗng = sạch) để dòng giữ lại vẫn có cờ.
    quarantine_df: cột gốc + _failed_rules.
    Ví dụ 3 dòng: A sạch, B vi phạm 1 rule WARN, C vi phạm 1 rule FAIL
        -> valid = A, B ; quarantine = C (kèm _failed_rules = [tên rule]).
    """
    flagged = _violation_flags(df, rules)
    is_bad = F.size("_failed_rules") > 0  # vi phạm ít nhất 1 rule FAIL

    valid = flagged.filter(~is_bad).drop("_failed_rules")
    if keep_warnings:
        valid = valid.withColumnRenamed("_warned_rules", WARNINGS_COL)
    else:
        valid = valid.drop("_warned_rules")

    quarantine = flagged.filter(is_bad).drop("_warned_rules")
    return valid, quarantine


def dq_summary(df: DataFrame, rules: list[Rule], table_name: str) -> DataFrame:
    """1 dòng cho mỗi rule: tổng số dòng, số dòng lỗi, % lỗi, trạng thái.

    Đếm mọi rule trong MỘT lần quét dữ liệu (1 agg), không count() riêng từng rule.
    status = PASS nếu không dòng nào vi phạm, ngược lại = severity của rule (FAIL / WARN).
    Ví dụ 200 dòng, rule amount_positive (FAIL) vi phạm 3 dòng
        -> (table, "amount_positive", "FAIL", 200, 3, 1.5, "FAIL").
    """
    spark = df.sparkSession
    flagged = _violation_flags(df, rules)

    # Bước 1: 1 agg duy nhất. Cột _r0, _r1... = số dòng vi phạm rule thứ 0, 1...
    aggs = [F.count(F.lit(1)).alias("_total")]
    for i, rule in enumerate(rules):
        names_col = "_failed_rules" if rule.severity == "FAIL" else "_warned_rules"
        violated = F.array_contains(names_col, rule.name).cast("long")  # 1 / 0
        aggs.append(F.sum(violated).alias(f"_r{i}"))
    counts = flagged.agg(*aggs).first()
    total = counts["_total"]

    # Bước 2: mỗi rule 1 dòng kết quả
    rows = []
    for i, rule in enumerate(rules):
        failed = counts[f"_r{i}"] or 0  # bảng rỗng -> SUM = NULL
        pct = failed / total * 100 if total else 0.0
        status = "PASS" if failed == 0 else rule.severity
        rows.append((table_name, rule.name, rule.severity, total, failed, round(pct, 4), status))
    return spark.createDataFrame(
        rows,
        "table_name string, rule_name string, severity string, total_rows long, "
        "failed_rows long, fail_pct double, status string",
    )


def breached_rules(summary: DataFrame, rules: list[Rule], max_fail_pct: float = 5.0) -> list[str]:
    """Các rule FAIL vượt ngưỡng của chính nó (rỗng = được đi tiếp). `max_fail_pct` là ngưỡng
    mặc định cho rule không đặt riêng. Summary chỉ có 1 dòng / rule nên collect() nhỏ.

    Ví dụ: rule critical (ngưỡng 0%) lỗi 0.01% -> vượt; rule thường (mặc định 5%) lỗi 1.5%
        -> không vượt. Kết quả: ["card_key_unique 0.01% > 0.0%"].
    """
    # Ngưỡng của từng rule FAIL: đặt riêng, hoặc mặc định của pipeline
    limit = {}
    for rule in rules:
        if rule.severity != "FAIL":
            continue
        if rule.max_fail_pct is not None:
            limit[rule.name] = rule.max_fail_pct
        else:
            limit[rule.name] = max_fail_pct

    breached = []
    for row in summary.filter(F.col("severity") == "FAIL").collect():
        rule_limit = limit[row.rule_name]
        if row.failed_rows > 0 and row.fail_pct > rule_limit:
            breached.append(f"{row.rule_name} {row.fail_pct}% > {rule_limit}%")
    return breached
