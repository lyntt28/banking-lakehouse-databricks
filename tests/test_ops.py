"""Batch control, gate và structured logging (không cần Spark)."""

import json

import pytest

from lakehouse.common.names import fq
from lakehouse.common.ops_log import StepRecorder, log
from lakehouse.contract import (
    REQUIRED_FILE_GROUPS,
    incomplete_tables,
    manifest_status,
    missing_file_groups,
)
from lakehouse.pipelines.gold import gate_errors, silver_ready_error
from lakehouse.transforms.silver import ORDER

OK = {"silver_balance": 10.0, "gold_balance": 10.0, "recon_card_bad": 0, "recon_deposit_bad": 0}


def test_fq_local_and_unity_catalog():
    assert fq("", "ops", "pipeline_runs") == "ops.pipeline_runs"
    assert fq("bank_prod", "ops", "pipeline_runs") == "bank_prod.ops.pipeline_runs"
    assert fq("bank_prod", "gold") == "bank_prod.gold"


KPI = [f"/landing/card_kpi/{g}_20261101.txt" for g in REQUIRED_FILE_GROUPS["card_kpi_source"]]


@pytest.mark.parametrize(
    "table,files,expected",
    [
        ("core_transactions", [], "MISSING"),
        ("ref_branches", [], "NOT_SENT"),
        ("loan_snapshots", ["a.csv"], "ARRIVED"),
        ("loan_snapshots", ["a.csv", "a.csv.resent"], "MULTIPLE_FILES"),
        ("card_kpi_source", KPI, "ARRIVED"),  # 9 nhóm KPI = 9 file / ngày
        ("card_kpi_source", KPI + KPI, "MULTIPLE_FILES"),  # gửi lại đủ bộ
        ("card_kpi_source", KPI[:5], "INCOMPLETE"),  # mới nhận 5/9 file
        ("card_kpi_source", KPI[:8] + [KPI[0]], "INCOMPLETE"),  # đủ 9 file nhưng thiếu nhóm 09
    ],
)
def test_manifest_status(table, files, expected):
    assert manifest_status(table, files, ORDER) == expected


def test_missing_file_groups_and_incomplete_tables():
    assert missing_file_groups("card_kpi_source", KPI) == []
    assert missing_file_groups("card_kpi_source", KPI[:7]) == ["08_spend_channel", "09_risk_dpd"]
    assert missing_file_groups("loan_snapshots", ["a.csv"]) == []
    assert incomplete_tables({"a": "ARRIVED", "c": "INCOMPLETE", "b": "INCOMPLETE"}) == ["b", "c"]


def test_gate_passes_only_when_everything_reconciles():
    assert gate_errors(OK) == []
    assert len(gate_errors({**OK, "gold_balance": 9.0})) == 1
    assert len(gate_errors({**OK, "recon_card_bad": 3, "recon_deposit_bad": 1})) == 2


def test_gold_needs_only_that_day_in_silver():
    """ADR-026: Silver giữ snapshot theo ngày -> ngày CŨ hơn watermark vẫn dựng được. Chỉ
    ngày Silver chưa SUCCESS là không dựng được."""
    done = ["2026-11-01", "2026-11-02"]
    assert silver_ready_error("2026-11-01", done) == ""  # cũ hơn watermark: dựng lại được
    assert silver_ready_error("2026-11-02", done) == ""
    assert "2026-11-03" in silver_ready_error("2026-11-03", done)  # Silver chưa xử lý
    assert "chưa có" in silver_ready_error("2026-11-01", [])


def test_log_is_one_json_line(capsys):
    log("x", run_id="r1", rows=3)
    rec = json.loads(capsys.readouterr().out.strip())
    assert rec["event"] == "x" and rec["run_id"] == "r1" and rec["rows"] == 3 and "ts" in rec


def test_step_recorder_keeps_failed_step():
    rec = StepRecorder("r1", "2026-11-01", "silver")
    with rec.step("ok") as s:
        s.rows_in, s.rows_out = 5, 4
    with pytest.raises(ValueError), rec.step("boom"):
        raise ValueError("bad file")
    rows = rec.rows()
    assert [(r[3], r[4]) for r in rows] == [("ok", "SUCCESS"), ("boom", "FAILED")]
    assert rows[0][5:7] == (5, 4)
    assert "ValueError: bad file" in rows[1][8]


def test_expected_card_kpi_files_match_generator():
    from data_generator.summaries import KPI_FILES
    from lakehouse.contract import EXPECTED_FILES

    assert EXPECTED_FILES["card_kpi_source"] == len(KPI_FILES)
    assert list(REQUIRED_FILE_GROUPS["card_kpi_source"]) == KPI_FILES


def test_rollback_restores_written_tables_and_drops_new_ones():
    from lakehouse.control.rollback import rollback_statements

    assert rollback_statements(
        [
            ("gold.dim_date", 4, 5),  # đã ghi trong publish lỗi -> RESTORE
            ("gold.loan_fact_daily", 7, 7),  # chưa tới lượt ghi -> giữ nguyên
            ("gold.dep_mart_trend", None, 0),  # tạo mới trong publish lỗi -> DROP
            ("gold.card_mart_spend_mix", None, None),  # chưa từng tồn tại -> bỏ qua
        ]
    ) == [
        "RESTORE TABLE gold.dim_date TO VERSION AS OF 4",
        "DROP TABLE IF EXISTS gold.dep_mart_trend",
    ]


def test_smoke_latest_resolves_to_silver_watermark():
    from lakehouse.pipelines.daily import NoProgress, resolve_as_of

    assert resolve_as_of("latest", "2026-11-02") == "2026-11-02"
    assert resolve_as_of("2026-11-01", "2026-11-02") == "2026-11-01"
    assert resolve_as_of("", "2026-11-02") == ""
    with pytest.raises(NoProgress):
        resolve_as_of("latest", None)


def test_smoke_requires_progress():
    from lakehouse.pipelines.daily import NoProgress, assert_progress

    assert_progress(["2026-11-02"])
    with pytest.raises(NoProgress):
        assert_progress([])


def test_gate_money_stays_decimal_beyond_float_precision():
    from decimal import Decimal

    from lakehouse.pipelines.gold import as_money, gate_errors

    big = Decimal("12345678901234567.89")  # > 2^53: float làm tròn mất .89
    assert float(big) == float(big + Decimal("0.01"))  # float KHÔNG phân biệt được
    checks = {
        "silver_balance": as_money(big),
        "gold_balance": as_money(big + Decimal("0.01")),
        "recon_card_bad": 0,
        "recon_deposit_bad": 0,
    }
    assert gate_errors(checks)  # Decimal: phát hiện lệch 0,01
    assert as_money(None) == 0
    with pytest.raises(TypeError):
        as_money(1.5)


def test_gate_blocks_overdue_reconciliation_mismatch():
    from decimal import Decimal

    checks = {
        "silver_balance": Decimal(1),
        "gold_balance": Decimal(1),
        "recon_card_bad": 0,
        "recon_deposit_bad": 0,
        "recon_overdue_bad": [],
    }
    assert gate_errors(checks) == []
    errors = gate_errors({**checks, "recon_overdue_bad": ["ovd_bal"]})
    assert len(errors) == 1 and "Overdue" in errors[0] and "ovd_bal" in errors[0]


def test_rollback_only_when_lock_held_and_not_activated():
    from lakehouse.control.rollback import rollback_decision

    assert rollback_decision(lock_held=True, activated=False) == "rollback"
    assert rollback_decision(lock_held=True, activated=True) == "skip_activated"
    # mất khoá: không RESTORE dù chưa kích hoạt (job khác có thể đã ghi sau mình)
    assert rollback_decision(lock_held=False, activated=False) == "skip_lock_lost"
    assert rollback_decision(lock_held=False, activated=True) == "skip_lock_lost"


def test_gate_catches_branch_offsets_and_empty_day():
    from decimal import Decimal

    from lakehouse.transforms.gold_cards import mismatched_keys

    silver = {"A": {"bal": Decimal(100)}, "B": {"bal": Decimal(200)}}
    gold = {"A": {"bal": Decimal(150)}, "B": {"bal": Decimal(150)}}  # tổng vẫn 300
    assert mismatched_keys(silver, gold) == ["A", "B"]
    assert (
        mismatched_keys(silver, {**gold, "A": {"bal": Decimal(100)}, "B": {"bal": Decimal(200)}})
        == []
    )
    assert mismatched_keys({"A": {"bal": Decimal(1)}}, {}) == ["A"]  # thiếu bên Gold
    assert any("chi nhánh" in e for e in gate_errors({**OK, "balance_bad_branches": ["A"]}))
    # 2 bên cùng rỗng: tổng 0 = 0 nhưng không được coi là đối soát thành công
    assert any("không có khoản vay" in e for e in gate_errors({**OK, "silver_loan_rows": 0}))
