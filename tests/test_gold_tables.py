"""Danh mục bảng Gold (control/gold_tables.py) khớp với code publish (pipelines/gold_steps.py).

Kiểm tra tĩnh (AST, không cần Spark): mỗi hàm publish_<nhánh> ghi đúng các bảng khai báo cho
nhánh đó. Quên khai báo bảng mới / ghi nhầm nhánh -> đỏ ở đây, trước khi chạy integration."""

import ast
from pathlib import Path

import pytest

from lakehouse.control import gold_tables as gt
from lakehouse.control import serving as sv
from lakehouse.pipelines import gold_steps

STEPS = Path(gold_steps.__file__)


def _put_targets(func_name: str) -> list[str]:
    tree = ast.parse(STEPS.read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == func_name)
    out = []
    for node in ast.walk(fn):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "put"
        ):
            table = node.args[1]
            assert isinstance(table, ast.Constant), f"{func_name}: tên bảng phải là hằng chuỗi"
            out.append(table.value)
    return out


@pytest.mark.parametrize("branch", ["dims", "loan", "card", "deposit"])
def test_publish_functions_write_exactly_their_declared_tables(branch):
    written = _put_targets(f"publish_{branch}")
    assert sorted(written) == sorted(gt.tables_of(branch))
    assert len(written) == len(set(written)), "1 bảng chỉ được ghi 1 lần mỗi batch"


def test_branch_functions_cover_all_business_branches():
    assert set(gold_steps.BRANCHES) == {"loan", "card", "deposit"}


def test_registry_is_consistent():
    names = [t.name for t in gt.GOLD_TABLES]
    assert len(names) == len(set(names))
    assert set(sv.TABLE_KIND) == set(names)
    for t in gt.GOLD_TABLES:
        assert (t.merge_key is not None) == (t.kind == "append"), t.name


def test_publish_mismatch_reports_both_directions():
    from lakehouse.pipelines.gold import publish_mismatch

    assert publish_mismatch(list(gt.PUBLISHED_TABLES)) == []
    assert publish_mismatch(gt.PUBLISHED_TABLES[1:] + ["extra"]) == ["dim_date", "extra"]
