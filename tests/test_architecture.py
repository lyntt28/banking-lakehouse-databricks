"""Kiểm tra hướng phụ thuộc giữa các tầng (xem src/lakehouse/__init__.py).

Tầng dưới không được import tầng trên: thêm import sai hướng -> test này đỏ ngay trong CI,
không phải đợi reviewer phát hiện."""

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "lakehouse"

# tầng -> các tầng được phép import (ngoài chính nó)
ALLOWED = {
    "common": set(),
    "contract": set(),
    "transforms": {"common", "contract"},
    "control": {"common", "contract", "transforms"},
    "bi": {"common", "contract", "control"},
    "admin": {"common", "contract", "transforms", "control", "bi"},
    "pipelines": {"common", "contract", "control", "transforms"},
}


def _layer(path: Path) -> str:
    rel = path.relative_to(SRC)
    return rel.parts[0].removesuffix(".py")


def _imported_layers(path: Path) -> set[str]:
    out = set()
    for node in ast.walk(ast.parse(path.read_text())):
        names = []
        if isinstance(node, ast.ImportFrom) and node.module:
            names = [node.module]
        elif isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        for n in names:
            parts = n.split(".")
            if parts[0] == "lakehouse" and len(parts) > 1:
                out.add(parts[1])
    return out


MODULES = sorted(p for p in SRC.rglob("*.py") if p.parent != SRC or p.name != "__init__.py")


@pytest.mark.parametrize("path", MODULES, ids=lambda p: str(p.relative_to(SRC)))
def test_layer_dependencies(path):
    layer = _layer(path)
    wrong = _imported_layers(path) - ALLOWED[layer] - {layer}
    assert not wrong, f"{path.relative_to(SRC)} ({layer}) không được import {sorted(wrong)}"


def test_every_layer_is_declared():
    layers = {_layer(p) for p in MODULES}
    assert layers <= set(ALLOWED), f"tầng chưa khai báo trong ALLOWED: {layers - set(ALLOWED)}"
