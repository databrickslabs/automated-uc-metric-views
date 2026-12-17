"""Static check: names used inside each route handler are imported or defined in that handler.

A missing import inside a try block fails silently at runtime (the create path logged
"Catalog pre-validation skipped: name 'normalize_join_attributions' is not defined" and skipped the
catalog check), so this test reads the AST instead of waiting for a live call.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROUTES = Path(__file__).resolve().parents[2] / "app" / "backend" / "routes" / "workflow.py"
MODULE_LEVEL_NAMES = {"normalize_join_attributions"}


def _function(tree: ast.Module, name: str) -> ast.FunctionDef:
    return next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)


def _imported_or_bound(func: ast.FunctionDef) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(func):
        if isinstance(node, ast.ImportFrom | ast.Import):
            names.update(a.asname or a.name.split(".")[0] for a in node.names)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            names.add(node.id)
        elif isinstance(node, ast.arg):
            names.add(node.arg)
    return names


@pytest.mark.parametrize("handler", ["_execute_generate_mv", "_execute_create_mv"])
def test_join_attribution_normalizer_is_bound_in_mv_handlers(handler):
    tree = ast.parse(ROUTES.read_text())
    func = _function(tree, handler)
    used = {n.id for n in ast.walk(func) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
    missing = (used & MODULE_LEVEL_NAMES) - _imported_or_bound(func)
    assert not missing, f"{handler} uses {sorted(missing)} without importing it"
