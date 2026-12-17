"""The discovery notebook must not reach the LLM client, directly or through shared modules.

Naming and generation run in the app (service principal, background task). Discovery only mines
query history and stages candidates, so its import closure must not contain the LLM modules.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / "app" / "notebooks" / "run_discovery.py"
SHARED = ROOT / "app" / "src"
# src.group_naming is allowed: discovery uses its fallback names. The model calls are in llm_client,
# and the generator uses that client.
LLM_MODULES = {"src.llm_client", "src.metric_view_generator"}


def _module_name(path: Path) -> str:
    return "src." + path.relative_to(SHARED).with_suffix("").as_posix().replace("/", ".")


def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            found.add(node.module)
    return {name for name in found if name.startswith("src")}


def _closure() -> set[str]:
    files = {_module_name(p): p for p in SHARED.rglob("*.py")}
    seen: set[str] = set()
    todo = list(_imports(NOTEBOOK))
    while todo:
        name = todo.pop()
        if name in seen:
            continue
        seen.add(name)
        path = files.get(name)
        if path is None:
            # Package imports such as "src.adoption" may map to a package __init__.
            init = SHARED / Path(*name.split(".")[1:]) / "__init__.py"
            if init.is_file():
                todo.extend(_imports(init))
            continue
        todo.extend(_imports(path))
    return seen


def test_discovery_import_closure_has_no_llm_module():
    reached = _closure() & LLM_MODULES
    assert not reached, f"discovery notebook reaches LLM modules: {sorted(reached)}"
