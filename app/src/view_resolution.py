"""Expand views into the tables they read, recursively.

A view has no Delta history (``DESCRIBE HISTORY`` fails with DELTA_ONLY_OPERATION), and the row filters and column
masks that apply to it live on the tables it reads. Validation, refresh planning, stale-materialization detection and
the policy check therefore look through a view to those tables.

The definition comes from ``DESCRIBE TABLE EXTENDED <view> AS JSON``: ``type``, ``view_text`` and
``view_catalog_and_namespace`` (the current catalog and schema when the view was created, which qualify the
unqualified names in its text). Names are resolved with sqlglot, CTE names excluded. A view that reads a table-valued
function, does not parse, nests deeper than MAX_VIEW_DEPTH or loops is unresolved, with the reason.
"""

from __future__ import annotations

import json
import logging
import weakref
from typing import Any, Dict, List, Optional, Sequence, Tuple

import sqlglot
from sqlglot import exp

logger = logging.getLogger(__name__)

MAX_VIEW_DEPTH = 8
_DIALECT = "databricks"
_DESCRIBE_CACHES: "weakref.WeakKeyDictionary[Any, Dict[str, Optional[dict]]]" = weakref.WeakKeyDictionary()


def _cache_for(executor: Any) -> Dict[str, Optional[dict]]:
    # Per executor, so one caller's view definitions are never reused for another caller.
    try:
        return _DESCRIBE_CACHES.setdefault(executor, {})
    except TypeError:
        return {}


def describe_object(executor: Any, fqn: str) -> Optional[dict]:
    """``DESCRIBE TABLE EXTENDED ... AS JSON`` metadata of one object, or None when it cannot be read."""
    from .source_object_metadata import safe_table_fqn

    cache = _cache_for(executor)
    key = str(fqn or "").replace("`", "").strip().lower()
    if key in cache:
        return cache[key]
    meta: Optional[dict] = None
    safe = safe_table_fqn(key)
    if safe is not None:
        try:
            result = executor.execute(f"DESCRIBE TABLE EXTENDED {safe} AS JSON")
            rows = (result or {}).get("result", {}).get("data_array") or []
            if rows and rows[0]:
                parsed = json.loads(rows[0][0])
                meta = parsed if isinstance(parsed, dict) else None
        except Exception as exc:  # noqa: BLE001 - an unreadable object is reported by the caller
            logger.info("DESCRIBE AS JSON failed for %s: %s", key, type(exc).__name__)
    cache[key] = meta
    return meta


def refresh_token(executor: Any, fqn: str) -> Optional[str]:
    """``refresh_information.last_refreshed_at`` of a materialized view, read fresh (never cached), or None.

    A materialized view has no Delta history; its data changes only when a refresh completes, so this timestamp is
    its change marker for validation and stale-materialization checks.
    """
    from .source_object_metadata import safe_table_fqn

    safe = safe_table_fqn(str(fqn or "").replace("`", "").strip().lower())
    if safe is None:
        return None
    try:
        result = executor.execute(f"DESCRIBE TABLE EXTENDED {safe} AS JSON")
        rows = (result or {}).get("result", {}).get("data_array") or []
        meta = json.loads(rows[0][0]) if rows and rows[0] else {}
    except Exception:  # noqa: BLE001
        return None
    info = meta.get("refresh_information") if isinstance(meta, dict) else None
    at = info.get("last_refreshed_at") if isinstance(info, dict) else None
    return str(at) if at else None


def referenced_tables(view_text: str, default_namespace: Optional[str]) -> Tuple[List[str], Optional[str]]:
    """Three-part names a view reads, or ([], reason) when they cannot all be named."""
    try:
        tree = sqlglot.parse_one(str(view_text or ""), read=_DIALECT)
    except Exception:  # noqa: BLE001
        return [], "view text does not parse"
    if tree is None:
        return [], "view text is empty"
    parts = [p for p in str(default_namespace or "").replace("`", "").split(".") if p]
    default_catalog = parts[0] if parts else None
    default_schema = parts[1] if len(parts) > 1 else None
    cte_names = {str(c.alias_or_name).lower() for c in tree.find_all(exp.CTE)}
    out = set()
    for table in tree.find_all(exp.Table):
        name = table.name
        if not name or not isinstance(table.this, exp.Identifier):
            return [], "view reads a table-valued function"
        if not table.db and not table.catalog and name.lower() in cte_names:
            continue
        catalog = table.catalog or default_catalog
        schema = table.db or default_schema
        if not catalog or not schema:
            return [], f"cannot qualify {name} without the view's catalog and schema"
        out.add(f"{catalog}.{schema}.{name}".lower())
    return sorted(out), None


def resolve_view_leaves(executor: Any, sources: Sequence[str]) -> Dict[str, Any]:
    """Per source, the non-view objects behind it (itself when it is not a view).

    ``undescribed``: top-level sources whose metadata could not be read (type unknown; callers decide). ``unresolved``:
    views that could not be expanded, with the reason. ``views``: the top-level sources that are views.
    """
    leaves: Dict[str, List[str]] = {}
    unresolved: Dict[str, str] = {}
    undescribed: List[str] = []
    views: List[str] = []
    for source in sources:
        top = str(source or "").replace("`", "").strip().lower()
        meta = describe_object(executor, top)
        if meta is None:
            undescribed.append(top)
            continue
        if str(meta.get("type") or "").upper() != "VIEW":
            leaves[top] = [top]
            continue
        views.append(top)
        found: set = set()
        reason = _expand(executor, top, meta, 0, set(), found)
        if reason:
            unresolved[top] = reason
        else:
            leaves[top] = sorted(found)
    return {"leaves": leaves, "unresolved": unresolved, "undescribed": undescribed, "views": views}


def _expand(executor: Any, fqn: str, meta: dict, depth: int, path: set, found: set) -> Optional[str]:
    if fqn in path:
        return f"view {fqn} reads itself through other views"
    if depth >= MAX_VIEW_DEPTH:
        return f"views are nested deeper than {MAX_VIEW_DEPTH} levels"
    refs, err = referenced_tables(meta.get("view_text") or "", meta.get("view_catalog_and_namespace"))
    if err:
        return f"{fqn}: {err}"
    for ref in refs:
        child = describe_object(executor, ref)
        if child is None:
            return f"cannot read the definition of {ref}"
        if str(child.get("type") or "").upper() == "VIEW":
            reason = _expand(executor, ref, child, depth + 1, path | {fqn}, found)
            if reason:
                return reason
        else:
            found.add(ref)
    return None
