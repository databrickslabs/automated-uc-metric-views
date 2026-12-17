"""Helpers for source-object classification and scope checks in discovery and MV generation."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, cast

from .consumption_profile import as_utc
from .failure_reasons import QUERY_FAILED, failure_reason
from .mv_diagnostics import NON_BASE_SOURCE_OBJECT, UNKNOWN_SOURCE_OBJECT

BASE_TABLE_ONLY = "BASE_TABLE_ONLY"
# All sources resolved, at least one is a view, a materialized view or a streaming table, none is unsupported.
# Views are expanded to the tables behind them, and a materialized view is watched through its refresh time, for
# validation, freshness and the policy check (src/view_resolution.py).
DERIVED_SOURCES = "DERIVED_SOURCES"
_DERIVED_SOURCE_TYPES = frozenset(
    {
        "VIEW",
        "MATERIALIZED VIEW",
        "MATERIALIZED_VIEW",
        "STREAMING TABLE",
        "STREAMING_TABLE",
    }
)
NO_SOURCE_OBJECTS = "NO_SOURCE_OBJECTS"
BASE_TABLE_TYPE = "BASE TABLE"
_PHYSICAL_TABLE_TYPE_ALIASES = frozenset(
    {
        BASE_TABLE_TYPE,
        "MANAGED",
        "EXTERNAL",
    }
)
_METRIC_VIEW_SOURCE_TYPES = frozenset(
    {
        BASE_TABLE_TYPE,
        "VIEW",
        "MATERIALIZED VIEW",
        "MATERIALIZED_VIEW",
        "STREAMING TABLE",
        "STREAMING_TABLE",
        "FOREIGN TABLE",
        "FOREIGN_TABLE",
        "SYSTEM TABLE",
        "SYSTEM_TABLE",
    }
)
# Metric views are not sources: a metric view is already served. Their table types are absent from the set above,
# so they are reported as non-base and never eligible.


def normalize_source_object_fqn(name: str) -> str:
    return str(name or "").replace("`", "").replace('"', "").strip().lower()


def is_trusted_system_source_object(source_object: str) -> bool:
    norm_source = normalize_source_object_fqn(source_object)
    return norm_source.startswith("system.")


def drop_system_source_groups(groups: list, include_system_sources: bool) -> list:
    """Remove candidate groups that read any `system.*` table unless explicitly included.

    System tables (e.g. system.query.history) are filtered per invoker, are not customer
    data, and the warehouse rejects materialization over them, so mining them is opt-in.
    """
    if include_system_sources:
        return list(groups)
    kept = []
    for group in groups:
        tables = group.get("source_tables") or []
        if isinstance(tables, str):
            tables = [tables]
        if any(is_trusted_system_source_object(str(t)) for t in tables):
            continue
        kept.append(group)
    return kept


def source_object_matches_scope(
    source_object: str,
    *,
    default_catalog: str = "",
    default_schema: str = "",
) -> bool:
    """True when ``source_object`` falls inside the configured discovery funnel."""
    if is_trusted_system_source_object(source_object):
        return True

    norm_catalog = normalize_source_object_fqn(default_catalog)
    norm_schema = normalize_source_object_fqn(default_schema)
    if not norm_catalog and not norm_schema:
        return True

    norm_source = normalize_source_object_fqn(source_object)
    parts = norm_source.split(".")
    if len(parts) != 3:
        return False

    catalog, schema, _table = parts
    if norm_catalog and catalog != norm_catalog:
        return False
    if norm_schema and schema != norm_schema:
        return False
    return True


def source_object_matches_skip_scope(
    source_object: str,
    *,
    skip_catalog: str = "",
    skip_schema: str = "",
) -> bool:
    """True when ``source_object`` falls inside the configured skip namespace."""
    norm_catalog = normalize_source_object_fqn(skip_catalog)
    norm_schema = normalize_source_object_fqn(skip_schema)
    if not norm_catalog and not norm_schema:
        return False

    norm_source = normalize_source_object_fqn(source_object)
    parts = norm_source.split(".")
    if len(parts) != 3:
        return False

    catalog, schema, _table = parts
    if norm_catalog and catalog != norm_catalog:
        return False
    if norm_schema and schema != norm_schema:
        return False
    return True


def split_source_objects_by_scope(
    source_objects: Iterable[str],
    *,
    default_catalog: str = "",
    default_schema: str = "",
) -> tuple[List[str], List[str]]:
    """Partition source objects into in-scope and out-of-scope FQNs."""
    in_scope: List[str] = []
    out_of_scope: List[str] = []
    seen: set[str] = set()
    for source_object in source_objects or ():
        norm_source = normalize_source_object_fqn(source_object)
        if not norm_source or norm_source in seen:
            continue
        seen.add(norm_source)
        if source_object_matches_scope(
            norm_source,
            default_catalog=default_catalog,
            default_schema=default_schema,
        ):
            in_scope.append(norm_source)
        else:
            out_of_scope.append(norm_source)
    return sorted(in_scope), sorted(out_of_scope)


def split_source_objects_by_skip_scope(
    source_objects: Iterable[str],
    *,
    skip_catalog: str = "",
    skip_schema: str = "",
) -> tuple[List[str], List[str]]:
    """Partition source objects into skipped and retained FQNs."""
    skipped: List[str] = []
    retained: List[str] = []
    seen: set[str] = set()
    for source_object in source_objects or ():
        norm_source = normalize_source_object_fqn(source_object)
        if not norm_source or norm_source in seen:
            continue
        seen.add(norm_source)
        if source_object_matches_skip_scope(
            norm_source,
            skip_catalog=skip_catalog,
            skip_schema=skip_schema,
        ):
            skipped.append(norm_source)
        else:
            retained.append(norm_source)
    return sorted(skipped), sorted(retained)


def normalize_source_object_table_type(table_type: str) -> str:
    tt = str(table_type or "").strip().upper()
    if tt in _PHYSICAL_TABLE_TYPE_ALIASES:
        return BASE_TABLE_TYPE
    return tt


def is_base_table_type(table_type: str) -> bool:
    return normalize_source_object_table_type(table_type) == BASE_TABLE_TYPE


def is_plain_view_type(table_type: str) -> bool:
    return normalize_source_object_table_type(table_type) == "VIEW"


def is_materialized_view_type(table_type: str) -> bool:
    return normalize_source_object_table_type(table_type) in ("MATERIALIZED VIEW", "MATERIALIZED_VIEW")


def source_status_supported(status: str) -> bool:
    """True when every source is a base table, a view, a materialized view or a streaming table."""
    return status in (BASE_TABLE_ONLY, DERIVED_SOURCES)


def is_metric_view_source_type(table_type: str) -> bool:
    """True for UC table-like assets allowed as metric view sources (metric views themselves are not)."""
    tt = normalize_source_object_table_type(table_type)
    return tt in _METRIC_VIEW_SOURCE_TYPES


def extract_source_objects_from_features(features: Iterable[str]) -> List[str]:
    out = set()
    for feat in features or ():
        s = str(feat or "").strip()
        if not (s.startswith("J:table(") and s.endswith(")")):
            continue
        fqn = normalize_source_object_fqn(s[len("J:table(") : -1])
        if fqn.count(".") >= 2:
            out.add(fqn)
    return sorted(out)


def classify_source_objects(
    source_objects: Iterable[str],
    table_types: Mapping[str, str] | None,
) -> Dict[str, Any]:
    norm_sources = sorted(
        {normalize_source_object_fqn(obj) for obj in (source_objects or ()) if normalize_source_object_fqn(obj)}
    )
    if not norm_sources:
        return {
            "status": NO_SOURCE_OBJECTS,
            "source_objects": [],
            "non_base_source_objects": [],
            "derived_source_objects": [],
            "unknown_source_objects": [],
            "table_types": {},
            "metric_view_source_eligible": False,
        }

    norm_types = {
        normalize_source_object_fqn(k): normalize_source_object_table_type(v)
        for k, v in (table_types or {}).items()
        if normalize_source_object_fqn(k)
    }
    non_base = []
    derived = []
    unknown = []
    resolved_types: Dict[str, str] = {}
    for src in norm_sources:
        tt = norm_types.get(src, "")
        if not tt:
            if is_trusted_system_source_object(src):
                resolved_types[src] = BASE_TABLE_TYPE
                continue
            unknown.append(src)
            continue
        resolved_types[src] = tt
        if normalize_source_object_table_type(tt) in _DERIVED_SOURCE_TYPES:
            derived.append(src)
        elif not is_base_table_type(tt):
            non_base.append(src)

    if non_base:
        status = NON_BASE_SOURCE_OBJECT
    elif unknown:
        status = UNKNOWN_SOURCE_OBJECT
    elif derived:
        status = DERIVED_SOURCES
    else:
        status = BASE_TABLE_ONLY

    metric_view_source_eligible = (
        bool(norm_sources)
        and not unknown
        and all(is_metric_view_source_type(resolved_types.get(src, "")) for src in norm_sources)
    )

    return {
        "status": status,
        "source_objects": norm_sources,
        "non_base_source_objects": sorted(non_base),
        "derived_source_objects": sorted(derived),
        "unknown_source_objects": sorted(unknown),
        "table_types": resolved_types,
        "metric_view_source_eligible": metric_view_source_eligible,
    }


# ---- Source freshness (DESCRIBE HISTORY over the discovery window) ----
DATA_CHANGING_OPERATIONS = frozenset(
    {
        "WRITE",
        "MERGE",
        "DELETE",
        "UPDATE",
        "STREAMING UPDATE",
        "TRUNCATE",
        "COPY INTO",
        "CREATE TABLE AS SELECT",
        "CREATE OR REPLACE TABLE AS SELECT",
        "REPLACE TABLE AS SELECT",
        "INSERT",
    }
)

_SAFE_FQN_RE = re.compile(r"^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+){2}$")


def safe_table_fqn(fqn: str) -> Optional[str]:
    """Three-part table name safe to interpolate into DESCRIBE HISTORY, else None."""
    text = str(fqn or "").replace("`", "").strip()
    return text if _SAFE_FQN_RE.match(text) else None


def _percentile(values: Sequence[float], q: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def freshness_from_history(
    history: Iterable[Mapping[str, Any]],
    window_start: Any = None,
) -> Dict[str, Any]:
    """Freshness profile from DESCRIBE HISTORY rows (``timestamp`` and ``operation`` keys)."""
    start = as_utc(window_start)
    updates: List[datetime] = []
    for row in history:
        op = str(row.get("operation") or "").strip().upper()
        if op not in DATA_CHANGING_OPERATIONS:
            continue
        ts = as_utc(row.get("timestamp"))
        if ts is None or (start is not None and ts < start):
            continue
        updates.append(ts)
    updates.sort()

    if not updates:
        return {"status": "no_updates_in_window", "update_count": 0}

    profile: Dict[str, Any] = {
        "status": "ok" if len(updates) >= 2 else "single_update",
        "update_count": len(updates),
        "last_update_at": updates[-1].isoformat(),
    }
    if len(updates) >= 2:
        gaps_h = [(later - earlier).total_seconds() / 3600.0 for earlier, later in zip(updates, updates[1:])]
        gaps_h = [g for g in gaps_h if g > 0]
        if gaps_h:
            gaps_h.sort()
            median_gap = (
                gaps_h[len(gaps_h) // 2]
                if len(gaps_h) % 2
                else ((gaps_h[len(gaps_h) // 2 - 1] + gaps_h[len(gaps_h) // 2]) / 2.0)
            )
            profile["median_gap_hours"] = round(median_gap, 3)
    hours = [u.hour + u.minute / 60.0 + u.second / 3600.0 for u in updates]
    profile["typical_update_hour_utc"] = round(cast(float, _percentile(hours, 0.5)), 3)
    profile["p90_update_hour_utc"] = round(cast(float, _percentile(hours, 0.9)), 3)
    return profile


def unknown_freshness(reason: Optional[str]) -> Dict[str, Any]:
    """Placeholder for sources with no freshness signal (views, errors, unsafe names)."""
    return {"status": "unknown", "reason": reason, "update_count": 0}


def fetch_table_history(
    executor: Any, fqn: str, limit: int = 1000
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    """DESCRIBE HISTORY rows (``timestamp``, ``operation``) for one table, or (None, reason); never raises."""
    safe = safe_table_fqn(fqn)
    if safe is None:
        return None, "table name is not a plain three-part identifier"
    try:
        result = executor.execute(f"DESCRIBE HISTORY {safe} LIMIT {int(limit)}")
    except Exception as exc:  # noqa: BLE001 - freshness is advisory; never block generate
        return None, failure_reason(f"DESCRIBE HISTORY {QUERY_FAILED}", exc, context="source freshness")
    columns = [c.get("name") for c in (result.get("manifest", {}).get("schema", {}).get("columns", []) or [])]
    rows = result.get("result", {}).get("data_array", []) or []
    if "timestamp" not in columns or "operation" not in columns:
        return None, "DESCRIBE HISTORY returned no timestamp/operation columns"
    t_idx, o_idx = columns.index("timestamp"), columns.index("operation")
    return [{"timestamp": r[t_idx], "operation": r[o_idx]} for r in rows if len(r) > max(t_idx, o_idx)], None


def fetch_table_freshness(executor: Any, fqn: str, window_start: Any, limit: int = 1000) -> Dict[str, Any]:
    """DESCRIBE HISTORY for one table, reduced to a freshness profile; never raises."""
    history, reason = fetch_table_history(executor, fqn, limit)
    if history is None:
        return unknown_freshness(reason)
    return freshness_from_history(history, window_start)


def fetch_refresh_history(
    executor: Any, fqn: str, limit: int = 1000
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    """Completed refreshes of a materialized view (or streaming table) from ``event_log``, or (None, reason).

    The event log is readable by the pipeline owner; for anyone else the refresh history is unknown.
    """
    safe = safe_table_fqn(fqn)
    if safe is None:
        return None, "table name is not a plain three-part identifier"
    try:
        result = executor.execute(
            f"SELECT timestamp FROM event_log(TABLE({safe})) WHERE event_type = 'update_progress' "
            f"AND details:update_progress:state = 'COMPLETED' ORDER BY timestamp DESC LIMIT {int(limit)}"
        )
    except Exception as exc:  # noqa: BLE001 - freshness is advisory; never block generate
        return None, failure_reason(f"event_log {QUERY_FAILED}", exc, context="materialized view refreshes")
    rows = result.get("result", {}).get("data_array", []) or []
    return [{"timestamp": r[0], "operation": "WRITE"} for r in rows if r], None


def fetch_object_history(executor: Any, fqn: str) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    """Delta history of a table, or the refresh history of a materialized view."""
    history, reason = fetch_table_history(executor, fqn)
    if history is not None:
        return history, None
    refreshes, _ = fetch_refresh_history(executor, fqn)
    return (refreshes, None) if refreshes is not None else (None, reason)


def view_freshness(executor: Any, fqn: str, window_start: Any) -> Dict[str, Any]:
    """A view changes when any table behind it changes: the profile of their combined update history."""
    from .view_resolution import resolve_view_leaves

    resolved = resolve_view_leaves(executor, [fqn])
    key = str(fqn).replace("`", "").strip().lower()
    leaves = resolved["leaves"].get(key)
    if not leaves or leaves == [key]:
        reason = resolved["unresolved"].get(key) or "the view definition could not be read"
        return unknown_freshness(f"source is a view; {reason}")
    combined: List[Dict[str, Any]] = []
    for leaf in leaves:
        history, reason = fetch_object_history(executor, leaf)
        if history is None:
            return unknown_freshness(f"source is a view; history of {leaf} unreadable: {reason}")
        combined.extend(history)
    return {**freshness_from_history(combined, window_start), "derived_from": leaves}


def freshness_for_sources(
    executor: Any,
    sources: Sequence[str],
    table_types: Mapping[str, str],
    window_start: Any,
) -> Dict[str, Dict[str, Any]]:
    """Freshness per source FQN; a plain view is read through the tables behind it, other view types are not probed."""
    out: Dict[str, Dict[str, Any]] = {}
    for fqn in sources:
        ttype = str(table_types.get(fqn) or "").upper()
        if is_plain_view_type(ttype):
            out[fqn] = view_freshness(executor, fqn, window_start)
            continue
        if is_materialized_view_type(ttype):
            refreshes, reason = fetch_refresh_history(executor, fqn)
            out[fqn] = (
                freshness_from_history(refreshes, window_start)
                if refreshes is not None
                else unknown_freshness(f"materialized view refresh history unreadable: {reason}")
            )
            continue
        if ttype and "VIEW" in ttype:
            out[fqn] = unknown_freshness("source is a view; no commit history")
            continue
        profile = fetch_table_freshness(executor, fqn, window_start)
        if profile["status"] == "unknown" and not ttype:
            # Type not in the cache: the source may be a view, which has no history of its own.
            as_view = view_freshness(executor, fqn, window_start)
            if as_view.get("derived_from"):
                profile = as_view
        out[fqn] = profile
    return out
