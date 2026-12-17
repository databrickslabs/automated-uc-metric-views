"""Alias-level attribution of join keys, resolved at mining time.

For every equality predicate in a query's JOIN ... ON clauses, each key column is attributed to the
alias and physical table it came from. Resolution rules (never guess):

- qualified: the column is qualified (``o.custkey``) and its qualifier names an in-scope alias.
- metadata_unique: the column is unqualified and exactly ONE in-scope alias owns that column name
  according to UC column metadata.
- ambiguous: the column is unqualified and SEVERAL in-scope aliases own that name (includes
  self-joins, where every alias of the same table owns the name).
- unresolved: the qualifier is not an in-scope alias, or no in-scope alias owns the name.

Attribution works at alias level, so self-joins (``employees e JOIN employees m ON e.manager_id =
m.id``) remain two distinct sides. A predicate's resolution is the weakest of its two sides:
ambiguous > unresolved > metadata_unique > qualified.
"""

from __future__ import annotations

import hashlib
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from sqlglot import exp

from src.ast_parser import parse_query

RESOLUTION_QUALIFIED = "qualified"
RESOLUTION_METADATA_UNIQUE = "metadata_unique"
RESOLUTION_AMBIGUOUS = "ambiguous"
RESOLUTION_UNRESOLVED = "unresolved"
BLOCKING_RESOLUTIONS = frozenset({RESOLUTION_AMBIGUOUS, RESOLUTION_UNRESOLVED})
_STRENGTH = {
    RESOLUTION_QUALIFIED: 0,
    RESOLUTION_METADATA_UNIQUE: 1,
    RESOLUTION_UNRESOLVED: 2,
    RESOLUTION_AMBIGUOUS: 3,
}


def sql_hash(sql: str) -> str:
    return hashlib.sha256((sql or "").encode("utf-8")).hexdigest()[:32]


def _normalize_columns(catalog_columns: Optional[Dict[str, Iterable[str]]]) -> Dict[str, Set[str]]:
    out: Dict[str, Set[str]] = {}
    for table, cols in (catalog_columns or {}).items():
        out[str(table).lower()] = {str(c).lower() for c in cols or []}
    return out


def _alias_map(ast: exp.Expr) -> Dict[str, str]:
    """alias (lower) -> physical table (lower, catalog.schema.name) for every table in the query."""
    aliases: Dict[str, str] = {}
    for table in ast.find_all(exp.Table):
        if isinstance(table.parent, exp.CTE) or not table.name:
            continue
        full = ".".join(part for part in (table.catalog, table.db, table.name) if part).lower()
        alias = (table.alias_or_name or table.name).lower()
        aliases.setdefault(alias, full)
    return aliases


def _side(
    column: exp.Column,
    aliases: Dict[str, str],
    columns: Dict[str, Set[str]],
) -> Dict[str, Any]:
    name = column.name.lower()
    qualifier = (column.table or "").lower()
    if qualifier:
        table = aliases.get(qualifier)
        if table is None:
            return {
                "table": None,
                "alias": qualifier,
                "column": name,
                "resolution": RESOLUTION_UNRESOLVED,
                "owners": [],
            }
        known = columns.get(table)
        if known and name not in known:
            # Metadata for this table is known and does not contain the column.
            return {
                "table": None,
                "alias": qualifier,
                "column": name,
                "resolution": RESOLUTION_UNRESOLVED,
                "owners": [table],
            }
        return {
            "table": table,
            "alias": qualifier,
            "column": name,
            "resolution": RESOLUTION_QUALIFIED,
            "owners": [table],
        }
    owners = [(alias, table) for alias, table in aliases.items() if name in columns.get(table, set())]
    if len(owners) == 1:
        alias, table = owners[0]
        return {
            "table": table,
            "alias": alias,
            "column": name,
            "resolution": RESOLUTION_METADATA_UNIQUE,
            "owners": [table],
        }
    if len(owners) > 1:
        return {
            "table": None,
            "alias": None,
            "column": name,
            "resolution": RESOLUTION_AMBIGUOUS,
            "owners": sorted({table for _, table in owners}),
        }
    return {"table": None, "alias": None, "column": name, "resolution": RESOLUTION_UNRESOLVED, "owners": []}


def _combine(left: str, right: str) -> str:
    return left if _STRENGTH[left] >= _STRENGTH[right] else right


def attribute_join_keys(
    sql: str,
    catalog_columns: Optional[Dict[str, Iterable[str]]] = None,
) -> List[Dict[str, Any]]:
    """One row per equality predicate in the query's join conditions (see module docstring)."""
    parsed = parse_query(sql)
    ast = getattr(parsed, "ast", None)
    if ast is None:
        return []
    columns = _normalize_columns(catalog_columns)
    aliases = _alias_map(ast)
    digest = sql_hash(sql)
    rows: List[Dict[str, Any]] = []
    for ordinal, join in enumerate(ast.find_all(exp.Join)):
        on = join.args.get("on")
        if on is None:
            continue
        join_type = " ".join(part for part in (join.side, join.kind) if part) or "INNER"
        for eq in on.find_all(exp.EQ):
            if not isinstance(eq.this, exp.Column) or not isinstance(eq.expression, exp.Column):
                continue
            left = _side(eq.this, aliases, columns)
            right = _side(eq.expression, aliases, columns)
            if left["alias"] and right["alias"] and left["alias"] == right["alias"]:
                # Same alias on both sides is not a join key; skip rather than guess.
                continue
            resolution = _combine(left["resolution"], right["resolution"])
            detail = ""
            if resolution == RESOLUTION_AMBIGUOUS:
                side = left if left["resolution"] == RESOLUTION_AMBIGUOUS else right
                detail = f"ambiguous join key {side['column']} between {', '.join(side['owners'])}"
            elif resolution == RESOLUTION_UNRESOLVED:
                side = left if left["resolution"] == RESOLUTION_UNRESOLVED else right
                detail = f"unresolved join key {side['column']}"
            rows.append(
                {
                    "sql_hash": digest,
                    "join_ordinal": ordinal,
                    "join_type": join_type,
                    "left_table": left["table"],
                    "left_alias": left["alias"],
                    "left_column": left["column"],
                    "right_table": right["table"],
                    "right_alias": right["alias"],
                    "right_column": right["column"],
                    "resolution": resolution,
                    "detail": detail,
                }
            )
    return rows


def rollup_join_attributions(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Collapse per-query rows into one entry per distinct key edge, with occurrence counts.

    The worst resolution wins when the same edge was attributed differently in different queries.
    """
    merged: Dict[Tuple, Dict[str, Any]] = {}
    for row in rows:
        key = (
            row.get("left_alias"),
            row.get("left_table"),
            row.get("left_column"),
            row.get("right_alias"),
            row.get("right_table"),
            row.get("right_column"),
        )
        if key not in merged:
            merged[key] = {
                "left_table": row.get("left_table"),
                "left_alias": row.get("left_alias"),
                "left_column": row.get("left_column"),
                "right_table": row.get("right_table"),
                "right_alias": row.get("right_alias"),
                "right_column": row.get("right_column"),
                "join_type": row.get("join_type"),
                "resolution": row.get("resolution"),
                "detail": row.get("detail") or "",
                "occurrences": 0,
            }
        entry = merged[key]
        entry["occurrences"] += 1
        entry["resolution"] = _combine(entry["resolution"], row.get("resolution") or RESOLUTION_QUALIFIED)
        if row.get("detail") and not entry["detail"]:
            entry["detail"] = row["detail"]
    return list(merged.values())


def blocking_attributions(rollup: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [r for r in rollup if r.get("resolution") in BLOCKING_RESOLUTIONS]
