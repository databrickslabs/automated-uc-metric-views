"""Normalize an example query before it is rewritten onto a metric view.

Three steps, all on the sqlglot AST:

1. ``qualify`` with the catalog columns (when known), so every column carries its table or alias and ``SELECT *``
   expands. A query that cannot be resolved this way is refused, never rewritten on a guess.
2. ``merge_subqueries`` merges CTEs and derived tables that are safe wrappers (plain projections, filters and
   joins, with no aggregate, window, DISTINCT or LIMIT inside). sqlglot keeps the inner WHERE, so the filter
   is lifted into the outer query. Wrappers sqlglot will not merge stay in the query and are reported.
3. ``GROUP BY ALL`` is resolved to the non-aggregate projections, so the grouping is explicit.

Only the rewriter reads the result. It re-parses the normalized SQL before mining, so mining sees the query the
rewriter maps.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Tuple

from sqlglot import exp
from sqlglot.optimizer.merge_subqueries import merge_subqueries
from sqlglot.optimizer.qualify import qualify

_DIALECT = "databricks"


def and_conjuncts(node: Any) -> List[exp.Expr]:
    """The operands of a conjunction (AND chains flattened); any other expression is its own single operand."""
    if isinstance(node, exp.And):
        return and_conjuncts(node.this) + and_conjuncts(node.expression)
    return [node]


def schema_from_catalog(catalog_columns: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """sqlglot schema ``{catalog: {schema: {table: {column: type}}}}`` from ``{table fqn: column names}``."""
    schema: Dict[str, Any] = {}
    for fqn, columns in (catalog_columns or {}).items():
        parts = [part.strip().strip("`\"").lower() for part in str(fqn or "").split(".")]
        if len(parts) != 3 or not all(parts):
            continue
        catalog, database, table = parts
        schema.setdefault(catalog, {}).setdefault(database, {})[table] = {
            str(column).strip().lower(): "STRING" for column in (columns or [])
        }
    return schema


def normalize_example(
    ast: exp.Expr,
    catalog_columns: Optional[Mapping[str, Any]] = None,
) -> Tuple[Optional[exp.Expr], Optional[str]]:
    """(normalized AST, None), or (None, reason) when the query cannot be normalized safely."""
    try:
        # Unknown columns stay as written (no validation error): mining resolves them the way it always did.
        qualified = qualify(
            ast.copy(),
            dialect=_DIALECT,
            schema=schema_from_catalog(catalog_columns),
            validate_qualify_columns=False,
        )
    except Exception:  # noqa: BLE001 - reported as an outcome; the sqlglot message can name columns, so it is not echoed
        return None, (
            "query columns could not be resolved (SELECT * and unqualified columns need the table columns in the catalog)"
        )
    try:
        merged = merge_subqueries(qualified)
    except Exception:  # noqa: BLE001 - same rule as qualify
        return None, "query could not be normalized (a CTE or derived table could not be merged)"
    if not isinstance(merged, exp.Query):
        return None, "query could not be normalized"
    if isinstance(merged, exp.Select):
        resolve_group_by_all(merged)
    return merged, None


def physical_table_name(table: exp.Table) -> str:
    """``catalog.schema.table`` in lower case, without quotes (as many parts as the table node has)."""
    parts = [part for part in (table.catalog, table.db, table.name) if part]
    return ".".join(str(part).strip("`\"").lower() for part in parts)


def nested_source_reason(ast: exp.Expr, catalog_columns: Optional[Mapping[str, Any]] = None) -> Optional[str]:
    """Refusal for a CTE or derived table that must not be merged, checked before sqlglot merges anything.

    A window in a wrapper is not merged: a filter in the outer query would change the rows the window sees.
    A ``SELECT *`` wrapper needs every table it reads in the catalog, so its columns are known.
    """
    outer = ast.this if isinstance(ast, exp.With) else ast
    known = {str(name).lower() for name in (catalog_columns or {})}
    for select in ast.find_all(exp.Select):
        if select is outer:
            continue
        if select.find(exp.Window) is not None:
            return "window function in a CTE or derived table is not rewritten"
        if any(isinstance(projection, exp.Star) for projection in select.expressions):
            tables = [physical_table_name(table) for table in select.find_all(exp.Table)]
            if not tables or any(table not in known for table in tables):
                return "SELECT * in a CTE or derived table is not rewritten (the table columns are not in the catalog)"
    return None


def _is_aggregate_or_window(node: exp.Expr) -> bool:
    return node.find(exp.AggFunc, exp.Window) is not None


def resolve_group_by_all(select: exp.Select) -> bool:
    """Replace ``GROUP BY ALL`` with the non-aggregate projections. True when it was resolved (or not needed)."""
    group = select.args.get("group")
    if not isinstance(group, exp.Group) or not group.args.get("all") or group.expressions:
        return True
    grouping = []
    for projection in select.expressions:
        inner = projection.this if isinstance(projection, exp.Alias) else projection
        if inner is None or isinstance(inner, (exp.Star, exp.Literal)) or _is_aggregate_or_window(inner):
            continue
        grouping.append(inner.copy())
    if not grouping:
        return False
    select.set("group", exp.Group(expressions=grouping))
    return True


def _table_ref_name(node: exp.Table) -> str:
    return str(node.name or "").lower()


def _wrapper_reason(inner: exp.Expr) -> str:
    if isinstance(inner, (exp.Union, exp.Intersect, exp.Except)):
        return "UNION in a CTE or derived table is not rewritten"
    if not isinstance(inner, exp.Select):
        return "CTE or derived table is not rewritten"
    if any(isinstance(projection, exp.Star) for projection in inner.expressions):
        return "SELECT * in a CTE or derived table is not rewritten (the table columns are not in the catalog)"
    if inner.args.get("limit") or inner.args.get("offset"):
        return "derived table with LIMIT is not rewritten"
    if inner.find(exp.Window) is not None:
        return "window function in a CTE or derived table is not rewritten"
    if inner.args.get("distinct"):
        return "DISTINCT in a CTE or derived table is not rewritten"
    if inner.args.get("group") or any(True for _ in inner.find_all(exp.AggFunc)):
        return "pre-aggregated CTE or derived table is not rewritten"
    return "CTE or derived table is not rewritten: it cannot be merged into the query"


def unmerged_source_reason(select: exp.Select) -> Optional[str]:
    """Reason when a CTE or derived table is still a source after normalization, else None."""
    ctes: Dict[str, exp.Expr] = {}
    with_node = select.args.get("with_") or select.args.get("with")
    if isinstance(with_node, exp.With):
        for cte in with_node.expressions:
            if cte.alias:
                ctes[str(cte.alias).lower()] = cte.this
        if ctes:
            return _wrapper_reason(next(iter(ctes.values())))
    from_node = select.args.get("from_") or select.args.get("from")
    sources = [from_node.this if isinstance(from_node, exp.From) else None]
    sources += [join.this for join in (select.args.get("joins") or [])]
    for source in sources:
        if isinstance(source, exp.Subquery):
            return _wrapper_reason(source.this)
        if isinstance(source, exp.Table) and not source.args.get("db") and not source.args.get("catalog"):
            if _table_ref_name(source) in ctes:
                return _wrapper_reason(ctes[_table_ref_name(source)])
    return None
