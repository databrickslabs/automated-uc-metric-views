"""
Column lineage graph for mining and metric-view generation.

Tier 1: sqlglot.lineage.lineage() for outer SELECT outputs
Tier 2: CTE SELECT-list walk with cycle / depth guards
Tier 3: Graceful degradation (expression=None, lower resolution_quality)

No warehouse calls.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import AbstractSet, Dict, FrozenSet, List, Optional, Set, Tuple

from sqlglot import exp
from sqlglot.lineage import Node, lineage

logger = logging.getLogger(__name__)

MAX_CTE_DEPTH = 10
DIALECT = "databricks"


@dataclass(frozen=True)
class ResolvedColumn:
    fqn: str
    source_table: str = ""
    source_column: str = ""
    expression: Optional[str] = None
    is_passthrough: bool = False
    is_derived: bool = False
    is_aggregate: bool = False
    is_window: bool = False
    source_columns: FrozenSet[str] = frozenset()
    expression_ast: Optional[exp.Expr] = None


@dataclass
class ColumnLineageGraph:
    query_fingerprint: str
    output_columns: Dict[str, List[ResolvedColumn]] = field(default_factory=dict)
    cte_columns: Dict[str, List[ResolvedColumn]] = field(default_factory=dict)
    source_tables: FrozenSet[str] = frozenset()
    resolution_quality: float = 1.0
    _ref_to_resolved: Dict[str, ResolvedColumn] = field(default_factory=dict, repr=False)

    def resolve(self, ref: str) -> List[ResolvedColumn]:
        key = _norm_ref(ref)
        if key in self._ref_to_resolved:
            return [self._ref_to_resolved[key]]
        short = ref.split(".")[-1] if "." in ref else ref
        sk = _norm_ref(short)
        if sk in self._ref_to_resolved:
            return [self._ref_to_resolved[sk]]
        return []

    def source_expression(self, ref: str) -> Optional[str]:
        cols = self.resolve(ref)
        if not cols:
            return None
        r = cols[0]
        if r.expression:
            return r.expression
        if r.is_passthrough and r.fqn:
            leaf = r.fqn.rsplit(".", 1)[-1] if "." in r.fqn else r.fqn
            # Quoted identifiers ("col") would otherwise parse as string literals downstream.
            return leaf.replace('"', "").replace("`", "")
        return r.fqn or None


def _norm_ref(ref: str) -> str:
    return ref.strip().lower()


def _fqn_from_column(c: exp.Column, dialect: str = DIALECT) -> str:
    return c.sql(dialect=dialect, identify=True)


def _leaf_fqns_from_lineage_root(root: Node) -> Set[str]:
    leaves: Set[str] = set()
    for n in root.walk():
        if n.downstream:
            continue
        if isinstance(n.expression, exp.Column):
            leaves.add(_fqn_from_column(n.expression))
        else:
            name = (n.name or "").strip()
            if name and "." in name:
                leaves.add(name)
    return leaves


def _is_physical_table(table: Optional[str], cte_names: AbstractSet[str]) -> bool:
    """True catalog table reference (dotted), excluding CTE aliases."""
    if not table or table in cte_names:
        return False
    return "." in table


def _collect_cte_map(ast: exp.Expr) -> Dict[str, exp.Select]:
    ctes: Dict[str, exp.Select] = {}
    for w in ast.find_all(exp.With):
        for cte in w.expressions:
            alias = cte.alias
            if not alias:
                continue
            inner = cte.this
            if isinstance(inner, exp.Select):
                ctes[alias] = inner
            elif isinstance(inner, exp.Subquery) and isinstance(inner.this, exp.Select):
                ctes[alias] = inner.this
    return ctes


def _collect_relation_map(ast: exp.Expr) -> Dict[str, exp.Expr]:
    relations: Dict[str, exp.Expr] = {}
    relations.update(_collect_cte_map(ast))
    for sub in ast.find_all(exp.Subquery):
        alias = str(sub.alias or "").strip()
        if not alias:
            continue
        inner = sub.this
        if isinstance(inner, exp.Expression):
            relations.setdefault(alias, inner)
    return relations


def _select_projection_by_name(sel: exp.Select, col_name: str) -> Optional[exp.Expr]:
    for s in sel.expressions:
        if s.alias_or_name == col_name:
            return s.this if isinstance(s, exp.Alias) else s
    return None


def _projection_expr_for_relation(
    relation: exp.Expr,
    col_name: str,
) -> Optional[exp.Expr]:
    node = relation.this if isinstance(relation, exp.Subquery) else relation
    if isinstance(node, exp.Select):
        return _select_projection_by_name(node, col_name)
    return None


def _resolve_relation_output_to_leaves(
    relation: exp.Expr,
    col_name: str,
    relation_map: Dict[str, exp.Expr],
    visited_relations: Set[str],
    depth: int,
) -> Tuple[Set[str], bool, bool, Optional[str]]:
    if depth > MAX_CTE_DEPTH:
        return set(), False, False, None

    node = relation.this if isinstance(relation, exp.Subquery) else relation
    if isinstance(node, exp.Select):
        proj = _select_projection_by_name(node, col_name)
        if proj is None:
            return set(), False, False, None
        return _resolve_expr_to_leaves(proj, relation_map, set(visited_relations), depth + 1)

    if isinstance(node, exp.Union):
        branches = [
            _resolve_relation_output_to_leaves(node.this, col_name, relation_map, set(visited_relations), depth + 1),
            _resolve_relation_output_to_leaves(
                node.expression, col_name, relation_map, set(visited_relations), depth + 1
            ),
        ]
        resolved_branches = [branch for branch in branches if branch[0] or branch[3] is not None]
        if not resolved_branches:
            return set(), False, False, None

        leaves: Set[str] = set()
        is_agg = False
        is_window = False
        expr_sqls: List[str] = []
        for branch_leaves, branch_agg, branch_window, branch_expr in resolved_branches:
            leaves |= branch_leaves
            is_agg = is_agg or branch_agg
            is_window = is_window or branch_window
            if branch_expr:
                expr_sqls.append(branch_expr)

        if not expr_sqls:
            return leaves, is_agg, is_window, None
        return leaves, is_agg, is_window, node.sql(dialect=DIALECT)

    return set(), False, False, None


def _resolve_expr_to_leaves(
    expr: exp.Expr,
    relation_map: Dict[str, exp.Expr],
    visited_relations: Set[str],
    depth: int,
) -> Tuple[Set[str], bool, bool, Optional[str]]:
    if depth > MAX_CTE_DEPTH:
        return set(), False, False, None

    relation_names = frozenset(relation_map.keys())
    is_agg = bool(list(expr.find_all(exp.AggFunc)))
    is_window = bool(list(expr.find_all(exp.Window)))

    if isinstance(expr, exp.Column):
        tbl, nm = expr.table, expr.name
        if tbl and tbl in relation_map and tbl not in visited_relations:
            visited_relations.add(tbl)
            return _resolve_relation_output_to_leaves(
                relation_map[tbl],
                nm,
                relation_map,
                visited_relations,
                depth + 1,
            )
        if _is_physical_table(tbl, relation_names):
            fqn = _fqn_from_column(expr)
            return {fqn}, is_agg, is_window, None
        # Bare name only - never prefix with CTE/subquery alias (avoids fake "cte.col" FQNs)
        fqn = nm
        return {fqn}, is_agg, is_window, None

    cols = list(expr.find_all(exp.Column))
    if not cols:
        return set(), is_agg, is_window, expr.sql(dialect=DIALECT)

    leaves: Set[str] = set()
    for c in cols:
        sub, sa, sw, _ = _resolve_expr_to_leaves(c, relation_map, set(visited_relations), depth)
        leaves |= sub
        is_agg = is_agg or sa
        is_window = is_window or sw

    expr_sql = expr.sql(dialect=DIALECT)
    # If the expression wraps a single column in a function/operator (DATE_TRUNC, CASE, etc.),
    # it is derived - not a passthrough. Only suppress expr_sql when the original node
    # was itself a bare Column (handled above), not when it's a complex expression.
    is_bare_column = isinstance(expr, exp.Column)
    if len(leaves) <= 1 and not is_agg and is_bare_column:
        return leaves, is_agg, is_window, None
    return leaves, is_agg, is_window, expr_sql


def _resolved_from_tier2(
    table: Optional[str],
    col: str,
    relation_map: Dict[str, exp.Expr],
) -> Optional[ResolvedColumn]:
    if not table or table not in relation_map:
        return None
    proj = _projection_expr_for_relation(relation_map[table], col)
    leaves, is_agg, is_window, expr_sql = _resolve_relation_output_to_leaves(
        relation_map[table], col, relation_map, {table}, 0
    )
    if not leaves and not expr_sql:
        return ResolvedColumn(
            fqn=col,
            expression=None,
            is_derived=False,
            is_aggregate=is_agg,
            is_window=is_window,
            source_columns=frozenset(),
        )

    if len(leaves) == 1 and not expr_sql:
        fqn = next(iter(leaves))
        parts = fqn.rsplit(".", 1)
        st, sc = (parts[0], parts[1]) if len(parts) == 2 else ("", fqn)
        return ResolvedColumn(
            fqn=fqn,
            source_table=st,
            source_column=sc,
            is_passthrough=True,
            is_aggregate=is_agg,
            is_window=is_window,
            source_columns=frozenset(leaves),
        )

    canon = "+".join(sorted(leaves)) if leaves else col
    return ResolvedColumn(
        fqn=canon,
        expression=expr_sql or (proj.sql(dialect=DIALECT) if proj is not None else col),
        expression_ast=proj,
        is_derived=True,
        is_aggregate=is_agg,
        is_window=is_window,
        source_columns=frozenset(leaves),
    )


def _tier1_resolve_column(col_name: str, ast: exp.Expr) -> Optional[ResolvedColumn]:
    try:
        root = lineage(col_name, ast, dialect=DIALECT, schema={})
    except Exception as e:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        logger.debug("lineage() failed for %s: %s", col_name, e)
        return None

    leaves = _leaf_fqns_from_lineage_root(root)
    if not leaves:
        return None

    if len(leaves) == 1:
        fqn = next(iter(leaves))
        parts = fqn.rsplit(".", 1)
        st, sc = (parts[0], parts[1]) if len(parts) == 2 else ("", fqn)
        return ResolvedColumn(
            fqn=fqn,
            source_table=st,
            source_column=sc,
            is_passthrough=True,
            source_columns=frozenset(leaves),
        )

    canon = "+".join(sorted(leaves))
    return ResolvedColumn(
        fqn=canon,
        is_derived=True,
        source_columns=frozenset(leaves),
    )


def _outer_named_selects(ast: exp.Expr) -> List[Tuple[str, exp.Expr]]:
    """(alias_or_name, projection expr) for the outermost SELECT."""
    sel: Optional[exp.Select] = None
    if isinstance(ast, exp.Select):
        sel = ast
    elif isinstance(ast, exp.With) and isinstance(ast.this, exp.Select):
        sel = ast.this
    if sel is None:
        return []
    out: List[Tuple[str, exp.Expr]] = []
    for s in sel.expressions:
        name = s.alias_or_name
        if not name:
            continue
        inner = s.this if isinstance(s, exp.Alias) else s
        out.append((name, inner))
    return out


def _collect_source_tables(ast: exp.Expr) -> Set[str]:
    tables: Set[str] = set()
    for t in ast.find_all(exp.Table):
        parts = []
        if t.catalog:
            parts.append(str(t.catalog))
        if t.db:
            parts.append(str(t.db))
        if t.name:
            parts.append(str(t.name))
        if len(parts) >= 2:
            tables.add(".".join(parts))
    return tables


def _register_ref(graph: ColumnLineageGraph, ref: str, resolved: ResolvedColumn) -> None:
    graph._ref_to_resolved[_norm_ref(ref)] = resolved


def build_lineage_graph(ast: exp.Expr, query_fingerprint: str) -> ColumnLineageGraph:
    cte_map = _collect_cte_map(ast)
    relation_map = _collect_relation_map(ast)
    source_tables = frozenset(_collect_source_tables(ast))

    graph = ColumnLineageGraph(
        query_fingerprint=query_fingerprint,
        source_tables=source_tables,
    )

    successes = 0
    attempts = 0

    # CTE output columns: cte_alias.col_name
    for cte_name, sel in cte_map.items():
        for proj in sel.expressions:
            col_alias = proj.alias_or_name
            if not col_alias:
                continue
            key = f"{cte_name}.{col_alias}"
            attempts += 1
            r2 = _resolved_from_tier2(cte_name, col_alias, relation_map)
            if r2 is not None:
                graph.cte_columns[key] = [r2]
                _register_ref(graph, key, r2)
                successes += 1
            else:
                inner = proj.this if isinstance(proj, exp.Alias) else proj
                expr_sql = inner.sql(dialect=DIALECT) if not isinstance(inner, exp.Column) else None
                unres = ResolvedColumn(
                    fqn=key,
                    expression=expr_sql,
                    is_derived=not isinstance(inner, exp.Column),
                    source_columns=frozenset(),
                )
                graph.cte_columns[key] = [unres]
                _register_ref(graph, key, unres)

    # Outer SELECT
    for name, proj_expr in _outer_named_selects(ast):
        attempts += 1
        r1 = _tier1_resolve_column(name, ast)

        # Always try Tier 2 for CTE/subquery columns - Tier 1 traces to leaf
        # columns but loses intermediate expressions (DATE_TRUNC, CONCAT, CASE…)
        r2 = None
        if isinstance(proj_expr, exp.Column) and proj_expr.table:
            r2 = _resolved_from_tier2(proj_expr.table, proj_expr.name, relation_map)

        # Prefer Tier 2 when it captured the expression that Tier 1 lost
        if r2 is not None and r2.expression and (r1 is None or r1.expression is None):
            # Enrich with Tier 1's fully-qualified source_columns when available
            if r1 is not None and r1.source_columns:
                r2 = ResolvedColumn(
                    fqn=r2.fqn,
                    source_table=r2.source_table,
                    source_column=r2.source_column,
                    expression=r2.expression,
                    expression_ast=r2.expression_ast,
                    is_passthrough=False,
                    is_derived=True,
                    is_aggregate=r2.is_aggregate or r1.is_aggregate,
                    is_window=r2.is_window or r1.is_window,
                    source_columns=r1.source_columns,
                )
            graph.output_columns[name] = [r2]
            _register_ref(graph, name, r2)
            if isinstance(proj_expr, exp.Column) and proj_expr.table and proj_expr.name:
                _register_ref(graph, f"{proj_expr.table}.{proj_expr.name}", r2)
            successes += 1
            continue

        if r1 is not None:
            graph.output_columns[name] = [r1]
            _register_ref(graph, name, r1)
            if isinstance(proj_expr, exp.Column) and proj_expr.table and proj_expr.name:
                _register_ref(graph, f"{proj_expr.table}.{proj_expr.name}", r1)
            successes += 1
            continue

        # Tier 2 fallback when Tier 1 failed entirely
        if r2 is not None:
            graph.output_columns[name] = [r2]
            _register_ref(graph, name, r2)
            if isinstance(proj_expr, exp.Column) and proj_expr.table and proj_expr.name:
                _register_ref(graph, f"{proj_expr.table}.{proj_expr.name}", r2)
            successes += 1
            continue

        if isinstance(proj_expr, exp.Column):
            tbl, nm = proj_expr.table, proj_expr.name
            if tbl:
                r2_late = _resolved_from_tier2(tbl, nm, relation_map)
                if r2_late is not None:
                    graph.output_columns[name] = [r2_late]
                    _register_ref(graph, name, r2_late)
                    _register_ref(graph, f"{tbl}.{nm}", r2_late)
                    successes += 1
                    continue

        expr_sql = proj_expr.sql(dialect=DIALECT)
        graph.output_columns[name] = [
            ResolvedColumn(fqn=name, expression=expr_sql, is_derived=True, source_columns=frozenset())
        ]
        _register_ref(graph, name, graph.output_columns[name][0])

    if attempts:
        graph.resolution_quality = max(0.0, min(1.0, successes / attempts))
    else:
        graph.resolution_quality = 0.5

    return graph
