"""
SPJG Feature Extractor.

Decomposes a parsed SQL AST into SPJG-level features:
  S = Select expressions (aggregations, window functions)
  P = Predicate structure (WHERE/HAVING skeleton, no literal values)
  J = Join graph (tables + join keys)
  G = Group-by dimensions

Each query becomes an ordered list of features suitable for FP-Tree insertion.
Features are encoded as canonical strings for prefix sharing in the Trie.
"""

import logging
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple, cast

from sqlglot import exp

from .ast_parser import ParsedQuery
from .ddl_guard import function_violations
from .lineage_resolver import ColumnLineageGraph
from .measure_tokens import (
    composed_feature,
    composed_measure_token,
    derived_measure_token,
    expression_dimension_token,
    expression_skeleton_token,
    is_keyed_expression_token,
)

logger = logging.getLogger(__name__)

# Feature type prefixes for canonical encoding.
# Ordering matters: J (join/table) first because tables are the most shared
# structure across queries, giving maximum prefix sharing in the FP-Tree.
# C (composed ratio over aggregates) sorts after P so the existing prefix order is unchanged.
FEATURE_ORDER = {"J": 0, "G": 1, "A": 2, "W": 3, "P": 4, "C": 5}
UNION_QUERY_NOT_SUPPORTED_REASON = "UNION queries are not supported for metric-view mining yet"

# Reasons recorded on SPJGProfile.skipped_measures when an aggregate is not mined.
REASON_NESTED_AGGREGATE = "NESTED_AGGREGATE_NOT_REAGGREGATABLE"
REASON_SUBQUERY = "SUBQUERY_IN_AGGREGATE_ARGUMENT"
REASON_WINDOW = "WINDOW_IN_AGGREGATE_ARGUMENT"
REASON_DISTINCT_IN_EXPRESSION = "DISTINCT_IN_AGGREGATE_ARGUMENT"
REASON_PARAMETER = "PARAMETER_IN_AGGREGATE_ARGUMENT"
REASON_UNSUPPORTED_FUNCTION = "UNSUPPORTED_FUNCTION_IN_AGGREGATE_ARGUMENT"
# A UDF (qualified or not a Databricks built-in) would run inside the view as the app SP: never mined.
REASON_UDF_OR_UNSUPPORTED_FUNCTION = "UDF_OR_UNSUPPORTED_FUNCTION_NOT_ALLOWED"
REASON_MULTI_COLUMN_DISTINCT = "MULTI_COLUMN_DISTINCT_NOT_SUPPORTED"
REASON_DISTINCT_NON_COUNT = "DISTINCT_AGGREGATE_NOT_SUPPORTED"
REASON_LITERAL_ARGUMENT = "LITERAL_AGGREGATE_ARGUMENT_NOT_SUPPORTED"
REASON_CONSTANT_ARGUMENT = "CONSTANT_AGGREGATE_ARGUMENT"
REASON_UNATTRIBUTABLE = "UNATTRIBUTABLE_EXPRESSION_COLUMNS"
REASON_UNRESOLVED = "UNRESOLVED_AGGREGATE_ARGUMENT"
REASON_ARGUMENT_COUNT = "UNSUPPORTED_AGGREGATE_ARGUMENT_COUNT"
REASON_WINDOW_FUNCTION = "WINDOW_FUNCTION_IS_NOT_A_MEASURE"
REASON_FILTER_SUBQUERY = "AGGREGATE_IN_SCALAR_OR_FILTER_SUBQUERY"
# Reasons recorded on SPJGProfile.skipped_measures when a composed projection is not mined.
REASON_COMPOSED_TOO_FEW_AGGREGATES = "COMPOSED_NEEDS_TWO_AGGREGATES"
REASON_COMPOSED_COLUMN_OUTSIDE_AGGREGATE = "COMPOSED_COLUMN_OUTSIDE_AGGREGATE"
REASON_COMPOSED_UNSUPPORTED_NODE = "COMPOSED_UNSUPPORTED_EXPRESSION"
REASON_COMPOSED_COMPONENT = "COMPOSED_COMPONENT_NOT_ATOMIC"

# Outer(inner) aggregate pairs that can be re-aggregated without changing the result.
_REAGGREGATION_RULES: Dict[Tuple[str, str], str] = {
    ("SUM", "SUM"): "SUM",
    ("SUM", "COUNT"): "COUNT",
    ("MIN", "MIN"): "MIN",
    ("MAX", "MAX"): "MAX",
}
_MAX_SCOPE_DEPTH = 10
_GENERATED_ALIAS_RE = re.compile(r"^_col_\d+$")
_DIALECT = "databricks"


@dataclass(frozen=True, order=True)
class SPJGFeature:
    """A single SPJG feature extracted from a query.

    The sort_key ensures deterministic ordering within the same feature type.
    Cross-type ordering is handled by FEATURE_ORDER during vector construction.
    """

    feature_type: str
    canonical: str

    @property
    def sort_priority(self) -> int:
        return FEATURE_ORDER.get(self.feature_type, 99)

    def __str__(self) -> str:
        return self.canonical


@dataclass(frozen=True)
class JoinMetadata:
    """Structured join edge (parallel to canonical J:join string features)."""

    kind: str
    right_table: str
    on_sql: Optional[str] = None


@dataclass
class SPJGProfile:
    """Full SPJG decomposition of a single query."""

    parsed_query: ParsedQuery
    features: List[SPJGFeature] = field(default_factory=list)
    join_metadata: List["JoinMetadata"] = field(default_factory=list)
    complexity_score: float = 1.0
    derived_expressions: Dict[str, str] = field(default_factory=dict)
    expression_asts: Dict[str, exp.Expr] = field(default_factory=dict)
    metric_view_compatible: bool = True
    unsupported_reason: Optional[str] = None
    # (sql snippet, reason) for every aggregate that was not mined.
    skipped_measures: List[Tuple[str, str]] = field(default_factory=list)
    # composed token -> {"formula", "aggregates" {agg sql: component measure}, "alias", "ratio"}
    composed_expressions: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    @property
    def feature_vector(self) -> List[str]:
        """Ordered feature strings ready for FP-Tree insertion."""
        sorted_features = sorted(set(self.features), key=lambda f: (f.sort_priority, f.canonical))
        return [f.canonical for f in sorted_features]


def extract_spjg(
    parsed: ParsedQuery,
    catalog_columns: Optional[Mapping[str, Set[str]]] = None,
) -> SPJGProfile:
    """Extract SPJG features from a ParsedQuery.

    ``catalog_columns`` ({table fqn: column names}) is optional. When given, it lets an
    unqualified column in a multi-table expression be attributed to its single owner.

    Falls back to regex-based extraction when no AST is available.
    """
    profile = SPJGProfile(parsed_query=parsed)
    compatible, reason = classify_metric_view_support(parsed)
    profile.metric_view_compatible = compatible
    profile.unsupported_reason = reason

    if parsed.ast is None:
        _extract_regex_features(parsed, profile)
        return profile

    ast = parsed.ast
    lineage: Optional[ColumnLineageGraph] = parsed.lineage_graph

    _extract_join_features(ast, profile)
    _extract_group_features(ast, profile, lineage, catalog_columns)
    _extract_agg_features(ast, profile, lineage, catalog_columns)
    _extract_composed_features(ast, profile, lineage, catalog_columns)
    _extract_window_features(ast, profile, lineage)
    _extract_predicate_features(ast, profile, lineage)
    _compute_complexity(ast, profile)

    return profile


def classify_metric_view_support(parsed: ParsedQuery) -> Tuple[bool, Optional[str]]:
    """Return whether a parsed query is eligible for metric-view mining.

    We currently exclude UNION / UNION ALL shapes from candidate mining.
    Lower-level parsing and lineage still run so diagnostics and tests keep
    working, but discovery should not turn these queries into MV candidates
    until query-backed metric view generation exists.
    """
    sql_text = str(parsed.original_sql or "")
    if parsed.ast is not None and any(True for _ in parsed.ast.find_all(exp.Union)):
        return False, UNION_QUERY_NOT_SUPPORTED_REASON
    if re.search(r"\bUNION\b", sql_text, flags=re.IGNORECASE):
        return False, UNION_QUERY_NOT_SUPPORTED_REASON
    return True, None


# ---------------------------------------------------------------------------
# Join graph features (J)
# ---------------------------------------------------------------------------


def _extract_join_features(ast: exp.Expr, profile: SPJGProfile):
    """Extract table access and join relationship features.

    J:table(catalog.schema.name) - each table accessed
    J:join(left,right,ON:col)    - each join relationship
    """
    tables = {}
    for table_node in ast.find_all(exp.Table):
        name = _full_table_name(table_node)
        # Skip CTE/subquery aliases (unqualified single segment) - not physical tables
        if name and "." not in name:
            continue
        if name and not name.startswith("_"):
            tables[name] = table_node
            profile.features.append(SPJGFeature("J", f"J:table({name})"))

    for join_node in ast.find_all(exp.Join):
        joined_table = join_node.find(exp.Table)
        if not joined_table:
            continue

        right_name = _resolved_join_right_name(joined_table, ast)
        join_kind = _join_kind(join_node)

        on_clause = join_node.find(exp.EQ)
        if on_clause:
            on_cols = sorted({c.name for c in on_clause.find_all(exp.Column) if c.name})
            on_str = ",".join(on_cols) if on_cols else "?"
        else:
            on_str = "?"

        profile.features.append(SPJGFeature("J", f"J:join({join_kind},{right_name},ON:{on_str})"))
        on_node = join_node.args.get("on")
        on_sql = on_node.sql(dialect="databricks") if on_node else None
        profile.join_metadata.append(
            JoinMetadata(
                kind=join_kind,
                right_table=right_name or "",
                on_sql=on_sql,
            )
        )


def _full_table_name(table_node: exp.Table) -> Optional[str]:
    """Build fully qualified table name from a Table AST node."""
    parts = []
    if table_node.catalog:
        parts.append(table_node.catalog)
    if table_node.db:
        parts.append(table_node.db)
    if table_node.name:
        parts.append(table_node.name)
    return ".".join(parts) if parts else None


def _join_kind(join_node: exp.Join) -> str:
    side = str(join_node.args.get("side") or "").upper().strip()
    kind = str(join_node.args.get("kind") or "").upper().strip()
    return f"{side} {kind}".strip() or "INNER"


def _single_physical_source_table(node: exp.Expr) -> Optional[str]:
    tables = sorted({name for table in node.find_all(exp.Table) if (name := _full_table_name(table)) and "." in name})
    return tables[0] if len(tables) == 1 else None


def _resolved_join_right_name(
    joined_table: exp.Table,
    ast: exp.Expr,
) -> Optional[str]:
    right_name = _full_table_name(joined_table)
    if right_name and "." in right_name:
        return right_name

    alias = str(right_name or joined_table.name or "").strip()
    if not alias:
        return right_name

    cte_map = _collect_cte_map(ast)
    if alias in cte_map:
        physical = _single_physical_source_table(cte_map[alias])
        if physical:
            return physical
    return right_name


def _collect_cte_map(ast: exp.Expr) -> Dict[str, exp.Select]:
    ctes: Dict[str, exp.Select] = {}
    for with_node in ast.find_all(exp.With):
        for cte in with_node.expressions:
            alias = cte.alias
            if not alias:
                continue
            inner = cte.this
            if isinstance(inner, exp.Select):
                ctes[alias] = inner
            elif isinstance(inner, exp.Subquery) and isinstance(inner.this, exp.Select):
                ctes[alias] = inner.this
    return ctes


# ---------------------------------------------------------------------------
# Group-by features (G)
# ---------------------------------------------------------------------------


def _outer_query_selects(node: exp.Expr) -> List[exp.Select]:
    """SELECT nodes at the outermost query boundary (WITH body, each UNION arm).

    Does not descend into CTE subqueries or FROM subqueries - only the
    client-visible SELECT level, so inner GROUP BY grains are not mined as G:dim.
    """
    if isinstance(node, exp.With):
        return _outer_query_selects(node.this)
    if isinstance(node, exp.Union):
        return _outer_query_selects(node.this) + _outer_query_selects(node.expression)
    if isinstance(node, exp.Select):
        return [node]
    return []


def _extract_group_features(
    ast: exp.Expr,
    profile: SPJGProfile,
    lineage: Optional[ColumnLineageGraph],
    catalog_columns: Optional[Mapping[str, Set[str]]] = None,
):
    """Extract GROUP BY dimension features from the outermost SELECT(s) only.

    G:dim(table.col_name)       - each grouping column, table-qualified when available
    G:dim(leaf#hash8)           - each deterministic scalar GROUP BY expression (see expression_dimension_token)
    G:dim(EXPR(class))          - any other GROUP BY expression, kept downstream by the spine
    """
    ctx = _context_for(ast, lineage, catalog_columns)
    seen_group: set[int] = set()
    for sel in _outer_query_selects(ast):
        grp = sel.args.get("group")
        if not isinstance(grp, exp.Group):
            continue
        gid = id(grp)
        if gid in seen_group:
            continue
        seen_group.add(gid)

        dims = set()
        if grp.args.get("all") and not grp.expressions:
            dims.update(_group_by_all_dims(sel, profile, lineage, ctx))
        else:
            for expr in grp.expressions:
                if isinstance(expr, exp.Column):
                    dims.add(_resolved_column_name(expr, lineage, profile))
                else:
                    dims.add(_group_expression_dim(expr, sel, profile, ctx))

        for dim in sorted(dims):
            profile.features.append(SPJGFeature("G", f"G:dim({dim})"))


def _group_by_all_dims(
    sel: exp.Select,
    profile: SPJGProfile,
    lineage: Optional[ColumnLineageGraph],
    ctx: "_ExtractionContext",
) -> List[str]:
    dims: List[str] = []
    for projection in sel.expressions:
        inner = projection.this if isinstance(projection, exp.Alias) else projection
        if inner is None or isinstance(inner, (exp.Star, exp.Literal)):
            continue
        if isinstance(inner, exp.Window) or list(inner.find_all(exp.Window)):
            continue
        if isinstance(inner, exp.AggFunc) or list(inner.find_all(exp.AggFunc)):
            continue

        alias = projection.alias_or_name if hasattr(projection, "alias_or_name") else ""
        if isinstance(inner, exp.Column):
            if alias:
                expr_sql = inner.sql(dialect="databricks")
                if expr_sql and alias != expr_sql:
                    profile.derived_expressions.setdefault(alias, expr_sql)
                    profile.expression_asts.setdefault(alias, inner)
                dims.append(alias)
            else:
                dims.append(_resolved_column_name(inner, lineage, profile))
            continue
        # An expression is named by its expression, not its projection alias, so the same expression gets the same
        # token under any alias (the alias only names the field, see _group_expression_dim).
        dims.append(_group_expression_dim(inner, sel, profile, ctx, _user_alias(projection)))
    return dims


def _user_alias(projection: exp.Expr) -> str:
    """The SQL alias written by the user. The parser gives an unaliased projection a generated ``_col_N`` alias."""
    alias = projection.alias if isinstance(projection, exp.Alias) else ""
    return "" if _GENERATED_ALIAS_RE.match(alias) else alias


def _projection_alias(sel: exp.Select, expr: exp.Expr) -> str:
    """Alias of the outer projection that is the same expression as a GROUP BY expression, if any."""
    for projection in sel.expressions:
        if isinstance(projection, exp.Alias) and projection.this == expr:
            return _user_alias(projection)
    return ""


def _expression_dimension(
    expr: exp.Expr,
    sel: Optional[exp.Select],
    ctx: "_ExtractionContext",
) -> Tuple[str, Optional[exp.Expr]]:
    """(token, AST) of a GROUP BY expression.

    A deterministic scalar expression over the query's columns gets its keyed token and an AST with physical
    column qualifiers (the generator re-qualifies them to view aliases). Anything else gets its EXPR(class)
    skeleton and no AST.
    """
    if sel is not None:
        try:
            inlined = _inline_expression(expr, sel, ctx, 0)
        except _SkipMeasure:
            inlined = None
        token = expression_dimension_token(inlined) if inlined is not None else None
        if token:
            return token, inlined
    return _expr_skeleton(expr), None


def _group_expression_dim(
    expr: exp.Expr,
    sel: exp.Select,
    profile: SPJGProfile,
    ctx: "_ExtractionContext",
    alias: str = "",
) -> str:
    """G:dim token of one GROUP BY expression; records its AST under that token when it has one."""
    token, ast = _expression_dimension(expr, sel, ctx)
    if ast is not None:
        if not alias:
            alias = _projection_alias(sel, expr)
        if alias:
            ast = exp.Alias(this=ast, alias=exp.to_identifier(alias))
        profile.expression_asts.setdefault(token, ast)
    return token


def expression_dimension_mining(
    parsed: ParsedQuery,
    sel: exp.Select,
    node: exp.Expr,
    catalog_columns: Optional[Mapping[str, Set[str]]] = None,
) -> Optional[str]:
    """Keyed dimension token of an expression inside the outer SELECT ``sel``, or None.

    ``node`` may be a copy of a WHERE sub-expression (its columns resolve against ``sel``). The query rewriter uses
    it to map ``date_trunc('MONTH', o_orderdate)`` in a filter onto the expression dimension that the GROUP BY
    built, since both tokens come from the same function.
    """
    if parsed.ast is None:
        return None
    ctx = _context_for(parsed.ast, parsed.lineage_graph, catalog_columns)
    token, _ast = _expression_dimension(node, sel, ctx)
    return token if is_keyed_expression_token(token) else None


# ---------------------------------------------------------------------------
# Aggregation features (A)
# ---------------------------------------------------------------------------


def _extract_agg_features(
    ast: exp.Expr,
    profile: SPJGProfile,
    lineage: Optional[ColumnLineageGraph],
    catalog_columns: Optional[Mapping[str, Set[str]]] = None,
):
    """Extract aggregation function features.

    A:func(SUM,table.col_name)     - aggregation over a plain column
    A:func(SUM,a+b#1a2b3c4d)       - aggregation over an expression (derived token)
    A:func(COUNT_DISTINCT,col)     - COUNT(DISTINCT col)

    Aggregates that cannot be mined are recorded on ``profile.skipped_measures``.
    """
    ctx = _context_for(ast, lineage, catalog_columns)
    seen = set()
    for agg_node in ast.find_all(exp.AggFunc):
        try:
            scope_reason = _aggregate_scope_reason(agg_node)
            if scope_reason:
                raise _SkipMeasure(scope_reason)
            measure = _aggregate_measure(agg_node, lineage, profile, ctx)
        except _SkipMeasure as skip:
            snippet = agg_node.sql(dialect=_DIALECT)[:300]
            logger.info(
                "Skipping unsupported aggregate feature %s in mining (%s): %s",
                type(agg_node).__name__.upper(),
                skip.reason,
                snippet,
            )
            profile.skipped_measures.append((snippet, skip.reason))
            continue

        if measure.derived_sql is not None:
            profile.derived_expressions.setdefault(measure.token, measure.derived_sql)
            profile.expression_asts.setdefault(measure.token, cast(exp.Expr, measure.derived_ast))
        canonical = f"A:func({measure.func},{measure.token})"

        if canonical not in seen:
            seen.add(canonical)
            profile.features.append(SPJGFeature("A", canonical))


def _aggregate_scope_reason(agg_node: exp.AggFunc) -> Optional[str]:
    """Why an aggregate is outside the measure scope, or None when it can be mined.

    Measures come from the outer query and from the CTEs and FROM/JOIN subqueries that feed
    it (the inner aggregates are needed by the re-aggregation rule). Not mined:
      - the aggregate that is itself a window function (``SUM(x) OVER (...)``), which is
        captured as a W feature; a group aggregate nested inside a window is kept;
      - aggregates in scalar, IN or EXISTS subqueries, which feed a filter or a ratio and can
        read other tables.
    """
    parent = agg_node.parent
    if isinstance(parent, exp.Window) and parent.this is agg_node:
        return REASON_WINDOW_FUNCTION
    select = agg_node.find_ancestor(exp.Select)
    while select is not None:
        holder = select.parent
        while isinstance(holder, (exp.Union, exp.Intersect, exp.Except)):
            holder = holder.parent
        if holder is None or isinstance(holder, (exp.CTE, exp.With, exp.Create, exp.Insert)):
            pass
        elif isinstance(holder, exp.Subquery) and (
            holder.parent is None or isinstance(holder.parent, (exp.From, exp.Join))
        ):
            pass
        else:
            return REASON_FILTER_SUBQUERY
        select = holder.find_ancestor(exp.Select) if holder is not None else None
    return None


class _SkipMeasure(Exception):
    """Raised when an aggregate cannot be mined; ``reason`` is recorded on the profile."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass
class _MeasureResult:
    func: str
    token: str
    derived_sql: Optional[str] = None
    derived_ast: Optional[exp.Expr] = None


@dataclass
class _Relation:
    """One FROM/JOIN source of a SELECT: a physical table, a CTE or subquery, or opaque."""

    kind: str  # "physical" | "select" | "opaque"
    fqn: str = ""
    select: Optional[exp.Select] = None


@dataclass
class _ExtractionContext:
    ast: exp.Expr
    lineage: Optional[ColumnLineageGraph]
    catalog_columns: Optional[Mapping[str, Set[str]]]
    cte_map: Dict[str, exp.Select]
    cte_names: Set[str]


def _context_for(
    ast: exp.Expr,
    lineage: Optional[ColumnLineageGraph],
    catalog_columns: Optional[Mapping[str, Set[str]]],
) -> _ExtractionContext:
    normalized_catalog = None
    if catalog_columns:
        normalized_catalog = {
            str(table).strip().lower(): {str(col).strip().lower() for col in cols}
            for table, cols in catalog_columns.items()
        }
    return _ExtractionContext(
        ast=ast,
        lineage=lineage,
        catalog_columns=normalized_catalog,
        cte_map={alias.lower(): sel for alias, sel in _collect_cte_map(ast).items()},
        cte_names={str(cte.alias).lower() for cte in ast.find_all(exp.CTE) if cte.alias},
    )


def _aggregate_measure(
    agg_node: exp.AggFunc,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
    ctx: _ExtractionContext,
) -> _MeasureResult:
    """Mine one aggregate into (func, token). Raises _SkipMeasure with a reason."""
    func, arg = _aggregate_func_and_args(agg_node)
    if arg is None:
        return _MeasureResult(func, "*")
    node = _unwrap_paren(arg)
    if isinstance(node, exp.Star):
        return _MeasureResult(func, "*")
    if isinstance(node, exp.Literal):
        if func == "COUNT":
            # COUNT of a non-null literal counts every row, as COUNT(*) does: one token for both spellings.
            return _MeasureResult(func, "*")
        if node.sql(dialect=_DIALECT).strip() == "1":
            return _MeasureResult(func, "1")
        raise _SkipMeasure(REASON_LITERAL_ARGUMENT)

    sel = agg_node.find_ancestor(exp.Select)
    if isinstance(node, exp.Column):
        resolved = _resolve_column(node, sel, ctx) if sel is not None else None
        if resolved is None or resolved[0] == "physical":
            # Plain (or unresolvable) column: keep the existing token shape.
            token = _resolved_column_name(node, lineage, profile)
            if "+" in token:
                raise _SkipMeasure(REASON_UNRESOLVED)
            return _MeasureResult(func, token)

    _reject_unsupported_nodes(node)
    inlined = _inline_expression(node, sel, ctx, 0)
    return _measure_from_inlined(func, inlined, ctx)


def _aggregate_func_and_args(agg_node: exp.AggFunc) -> Tuple[str, Optional[exp.Expr]]:
    """Function name (COUNT(DISTINCT x) -> COUNT_DISTINCT) and its single argument, if any."""
    this = agg_node.this
    if isinstance(agg_node, exp.Count) and isinstance(this, exp.Distinct):
        exprs = list(this.expressions or [])
        if len(exprs) != 1:
            raise _SkipMeasure(REASON_MULTI_COLUMN_DISTINCT)
        return "COUNT_DISTINCT", exprs[0]
    if isinstance(this, exp.Distinct):
        raise _SkipMeasure(REASON_DISTINCT_NON_COUNT)
    func = type(agg_node).__name__.upper()
    args = _aggregate_arg_nodes(agg_node)
    if not args:
        return func, None
    if len(args) != 1:
        raise _SkipMeasure(REASON_ARGUMENT_COUNT)
    return func, args[0]


def _unwrap_paren(node: exp.Expr) -> exp.Expr:
    if isinstance(node, exp.Paren) and isinstance(node.this, exp.Expression):
        return node.this
    return node


def _scope_relations(sel: exp.Select, ctx: _ExtractionContext) -> Tuple[Dict[str, _Relation], List[_Relation], bool]:
    """Relations visible in one SELECT: (by alias/name key, unique relations, has opaque source)."""
    sources: List[exp.Expr] = []
    frm = sel.args.get("from_") or sel.args.get("from")  # sqlglot >= 30 uses "from_"
    if frm is not None and frm.this is not None:
        sources.append(frm.this)
    for join in sel.args.get("joins") or []:
        if join.this is not None:
            sources.append(join.this)

    by_key: Dict[str, _Relation] = {}
    unique: List[_Relation] = []
    has_opaque = False
    for src in sources:
        keys: List[str] = []
        if isinstance(src, exp.Subquery) and isinstance(src.this, exp.Select):
            rel = _Relation("select", select=src.this)
            keys = [str(src.alias or "").lower()]
        elif isinstance(src, exp.Table):
            name = str(src.name or "").lower()
            alias = str(src.alias or "").lower()
            if not src.db and not src.catalog and name in ctx.cte_names:
                if name in ctx.cte_map:
                    rel = _Relation("select", select=ctx.cte_map[name])
                else:
                    rel = _Relation("opaque")
            else:
                rel = _Relation("physical", fqn=(_full_table_name(src) or "").lower())
            if rel.kind == "physical":
                keys = [alias or name, rel.fqn]
            else:
                keys = [alias or name]
        else:
            rel = _Relation("opaque")

        if rel.kind == "opaque":
            has_opaque = True
        unique.append(rel)
        for key in keys:
            if key:
                by_key[key] = rel
    return by_key, unique, has_opaque


def _projection(sel: exp.Select, name: str) -> Optional[exp.Expr]:
    for item in sel.expressions:
        if str(item.alias_or_name or "").lower() == name:
            return item.this if isinstance(item, exp.Alias) else item
    return None


def _owner_by_catalog(name: str, physical: List[_Relation], ctx: _ExtractionContext) -> Optional[str]:
    if not ctx.catalog_columns:
        return None
    owners = [rel.fqn for rel in physical if rel.fqn and name in ctx.catalog_columns.get(rel.fqn, set())]
    return owners[0] if len(owners) == 1 else None


def _resolve_column(
    col: exp.Column,
    sel: Optional[exp.Select],
    ctx: _ExtractionContext,
    depth: int = 0,
) -> Optional[Tuple[Any, ...]]:
    """Resolve a column through the AST scope of ``sel``.

    Returns ("physical", table_fqn_or_None, name) for a base column, or
    ("expr", projection_expression, owner_select) for a CTE/subquery output that is an
    expression. Returns None when the column cannot be resolved safely.
    """
    name = str(col.name or "").lower()
    if not name or sel is None or depth > _MAX_SCOPE_DEPTH:
        return None
    by_key, unique, has_opaque = _scope_relations(sel, ctx)

    if col.table:
        rel = by_key.get(str(col.table).lower())
        if rel is None or rel.kind == "opaque":
            return None
    else:
        if has_opaque:
            return None
        hits = [r for r in unique if r.kind == "select" and _projection(cast(exp.Select, r.select), name) is not None]
        if len(hits) > 1:
            return None
        if not hits:
            physical = [r for r in unique if r.kind == "physical"]
            if not physical:
                return None
            if len(physical) == 1:
                return ("physical", physical[0].fqn or None, name)
            return ("physical", _owner_by_catalog(name, physical, ctx), name)
        rel = hits[0]

    if rel.kind == "physical":
        return ("physical", rel.fqn or None, name)
    proj = _projection(cast(exp.Select, rel.select), name)
    if proj is None:
        return None
    if isinstance(proj, exp.Column):
        return _resolve_column(proj, rel.select, ctx, depth + 1)
    return ("expr", proj, rel.select)


def _physical_column_node(name: str, table: Optional[str]) -> exp.Column:
    """Base column qualified with its physical table (lowercase parts)."""
    parts = table.split(".") if table else []
    if not parts:
        return exp.column(name)
    kwargs: Dict[str, Any] = {"table": parts[-1]}
    if len(parts) >= 2:
        kwargs["db"] = parts[-2]
    if len(parts) >= 3:
        kwargs["catalog"] = parts[-3]
    return exp.column(name, **kwargs)


def _inline_expression(
    node: exp.Expr,
    sel: Optional[exp.Select],
    ctx: _ExtractionContext,
    depth: int,
) -> exp.Expr:
    """Copy of ``node`` where every column is replaced by its base column (or its CTE expression)."""
    if depth > _MAX_SCOPE_DEPTH:
        raise _SkipMeasure(REASON_UNRESOLVED)
    if isinstance(node, exp.Column):
        return _column_source(node, sel, ctx, depth)
    copy = node.copy()
    for col in list(copy.find_all(exp.Column)):
        col.replace(_column_source(col, sel, ctx, depth))
    return copy


def _column_source(
    col: exp.Column,
    sel: Optional[exp.Select],
    ctx: _ExtractionContext,
    depth: int,
) -> exp.Expr:
    resolved = _resolve_column(col, sel, ctx)
    if resolved is None:
        raise _SkipMeasure(REASON_UNRESOLVED)
    if resolved[0] == "physical":
        return _physical_column_node(resolved[2], resolved[1])
    _reject_unsupported_nodes(resolved[1])
    return _inline_expression(resolved[1], resolved[2], ctx, depth + 1)


def _reject_unsupported_nodes(node: exp.Expr) -> None:
    """Raise _SkipMeasure for subqueries, window functions, parameters, UDFs and generators."""
    if function_violations(node):
        raise _SkipMeasure(REASON_UDF_OR_UNSUPPORTED_FUNCTION)
    for sub in node.find_all(exp.Expression):
        if isinstance(sub, (exp.Subquery, exp.Select, exp.Exists, exp.Union, exp.Except, exp.Intersect)):
            raise _SkipMeasure(REASON_SUBQUERY)
        if isinstance(sub, exp.Window):
            raise _SkipMeasure(REASON_WINDOW)
        if isinstance(sub, (exp.Placeholder, exp.Parameter)):
            raise _SkipMeasure(REASON_PARAMETER)
        if isinstance(sub, (exp.Explode, exp.Posexplode, exp.Unnest, exp.Rand, exp.Uuid)):
            raise _SkipMeasure(REASON_UNSUPPORTED_FUNCTION)
        if isinstance(sub, exp.Distinct) and not isinstance(sub.parent, exp.AggFunc):
            raise _SkipMeasure(REASON_DISTINCT_IN_EXPRESSION)


def _measure_from_inlined(func: str, node: exp.Expr, ctx: _ExtractionContext) -> _MeasureResult:
    """Turn an inlined (base-column) argument into a measure, or collapse a re-aggregation."""
    aggregates = list(node.find_all(exp.AggFunc))
    if aggregates:
        if isinstance(node, exp.AggFunc) and len(aggregates) == 1:
            return _reaggregate(func, node, ctx)
        raise _SkipMeasure(REASON_NESTED_AGGREGATE)

    _reject_unsupported_nodes(node)
    columns = list(node.find_all(exp.Column))
    if any(not col.table for col in columns):
        # Multi-table expression with a column that no in-scope relation can own.
        raise _SkipMeasure(REASON_UNATTRIBUTABLE)
    leaves = sorted({col.name.lower() for col in columns if col.name})
    if not leaves:
        raise _SkipMeasure(REASON_CONSTANT_ARGUMENT)

    qualified = node.copy()
    _lowercase_identifiers(qualified)
    normalized = re.sub(r"\s+", " ", qualified.sql(dialect=_DIALECT, identify=False)).strip()
    token = derived_measure_token(leaves, normalized)

    bare = node.copy()
    for col in bare.find_all(exp.Column):
        col.set("table", None)
        col.set("db", None)
        col.set("catalog", None)
    _lowercase_identifiers(bare)
    return _MeasureResult(func, token, bare.sql(dialect=_DIALECT), bare)


def _reaggregate(outer_func: str, inner: exp.AggFunc, ctx: _ExtractionContext) -> _MeasureResult:
    """Collapse AGG_outer(AGG_inner(x)) to one distributive aggregate over x, when provably equal."""
    inner_func, inner_arg = _aggregate_func_and_args(inner)
    rule = _REAGGREGATION_RULES.get((outer_func, inner_func))
    if rule is None or _nested_select_blocks_reaggregation(ctx):
        raise _SkipMeasure(REASON_NESTED_AGGREGATE)
    if inner_arg is None:
        return _MeasureResult(rule, "*")
    node = _unwrap_paren(inner_arg)
    if isinstance(node, exp.Star):
        return _MeasureResult(rule, "*")
    if isinstance(node, exp.Literal):
        if node.sql(dialect=_DIALECT).strip() == "1":
            return _MeasureResult(rule, "1")
        raise _SkipMeasure(REASON_LITERAL_ARGUMENT)
    if isinstance(node, exp.Column):
        return _MeasureResult(rule, node.name.lower())
    return _measure_from_inlined(rule, node, ctx)


def _nested_select_blocks_reaggregation(ctx: _ExtractionContext) -> bool:
    """True when a non-outermost SELECT filters or reshapes rows after aggregating."""
    outer_ids = {id(sel) for sel in _outer_query_selects(ctx.ast)}
    for sel in ctx.ast.find_all(exp.Select):
        if id(sel) in outer_ids:
            continue
        if sel.args.get("having") or sel.args.get("limit") or sel.args.get("qualify") or sel.args.get("distinct"):
            return True
    return False


def _lowercase_identifiers(node: exp.Expr) -> None:
    for ident in node.find_all(exp.Identifier):
        ident.set("this", ident.name.lower())


def _aggregate_arg_nodes(agg_node: exp.AggFunc) -> List[exp.Expr]:
    seen_ids = set()
    out: List[exp.Expr] = []

    def _add(node):
        if node is None:
            return
        if isinstance(node, list):
            for item in node:
                _add(item)
            return
        if not isinstance(node, exp.Expression):
            return
        nid = id(node)
        if nid in seen_ids:
            return
        seen_ids.add(nid)
        out.append(node)

    _add(getattr(agg_node, "this", None))
    _add(getattr(agg_node, "expression", None))
    _add(getattr(agg_node, "expressions", None))
    _add(getattr(agg_node, "args", {}).get("this"))
    _add(getattr(agg_node, "args", {}).get("expression"))
    _add(getattr(agg_node, "args", {}).get("expressions"))
    return out


# ---------------------------------------------------------------------------
# Composed measures (C): ratios over mined aggregates, e.g. SUM(price) / COUNT(*)
# ---------------------------------------------------------------------------

# Only distributive or simple aggregates may be components: each must also be a spine measure.
_COMPOSABLE_FUNCS = frozenset({"SUM", "AVG", "MIN", "MAX", "COUNT", "COUNT_DISTINCT"})
# Nodes allowed outside the aggregates of a composed projection (arithmetic and conditionals).
_COMPOSED_ALLOWED_NODES = (
    exp.Add,
    exp.Sub,
    exp.Mul,
    exp.Div,
    exp.Neg,
    exp.Paren,
    exp.Nullif,
    exp.Coalesce,
    exp.If,
    exp.Case,
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
    exp.And,
    exp.Or,
    exp.Not,
)


def top_level_aggregates(node: exp.Expr) -> List[exp.Expr]:
    """Aggregates in ``node`` that are not nested inside another aggregate, in tree order."""
    if isinstance(node, exp.AggFunc):
        return [node]
    found: List[exp.Expr] = []
    for child in node.iter_expressions():
        found.extend(top_level_aggregates(child))
    return found


def _composed_shape_reason(node: exp.Expr) -> Optional[str]:
    """None when everything outside the aggregates is arithmetic, NULLIF/COALESCE or CASE/IF."""
    if isinstance(node, exp.AggFunc):
        return None
    if isinstance(node, exp.Window):
        return REASON_WINDOW
    if isinstance(node, (exp.Subquery, exp.Select, exp.Exists, exp.Union, exp.Except, exp.Intersect)):
        return REASON_SUBQUERY
    if isinstance(node, exp.Column):
        return REASON_COMPOSED_COLUMN_OUTSIDE_AGGREGATE
    if isinstance(node, exp.Literal):
        return REASON_COMPOSED_UNSUPPORTED_NODE if node.is_string else None
    if isinstance(node, exp.Null):
        return None
    if not isinstance(node, _COMPOSED_ALLOWED_NODES):
        return REASON_COMPOSED_UNSUPPORTED_NODE
    for child in node.iter_expressions():
        reason = _composed_shape_reason(child)
        if reason:
            return reason
    return None


def _composed_measure_from_projection(
    inner: exp.Expr,
    alias: str,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
    ctx: _ExtractionContext,
) -> Tuple[str, List[str], Dict[str, Any]]:
    """(token, component measures, entry) for a composed projection; raises _SkipMeasure."""
    shape_reason = _composed_shape_reason(inner)
    if shape_reason:
        raise _SkipMeasure(shape_reason)
    aggregates = top_level_aggregates(inner)
    if len(aggregates) < 2:
        raise _SkipMeasure(REASON_COMPOSED_TOO_FEW_AGGREGATES)

    component_keys: List[str] = []
    for agg in aggregates:
        scope_reason = _aggregate_scope_reason(cast(exp.AggFunc, agg))
        if scope_reason:
            raise _SkipMeasure(scope_reason)
        measure = _aggregate_measure(cast(exp.AggFunc, agg), lineage, profile, ctx)
        if measure.func not in _COMPOSABLE_FUNCS or (measure.token in {"*", "1"} and measure.func != "COUNT"):
            raise _SkipMeasure(REASON_COMPOSED_COMPONENT)
        component_keys.append(f"{measure.func},{measure.token}")

    # Template: the projection with every top-level aggregate written as its atomic measure.
    template_tree = inner.copy()
    for agg_copy, key in zip(top_level_aggregates(template_tree), component_keys):
        agg_copy.replace(exp.var(f"[{key}]"))
    template = re.sub(r"\s+", " ", template_tree.sql(dialect=_DIALECT)).strip()
    token = composed_measure_token(template)

    components: List[str] = list(dict.fromkeys(component_keys))
    entry = {
        "formula": inner.sql(dialect=_DIALECT),
        "aggregates": {agg.sql(dialect=_DIALECT): key for agg, key in zip(aggregates, component_keys)},
        "alias": alias or None,
        "ratio": inner.find(exp.Div) is not None,
    }
    return token, components, entry


def _composed_projection_pairs(sel: exp.Select):
    """(projection expression, alias) for each projection of an outer SELECT."""
    for projection in sel.expressions:
        inner = projection.this if isinstance(projection, exp.Alias) else projection
        alias = projection.alias if isinstance(projection, exp.Alias) else ""
        yield projection, inner, alias


def _extract_composed_features(
    ast: exp.Expr,
    profile: SPJGProfile,
    lineage: Optional[ColumnLineageGraph],
    catalog_columns: Optional[Mapping[str, Set[str]]] = None,
):
    """Mine ratio-style outer projections (two or more aggregates) as composed measures.

    C:compose(token|component|...) - the formula is kept in profile.composed_expressions.
    Projections that cannot be mined are recorded on profile.skipped_measures.
    """
    ctx = _context_for(ast, lineage, catalog_columns)
    seen: set[str] = set()
    for sel in _outer_query_selects(ast):
        for _projection, inner, alias in _composed_projection_pairs(sel):
            if inner is None or len(top_level_aggregates(inner)) < 2:
                continue
            try:
                token, components, entry = _composed_measure_from_projection(inner, alias, lineage, profile, ctx)
            except _SkipMeasure as skip:
                snippet = inner.sql(dialect=_DIALECT)[:300]
                logger.info("Skipping composed measure (%s): %s", skip.reason, snippet)
                profile.skipped_measures.append((snippet, skip.reason))
                continue
            profile.composed_expressions.setdefault(token, entry)
            canonical = composed_feature(token, components)
            if canonical not in seen:
                seen.add(canonical)
                profile.features.append(SPJGFeature("C", canonical))


# ---------------------------------------------------------------------------
# Window function features (W)
# ---------------------------------------------------------------------------


def _extract_window_features(ast: exp.Expr, profile: SPJGProfile, lineage: Optional[ColumnLineageGraph]):
    """Extract window function features with range hints for metric view generation.

    W:func(SUM,PARTITION:col,ORDER:col,RANGE:trailing_7_row)
    """
    seen = set()
    for window_node in ast.find_all(exp.Window):
        func_expr = window_node.this
        func_name = type(func_expr).__name__.upper() if func_expr else "UNKNOWN"

        inner_agg_cols = sorted(
            {
                _resolved_column_name(c, lineage, profile)
                for c in (func_expr.find_all(exp.Column) if func_expr else [])
                if c.name
            }
        )

        partition_cols: List[str] = []
        for partition in window_node.find_all(exp.PartitionedByProperty):
            partition_cols.extend(
                _resolved_column_name(c, lineage, profile) for c in partition.find_all(exp.Column) if c.name
            )
        if not partition_cols:
            partition_by = window_node.args.get("partition_by")
            if partition_by:
                partition_cols = [
                    _resolved_column_name(c, lineage, profile)
                    for expr in partition_by
                    for c in (expr.find_all(exp.Column) if hasattr(expr, "find_all") else [])
                    if c.name
                ]

        order_cols = []
        order = window_node.args.get("order")
        if order:
            order_node = order if isinstance(order, exp.Order) else None
            if order_node:
                order_cols = [
                    _resolved_column_name(c, lineage, profile)
                    for expr in order_node.expressions
                    for c in expr.find_all(exp.Column)
                    if c.name
                ]

        range_hint = _detect_window_range(window_node)

        p_str = ",".join(sorted(partition_cols)) if partition_cols else "?"
        o_str = ",".join(sorted(order_cols)) if order_cols else "?"
        agg_str = ",".join(inner_agg_cols) if inner_agg_cols else ""
        canonical = f"W:func({func_name},PARTITION:{p_str},ORDER:{o_str},RANGE:{range_hint})"
        if agg_str:
            canonical = f"W:func({func_name},AGG:{agg_str},PARTITION:{p_str},ORDER:{o_str},RANGE:{range_hint})"

        if canonical not in seen:
            seen.add(canonical)
            profile.features.append(SPJGFeature("W", canonical))


def _detect_window_range(window_node: exp.Window) -> str:
    """Map SQL window frame to a metric view range hint."""
    spec = window_node.args.get("spec")
    if spec is None:
        return "current"

    kind = str(getattr(spec, "args", {}).get("kind", "")).upper()
    start = spec.args.get("start")

    if start and isinstance(start, exp.WindowSpec):
        start_val = str(start)
    elif start:
        start_val = str(start)
    else:
        start_val = ""

    start_upper = start_val.upper() if start_val else ""

    if "UNBOUNDED" in start_upper:
        return "cumulative"

    if "PRECEDING" in start_upper:
        import re

        m = re.search(r"(\d+)", start_val)
        if m:
            n = m.group(1)
            unit = "row" if kind == "ROWS" or not kind else "day"
            return f"trailing_{n}_{unit}"
        return "trailing"

    return "current"


# ---------------------------------------------------------------------------
# Predicate structure features (P)
# ---------------------------------------------------------------------------


def _extract_predicate_features(ast: exp.Expr, profile: SPJGProfile, lineage: Optional[ColumnLineageGraph]):
    """Extract predicate skeleton features from WHERE and HAVING.

    P:where(col=?)           - equality filter
    P:where(col BETWEEN ?,?) - range filter
    P:where(col IN (?))      - IN-list filter
    P:having(...)            - HAVING predicates
    """
    for where_node in ast.find_all(exp.Where):
        _extract_predicate_nodes(where_node.this, "where", profile, lineage)

    for having_node in ast.find_all(exp.Having):
        _extract_predicate_nodes(having_node.this, "having", profile, lineage)


def _extract_predicate_nodes(
    node: exp.Expr,
    clause_type: str,
    profile: SPJGProfile,
    lineage: Optional[ColumnLineageGraph],
):
    """Recursively extract predicate skeletons."""
    if isinstance(node, (exp.And, exp.Or)):
        for child in node.iter_expressions():
            _extract_predicate_nodes(child, clause_type, profile, lineage)
        return

    skeleton = _predicate_skeleton(node, lineage, profile)
    if skeleton:
        profile.features.append(SPJGFeature("P", f"P:{clause_type}({skeleton})"))


def _predicate_skeleton(
    node: exp.Expr,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
) -> Optional[str]:
    """Build a structural skeleton of a predicate (no literal values)."""
    if isinstance(node, exp.EQ):
        col = _first_column_name(node, lineage, profile)
        return f"{col}=?" if col else None
    if isinstance(node, (exp.GT, exp.GTE, exp.LT, exp.LTE)):
        col = _first_column_name(node, lineage, profile)
        op = type(node).__name__.upper()
        return f"{col} {op} ?" if col else None
    if isinstance(node, exp.Between):
        col = _first_column_name(node, lineage, profile)
        return f"{col} BETWEEN ?,?" if col else None
    if isinstance(node, exp.In):
        col = _first_column_name(node, lineage, profile)
        return f"{col} IN (?)" if col else None
    if isinstance(node, exp.Like):
        col = _first_column_name(node, lineage, profile)
        return f"{col} LIKE ?" if col else None
    if isinstance(node, exp.Is):
        col = _first_column_name(node, lineage, profile)
        return f"{col} IS NULL" if col else None
    if isinstance(node, exp.Not):
        inner = _predicate_skeleton(node.this, lineage, profile)
        return f"NOT({inner})" if inner else None
    return None


def _resolved_column_name(
    col: exp.Column,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
) -> str:
    """Lineage-aware token; falls back to table.col or bare name."""
    raw = _qualified_column_name(col)
    if lineage is None or not col.name:
        return raw

    refs = []
    if col.table:
        refs.append(f"{col.table}.{col.name}")
    refs.append(col.name)

    resolved = None
    for ref in refs:
        cols = lineage.resolve(ref)
        if cols:
            resolved = cols[0]
            break

    if resolved is None:
        return _strip_non_physical_prefix(raw)

    if resolved.is_derived:
        token = "+".join(sorted(resolved.source_columns)) if resolved.source_columns else (resolved.fqn or raw)
        if resolved.is_aggregate:
            # An aggregated CTE column (e.g. SUM(x) AS s) must not register its AST under
            # the plain column token: that makes a later plain column render as an aggregate.
            return token
        if resolved.expression:
            profile.derived_expressions[token] = resolved.expression
        if resolved.expression_ast is not None:
            profile.expression_asts[token] = resolved.expression_ast
        return token

    if resolved.is_passthrough and resolved.fqn:
        # Reject CTE/subquery-qualified FQNs (no dotted physical source_table)
        if not resolved.source_table or "." not in resolved.source_table:
            return resolved.source_column or col.name

        def _norm_ident(s: str) -> str:
            return s.strip().lower()

        if _norm_ident(raw) != _norm_ident(resolved.fqn):
            if raw not in profile.derived_expressions:
                profile.derived_expressions[raw] = resolved.fqn
            elif profile.derived_expressions[raw] != resolved.fqn:
                logger.debug(
                    "derived_expressions: keep existing %s -> %s (not %s)",
                    raw,
                    profile.derived_expressions[raw],
                    resolved.fqn,
                )
        for ref in refs:
            if ref == raw:
                continue
            if _norm_ident(ref) == _norm_ident(resolved.fqn):
                continue
            if ref not in profile.derived_expressions:
                profile.derived_expressions[ref] = resolved.fqn
            elif profile.derived_expressions[ref] != resolved.fqn:
                logger.debug(
                    "derived_expressions: keep existing %s -> %s (not %s)",
                    ref,
                    profile.derived_expressions[ref],
                    resolved.fqn,
                )
        return resolved.fqn

    return _strip_non_physical_prefix(raw)


def _qualified_column_name(col: exp.Column) -> str:
    """Return table-qualified column name when the table qualifier is present."""
    table = col.table
    if table:
        return f"{table}.{col.name}"
    return col.name


def _strip_non_physical_prefix(name: str) -> str:
    """Strip single-dot alias prefixes (CTE/subquery aliases) from column names.

    Physical table columns have >= 2 dots (catalog.schema.table.col or schema.table.col).
    A single dot like ``alias.col`` indicates a CTE or subquery alias - return bare col.
    """
    if "." in name and name.count(".") == 1:
        return name.split(".", 1)[1]
    return name


def _first_column_name(
    node: exp.Expr,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
) -> Optional[str]:
    """Get the first column name from an expression (table-qualified when available)."""
    col = node.find(exp.Column)
    if col is None:
        return None
    return _resolved_column_name(col, lineage, profile)


# ---------------------------------------------------------------------------
# Complexity scoring
# ---------------------------------------------------------------------------


def _compute_complexity(ast: exp.Expr, profile: SPJGProfile):
    """Heuristic complexity score based on structural indicators."""
    score = 1.0
    score += len(list(ast.find_all(exp.Join))) * 2.5
    score += len(list(ast.find_all(exp.AggFunc))) * 1.5
    score += len(list(ast.find_all(exp.Window))) * 3.0
    score += len(list(ast.find_all(exp.Subquery))) * 2.0
    score += len(list(ast.find_all(exp.Group))) * 2.0
    score += len(list(ast.find_all(exp.Having))) * 1.5

    if list(ast.find_all(exp.Union)):
        score += 2.0
    if list(ast.find_all(exp.With)):
        score += 1.5

    case_count = len(list(ast.find_all(exp.Case)))
    if case_count >= 2:
        score += case_count * 0.5

    profile.complexity_score = score


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _expr_skeleton(node: exp.Expr) -> str:
    """Token for a GROUP BY expression with no keyed token: ``EXPR(class)`` (kept downstream)."""
    if isinstance(node, exp.Column):
        return node.name
    return expression_skeleton_token(type(node).__name__.upper())


# ---------------------------------------------------------------------------
# Regex fallback
# ---------------------------------------------------------------------------


def _extract_regex_features(parsed: ParsedQuery, profile: SPJGProfile):
    """Best-effort feature extraction when no AST is available."""
    import re

    sql_upper = parsed.original_sql.upper()

    for table in parsed.tables:
        profile.features.append(SPJGFeature("J", f"J:table({table})"))

    group_match = re.search(r"GROUP\s+BY\s+(.+?)(?:HAVING|ORDER|LIMIT|$)", sql_upper)
    if group_match:
        dims = [d.strip().split(".")[-1] for d in group_match.group(1).split(",")]
        for dim in sorted(dims):
            profile.features.append(SPJGFeature("G", f"G:dim({dim})"))

    agg_pattern = re.compile(r"\b(COUNT|SUM|AVG|MIN|MAX)\s*\(([^)]*)\)", re.IGNORECASE)
    for func, arg in agg_pattern.findall(sql_upper):
        col = arg.strip().split(".")[-1] if arg.strip() else "*"
        profile.features.append(SPJGFeature("A", f"A:func({func},{col})"))

    score = 1.0
    score += sql_upper.count(" JOIN ") * 2.5
    score += 2.0 if "GROUP BY" in sql_upper else 0
    score += 3.0 if "OVER(" in sql_upper else 0
    score += 2.0 if sql_upper.count("SELECT") > 1 else 0
    profile.complexity_score = score


# ---------------------------------------------------------------------------
# Public helper: canonical tokens of an example query's outer SELECT
# ---------------------------------------------------------------------------


def _composed_mining_entry(
    inner: exp.Expr,
    alias: str,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
    ctx: _ExtractionContext,
) -> Dict[str, Optional[str]]:
    snippet = inner.sql(dialect=_DIALECT)[:300]
    try:
        token, components, _entry = _composed_measure_from_projection(inner, alias, lineage, profile, ctx)
    except _SkipMeasure as skip:
        return {"expr": snippet, "token": None, "feature": None, "reason": skip.reason}
    return {
        "expr": snippet,
        "token": token,
        "feature": composed_feature(token, components),
        "reason": None,
    }


def _aggregate_mining_entry(
    agg_node: exp.AggFunc,
    lineage: Optional[ColumnLineageGraph],
    profile: SPJGProfile,
    ctx: _ExtractionContext,
) -> Dict[str, Optional[str]]:
    snippet = agg_node.sql(dialect=_DIALECT)[:300]
    try:
        measure = _aggregate_measure(agg_node, lineage, profile, ctx)
    except _SkipMeasure as skip:
        return {"expr": snippet, "token": None, "feature": None, "reason": skip.reason}
    return {
        "expr": snippet,
        "token": measure.token,
        "feature": f"A:func({measure.func},{measure.token})",
        "reason": None,
    }


def outer_query_mining_tokens(
    parsed: ParsedQuery,
    catalog_columns: Optional[Mapping[str, Set[str]]] = None,
) -> Dict[str, List[Dict[str, Optional[str]]]]:
    """Canonical mining tokens for the outer SELECT(s) of a parsed query.

    Uses the same functions as ``extract_spjg``, so a query rewriter can map an example
    query's GROUP BY expressions and aggregate projections to metric-view field tokens.

    Returns::

        {
          "dimensions": [{"expr", "token", "feature"}, ...],   # G:dim(token)
          "measures":   [{"expr", "token", "feature", "reason"}, ...],  # A:func(FUNC,token)
          "having_measures": [{"expr", "token", "feature", "reason"}, ...],  # A:func(FUNC,token)
        }

    A projection with two or more aggregates is one composed measure (``C:compose(...)``,
    token ``compose#hash``) instead of one entry per aggregate.
    ``having_measures`` has one entry per aggregate of the HAVING clause, in ``find_all`` order.
    A measure that cannot be mined has ``feature``/``token`` None and a ``reason``.
    """
    result: Dict[str, List[Dict[str, Optional[str]]]] = {"dimensions": [], "measures": [], "having_measures": []}
    ast = parsed.ast

    def _canonical(token: str) -> str:
        # Same normalization pattern_merger applies at merge time (quotes, whitespace).
        return re.sub(r"\s+", "", str(token or "").replace("`", "").replace('"', ""))

    if ast is None:
        return result

    lineage = parsed.lineage_graph
    profile = SPJGProfile(parsed_query=parsed)
    ctx = _context_for(ast, lineage, catalog_columns)

    for sel in _outer_query_selects(ast):
        grp = sel.args.get("group")
        if isinstance(grp, exp.Group):
            if grp.args.get("all") and not grp.expressions:
                for token in _group_by_all_dims(sel, profile, lineage, ctx):
                    token = _canonical(token)
                    result["dimensions"].append(
                        {"expr": None, "token": token, "feature": f"G:dim({token})", "reason": None}
                    )
            for expr in grp.expressions:
                if isinstance(expr, exp.Column):
                    token = _canonical(_resolved_column_name(expr, lineage, profile))
                else:
                    token, _ast = _expression_dimension(expr, sel, ctx)
                result["dimensions"].append(
                    {
                        "expr": expr.sql(dialect=_DIALECT),
                        "token": token,
                        "feature": f"G:dim({token})",
                        "reason": None,
                    }
                )

        for projection, inner, alias in _composed_projection_pairs(sel):
            if inner is not None and len(top_level_aggregates(inner)) >= 2:
                result["measures"].append(_composed_mining_entry(inner, alias, lineage, profile, ctx))
                continue
            for agg_node in projection.find_all(exp.AggFunc):
                result["measures"].append(_aggregate_mining_entry(agg_node, lineage, profile, ctx))

        having = sel.args.get("having")
        if isinstance(having, exp.Having):
            for agg_node in having.this.find_all(exp.AggFunc):
                result["having_measures"].append(_aggregate_mining_entry(agg_node, lineage, profile, ctx))
    return result
