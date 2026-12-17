"""Rewrite an example query onto a metric view with MEASURE().

Shape of the output for an example such as
``SELECT region, SUM(amount) AS total FROM sales.orders WHERE year = 2025 GROUP BY region``::

    SELECT region, MEASURE(total_amount) AS total FROM cat.sch.mv WHERE year = 2025 GROUP BY ALL

The rewriter works on the sqlglot AST only and never concatenates identifiers into text.
Dimensions and measures are resolved through the field map (see src/field_map.py), using
the same mining tokens as extraction (outer_query_mining_tokens). Literals are kept as they
are, so the rewritten query and the original compare on the same filter.

Steps, in order:
- the query is normalized (src/query_normalize.py): columns are qualified with the catalog, safe CTEs and derived
  tables are merged (their filters are lifted), GROUP BY ALL is made explicit. A CTE or derived table that is still
  a source is refused with the reason;
- with a view scope (src/field_map.build_view_scope), every table and join key of the query must exist in the view,
  or the query is NOT_COVERED. Without one (no stored scope) the scope is not checked, and the result says so;
- ORDER BY, LIMIT and OFFSET stay in the rewritten snippet. Validation compares full result sets, so it strips them
  from both sides (validation_engine), and the note in the result explains top-N ties.

Outcomes are explicit: REWRITTEN with SQL, ORIGINAL_FAN_OUT with SQL and an explanation (the original query itself
counts rows twice, so it is not compared), or NOT_COVERED with the first reason found.
"""

from __future__ import annotations

import re
from collections import Counter
from typing import Any, Dict, List, Mapping, Optional, Tuple, cast

from sqlglot import exp, parse_one

from .ast_parser import parse_query
from .failure_reasons import PARSE_FAILED, failure_reason
from .query_normalize import (
    and_conjuncts,
    nested_source_reason,
    normalize_example,
    physical_table_name,
    unmerged_source_reason,
)
from .spjg_extractor import expression_dimension_mining, outer_query_mining_tokens, top_level_aggregates
from .sql_masking import mask_sql

REWRITTEN = "REWRITTEN"
NOT_COVERED = "NOT_COVERED"
ORIGINAL_FAN_OUT = "ORIGINAL_FAN_OUT"
_DIALECT = "databricks"
ONE_TO_MANY = "one_to_many"

SCOPE_NOT_CHECKED = "scope not checked: this metric view has no stored view scope"
TOP_N_NOTE = (
    "ORDER BY and LIMIT are kept in the snippet. Validation compares the full result sets without them; the "
    "top rows agree except for ties at the cut-off."
)
_GROUPING_EXTENSIONS = (
    ("rollup", exp.Rollup, "ROLLUP"),
    ("cube", exp.Cube, "CUBE"),
    ("grouping_sets", exp.GroupingSets, "GROUPING SETS"),
)
_FAN_OUT_VERBS = {exp.Sum: "sums", exp.Avg: "averages", exp.Count: "counts"}


def _not_covered(reason: str) -> Dict[str, Any]:
    return {"outcome": NOT_COVERED, "reason": reason, "sql": None, "dimensions": [], "measures": []}


# Keyed tokens (a derived "#" token or compose#) are HMACs under the measure token key. A miss usually means the
# discovery job and the app hold different keys. The text stays generic: it never echoes the token or the key.
_KEYED_TOKEN_MISS = "measure token not found (if discovery and the app use different token keys, re-run discovery)"


def _measure_miss_reason(key: str, prefix: str) -> str:
    if "#" in key:
        return _KEYED_TOKEN_MISS
    return f"{prefix}: {mask_sql(key)}"


def _column_candidates(col: exp.Column) -> List[str]:
    """Tokens a WHERE column may carry in the field map: qualified text first, then bare name."""
    bare = col.name
    qualified = ".".join(part for part in (col.table, bare) if part)
    out = []
    for cand in (qualified, bare):
        if cand and cand not in out:
            out.append(cand)
    return out


def _plain_column_expr(expr: Any, column_name: str) -> bool:
    """True when a dimension expression is just the column (any qualifier, quoting or case).

    A filter column may only be mapped onto such a dimension: mapping ``o_orderdate`` onto a
    ``DATE_TRUNC('MONTH', o_orderdate)`` dimension would change which rows the filter keeps.
    """
    try:
        node = parse_one(str(expr or ""), read=_DIALECT)
    except Exception:  # noqa: BLE001 - unparseable expressions are treated as not plain
        return False
    return isinstance(node, exp.Column) and node.name.lower() == column_name.lower()


def _filter_dimension(field_map: Mapping[str, Mapping[str, Any]], col: exp.Column) -> Optional[str]:
    """Name of the plain-column dimension a column maps onto, or None."""
    for cand in _column_candidates(col):
        entry = field_map.get(cand)
        if entry and entry.get("kind") == "dimension" and _plain_column_expr(entry.get("expr"), col.name):
            return entry["name"]
    return None


_GENERATED_ALIAS_RE = re.compile(r"^_col_\d+$")


def _user_alias(projection: exp.Expr) -> str:
    """The output alias the user wrote. qualify gives an unaliased projection a generated ``_col_N`` alias."""
    alias = projection.alias if isinstance(projection, exp.Alias) else ""
    return "" if _GENERATED_ALIAS_RE.match(alias) else alias


def _outer_select(ast: Optional[exp.Expr]) -> Optional[exp.Select]:
    node = ast.this if isinstance(ast, exp.With) else ast
    return node if isinstance(node, exp.Select) else None


def _sources(select: exp.Select) -> Tuple[Optional[List[Tuple[str, str]]], Optional[str]]:
    """(alias, physical table) of each FROM and JOIN source, or (None, reason) when a source is not a named table."""
    from_node = select.args.get("from_") or select.args.get("from")
    nodes = [from_node.this] if isinstance(from_node, exp.From) else []
    nodes += [join.this for join in (select.args.get("joins") or [])]
    out: List[Tuple[str, str]] = []
    for node in nodes:
        if not isinstance(node, exp.Table) or not isinstance(node.this, exp.Identifier):
            return None, "FROM and JOIN sources must be named tables"
        out.append((str(node.alias or node.name or "").lower(), physical_table_name(node)))
    return out, None


def _alias_map(sources: List[Tuple[str, str]]) -> Dict[str, str]:
    return {alias: table for alias, table in sources if alias}


def _example_edges(select: exp.Select, aliases: Mapping[str, str]) -> Tuple[Optional[List[frozenset]], Optional[str]]:
    """Join keys of the query: one frozenset of two (table, column) pairs per equality in each ON clause."""
    edges: List[frozenset] = []
    for join in select.args.get("joins") or []:
        if join.args.get("using"):
            return None, "join USING is not rewritten"
        on = join.args.get("on")
        if on is None:
            return None, "join without an ON key is not rewritten"
        for conjunct in and_conjuncts(on):
            if not (
                isinstance(conjunct, exp.EQ)
                and isinstance(conjunct.this, exp.Column)
                and isinstance(conjunct.expression, exp.Column)
            ):
                return None, "join condition is not a plain key equality"
            sides = []
            for col in (conjunct.this, conjunct.expression):
                table = aliases.get(str(col.table or "").lower())
                if not table:
                    return None, "join key column could not be resolved to a table"
                sides.append((table, col.name.lower()))
            if sides[0][0] == sides[1][0]:
                return None, "join condition compares a table with itself"
            edges.append(frozenset(sides))
    return edges, None


def _view_tables(view_scope: Mapping[str, Any]) -> List[str]:
    return [view_scope.get("source")] + [join.get("table") for join in view_scope.get("joins") or []]


def _view_edges(view_scope: Mapping[str, Any]) -> Dict[frozenset, str]:
    """Every view join key -> the table on its ONE side (the table whose rows the other side repeats or not).

    A ``one_to_many`` join's joined table is the many side, so its other side is the one side. Any other join is a
    lookup: the joined table is the one side. Joins with a complex ON clause contribute no keys: no example query
    can match them.
    """
    out: Dict[frozenset, str] = {}
    for join in view_scope.get("joins") or []:
        if join.get("complex"):
            continue
        child = join.get("table")
        for t_a, c_a, t_b, c_b in join.get("on") or []:
            if str(join.get("cardinality") or "").lower() == ONE_TO_MANY:
                one = t_a if t_a != child else t_b
            else:
                one = child
            out[frozenset({(t_a, c_a), (t_b, c_b)})] = one
    return out


def _pretty_edge(edge: frozenset) -> str:
    sides = sorted(f"{table.split('.')[-1]}.{column}" for table, column in edge)
    return " = ".join(sides)


def scope_reason(select: exp.Select, view_scope: Mapping[str, Any]) -> Optional[str]:
    """Reason when the query reads a table or joins on a key that the metric view does not have, else None."""
    sources, reason = _sources(select)
    if reason:
        return reason
    missing = sorted(
        (Counter(t for _, t in cast(List[Tuple[str, str]], sources)) - Counter(_view_tables(view_scope))).keys()
    )
    if missing:
        return f"query reads tables or joins the metric view does not have: {', '.join(missing)}"
    edges, reason = _example_edges(select, _alias_map(cast(List[Tuple[str, str]], sources)))
    if reason:
        return reason
    view_keys = _view_edges(view_scope)
    for edge in edges or []:
        if edge not in view_keys:
            return f"query reads tables or joins the metric view does not have: join key {_pretty_edge(edge)}"
    return None


def _grouping_extension(group: exp.Group) -> Optional[str]:
    for key, _cls, label in _GROUPING_EXTENSIONS:
        if group.args.get(key):
            return label
    for expr in group.expressions:
        for _key, cls, label in _GROUPING_EXTENSIONS:
            if isinstance(expr, cls) or expr.find(cls) is not None:
                return label
    return None


def _original_fan_out(
    select: exp.Select,
    view_scope: Mapping[str, Any],
    measure_projections: List[Tuple[exp.Expr, Optional[Mapping[str, Any]]]],
) -> Optional[str]:
    """Explanation when the ORIGINAL query counts the rows of one table once per row of a table it joins.

    An additive aggregate (SUM, AVG, COUNT of columns, not DISTINCT) on table T double counts when a join in the
    query makes T the one side of its key and the other table the many side: T's rows then repeat. The sides come
    from the view's join cardinalities, so the view and the original are judged on the same keys.
    """
    sources, reason = _sources(select)
    if reason:
        return None
    aliases = _alias_map(cast(List[Tuple[str, str]], sources))
    edges, reason = _example_edges(select, aliases)
    if reason or not edges:
        return None
    one_side = _view_edges(view_scope)
    for projection, entry in measure_projections:
        for agg in top_level_aggregates(projection):
            verb = next((text for cls, text in _FAN_OUT_VERBS.items() if isinstance(agg, cls)), None)
            if verb is None or isinstance(agg, exp.Count) and isinstance(agg.this, exp.Star):
                continue
            arg = agg.this
            if arg is None or isinstance(arg, exp.Distinct) or agg.find(exp.Distinct) is not None:
                continue
            cols = list(arg.find_all(exp.Column))
            owners = {aliases.get(str(col.table or "").lower()) for col in cols}
            if not cols or len(owners) != 1 or None in owners:
                continue
            owner = cast(str, owners.pop())
            field_owner = str((entry or {}).get("owner_table") or "")
            if field_owner and field_owner != "mixed" and field_owner != owner:
                continue
            for edge in edges:
                if one_side.get(edge) != owner:
                    continue
                other = next(table for table, _col in edge if table != owner)
                what = (
                    f"{owner.split('.')[-1]}.{cols[0].name.lower()}"
                    if isinstance(arg, exp.Column)
                    else mask_sql(agg.sql(dialect=_DIALECT))
                )
                short_owner, short_other = owner.split(".")[-1], other.split(".")[-1]
                return (
                    f"The original query {verb} {what} once per {short_other} row, so it counts each "
                    f"{short_owner} row several times; the metric view counts each {short_owner} row once."
                )
    return None


def _null_default_aggregate(inner: exp.Expr) -> Optional[exp.AggFunc]:
    """The aggregate of ``COALESCE(<aggregate>, <literal>)``, or None.

    The default only replaces the NULL of the aggregate, and MEASURE() is NULL in the same cases as the aggregate it
    stands for, so the rewrite keeps the COALESCE around the MEASURE() reference.
    """
    if (
        isinstance(inner, exp.Coalesce)
        and isinstance(inner.this, exp.AggFunc)
        and len(inner.expressions) == 1
        and isinstance(inner.expressions[0], exp.Literal)
    ):
        return inner.this
    return None


def _order_items(
    order: exp.Order,
    projections: List[exp.Expr],
    projected_by_sql: Mapping[str, str],
    dim_name_by_sql: Mapping[str, str],
    field_map: Mapping[str, Mapping[str, Any]],
    dim_names: set,
    generated_inner: Mapping[str, exp.Expr],
) -> Tuple[Optional[List[exp.Expr]], Optional[str]]:
    """ORDER BY of the rewritten query: ordinals and output aliases stay, aggregates and dimensions map to names."""
    output_names = {str(projection.alias_or_name).lower() for projection in projections}
    items: List[exp.Expr] = []
    for ordered in order.expressions:
        node = ordered.this
        if isinstance(node, exp.Column) and not node.table and node.name.lower() in generated_inner:
            # qualify turned ORDER BY <aggregate> into the generated alias of its projection: read the expression back.
            node = generated_inner[node.name.lower()].copy()
        if isinstance(node, exp.Literal) and node.is_int:
            mapped: exp.Expr = node.copy()
        elif isinstance(node, exp.Column) and not node.table and node.name.lower() in output_names:
            mapped = exp.column(node.name)
        else:
            sql_key = node.sql(dialect=_DIALECT)
            if sql_key in projected_by_sql:
                mapped = exp.column(projected_by_sql[sql_key])
            elif node.find(exp.AggFunc) is not None:
                return None, "ORDER BY on an aggregate that is not projected"
            elif node.find(exp.Window) is not None:
                return None, "window function in ORDER BY is not rewritten"
            elif sql_key in dim_name_by_sql:
                mapped = exp.column(dim_name_by_sql[sql_key])
            elif isinstance(node, exp.Column) and _filter_dimension(field_map, node) in dim_names:
                mapped = exp.column(cast(str, _filter_dimension(field_map, node)))
            else:
                return None, "ORDER BY expression is not rewritten"
        item = ordered.copy()
        item.set("this", mapped)
        items.append(item)
    return items, None


def _measure_ref(name: str) -> exp.Expr:
    return exp.Anonymous(this="MEASURE", expressions=[exp.to_identifier(name)])


def _having_condition(
    outer: exp.Select,
    having_mined: List[Mapping[str, Any]],
    measure_by_sql: Mapping[str, Tuple[str, Mapping[str, Any]]],
    dim_name_by_sql: Mapping[str, str],
    field_map: Mapping[str, Mapping[str, Any]],
    dim_names: set,
) -> Tuple[Optional[exp.Expr], List[Tuple[exp.Expr, Optional[Mapping[str, Any]]]], Optional[str]]:
    """HAVING of the rewritten query, the aggregates it reads (for the fan-out check), and a refusal reason.

    Each aggregate reads its measure with MEASURE(), never through an output alias that could also name a measure
    of the view. A projected aggregate or composed expression reads the measure of its projection; any other
    aggregate is looked up through its mining token, so HAVING can filter on a measure the query does not return.
    A grouped expression maps to its dimension name.
    """
    having = outer.args.get("having")
    if not isinstance(having, exp.Having):
        return None, [], None
    cond = having.this
    if cond.find(exp.Subquery, exp.Select) is not None:
        return None, [], "subquery in HAVING is not rewritten"
    if cond.find(exp.Window) is not None:
        return None, [], "window function in HAVING is not rewritten"
    aggs = list(cond.find_all(exp.AggFunc))
    if len(aggs) != len(having_mined):
        return None, [], "HAVING aggregates could not all be mined"
    mined_by_sql = {agg.sql(dialect=_DIALECT): mined for agg, mined in zip(aggs, having_mined)}
    used: List[Tuple[exp.Expr, Optional[Mapping[str, Any]]]] = []
    refusals: List[str] = []

    def _map_having(node: exp.Expr) -> exp.Expr:
        # A mapped node is not entered, so the columns inside a mapped aggregate stay out of the dimension check.
        if isinstance(node, (exp.Literal, exp.Boolean, exp.Null)):
            return node
        sql_key = node.sql(dialect=_DIALECT)
        if sql_key in measure_by_sql:
            name, entry = measure_by_sql[sql_key]
            used.append((node, entry))
            return _measure_ref(name)
        if isinstance(node, exp.AggFunc):
            mined = mined_by_sql.get(sql_key) or {}
            feature = str(mined.get("feature") or "")
            key = feature[len("A:func(") : -1] if feature.startswith("A:func(") else ""
            found = field_map.get(key)
            if not found or found.get("kind") != "measure":
                prefix = "HAVING aggregate not in the metric view"
                refusals.append(
                    _measure_miss_reason(key, prefix)
                    if key
                    else f"{prefix}: {mined.get('reason') or 'unsupported aggregate'}"
                )
                return node
            used.append((node, found))
            return _measure_ref(found["name"])
        if sql_key in dim_name_by_sql:
            return exp.column(dim_name_by_sql[sql_key])
        if isinstance(node, exp.Column):
            dim_name = _filter_dimension(field_map, node)
            if dim_name in dim_names:
                return exp.column(cast(str, dim_name))
            refusals.append("HAVING column is not a dimension of the query")
        return node

    mapped = cond.copy().transform(_map_having)
    if refusals:
        return None, [], refusals[0]
    return mapped, used, None


def rewrite_example(
    sql: str,
    mv_name: str,
    field_map: Mapping[str, Mapping[str, Any]],
    catalog_columns: Optional[Mapping[str, set]] = None,
    view_scope: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """REWRITTEN or ORIGINAL_FAN_OUT with the MEASURE() query, or NOT_COVERED with a reason.

    ``view_scope`` (src/field_map.build_view_scope) enables the table and join check and the fan-out check.
    Without it the result carries ``scope_reason`` (scope not checked) instead of refusing the query.
    """
    try:
        parsed = parse_query(sql)
    except Exception as exc:  # noqa: BLE001 - reported as an outcome, not raised
        return _not_covered(failure_reason(PARSE_FAILED, exc, context="rewrite"))
    ast = parsed.ast
    if ast is None:
        return _not_covered("SQL does not parse")
    if isinstance(ast, (exp.Union, exp.Intersect, exp.Except)):
        return _not_covered("UNION/INTERSECT/EXCEPT is not rewritten")
    if _outer_select(ast) is None:
        return _not_covered("not a single SELECT statement")
    reason = nested_source_reason(ast, catalog_columns)
    if reason:
        return _not_covered(reason)
    normalized, reason = normalize_example(ast, catalog_columns)
    if reason:
        return _not_covered(reason)
    if not isinstance(normalized, exp.Select):
        return _not_covered("UNION/INTERSECT/EXCEPT is not rewritten")
    reason = unmerged_source_reason(normalized)
    if reason:
        return _not_covered(reason)
    # Mining runs on the normalized text, so the rewriter maps the query it checks.
    parsed = parse_query(normalized.sql(dialect=_DIALECT))
    outer = _outer_select(parsed.ast)
    if outer is None:
        return _not_covered("not a single SELECT statement")

    if outer.args.get("distinct"):
        return _not_covered("SELECT DISTINCT is not rewritten")
    if outer.args.get("qualify"):
        return _not_covered("QUALIFY is not rewritten")
    group = outer.args.get("group")
    if group is None and not any(projection.find(exp.AggFunc) is not None for projection in outer.expressions):
        return _not_covered("no GROUP BY: the query is not a grouped rollup")
    # Without a GROUP BY the query is a global aggregate (one row, as a KPI tile). Plain projections are refused below.
    if group is not None:
        extension = _grouping_extension(group)
        if extension:
            return _not_covered(f"{extension} is not rewritten: the metric view has one grouping level")
        if group.args.get("all") and not group.expressions:
            return _not_covered("GROUP BY ALL has no grouping expression to rewrite")

    scope_checked = bool(view_scope)
    if scope_checked:
        reason = scope_reason(outer, cast("Mapping[str, Any]", view_scope))
        if reason:
            return _not_covered(reason)

    mining = outer_query_mining_tokens(parsed, catalog_columns)
    group_exprs = list(group.expressions) if group is not None else []
    if len(mining["dimensions"]) != len(group_exprs):
        return _not_covered("GROUP BY expressions could not all be mined")

    dim_names: List[str] = []
    dim_name_by_sql: Dict[str, str] = {}
    for expr, mined in zip(group_exprs, mining["dimensions"]):
        token = mined.get("token")
        entry = field_map.get(token) if token else None
        if not entry or entry.get("kind") != "dimension":
            return _not_covered(
                f"GROUP BY dimension not in the metric view: {token or mask_sql(expr.sql(dialect=_DIALECT))}"
            )
        dim_names.append(entry["name"])
        dim_name_by_sql[expr.sql(dialect=_DIALECT)] = entry["name"]

    measure_mined = list(mining["measures"])
    measure_idx = 0
    projections: List[exp.Expr] = []
    projected_dims: set = set()
    measure_names: List[str] = []
    projected_by_sql: Dict[str, str] = {}
    measure_by_sql: Dict[str, Tuple[str, Mapping[str, Any]]] = {}
    measure_projections: List[Tuple[exp.Expr, Optional[Mapping[str, Any]]]] = []
    generated_inner: Dict[str, exp.Expr] = {}
    for projection in outer.expressions:
        if isinstance(projection, exp.Alias) and _GENERATED_ALIAS_RE.match(projection.alias or ""):
            generated_inner[projection.alias.lower()] = projection.this
        alias = _user_alias(projection)
        inner = projection.this if isinstance(projection, exp.Alias) else projection
        aggs = list(inner.find_all(exp.AggFunc))
        if aggs:
            if inner.find(exp.Window) is not None:
                return _not_covered("window function in the projection is not rewritten")
            if len(top_level_aggregates(inner)) >= 2:
                # A ratio over aggregates is one composed measure (mined as one entry).
                if measure_idx >= len(measure_mined):
                    return _not_covered("composed projection could not be mined")
                mined = measure_mined[measure_idx]
                measure_idx += 1
                if mined.get("token") is None:
                    return _not_covered(
                        f"composed measure not in the metric view: {mined.get('reason') or 'unsupported expression'}"
                    )
                key = str(mined["token"])
                entry = field_map.get(key)
                if not entry or entry.get("kind") != "measure":
                    return _not_covered(_measure_miss_reason(key, "composed measure not in the metric view"))
                name = entry["name"]
                measure_names.append(name)
                measure_node: exp.Expr = exp.Anonymous(this="MEASURE", expressions=[exp.to_identifier(name)])
                projections.append(exp.alias_(measure_node, alias or name))
                projected_by_sql[inner.sql(dialect=_DIALECT)] = alias or name
                measure_by_sql[inner.sql(dialect=_DIALECT)] = (name, entry)
                measure_projections.append((inner, entry))
                continue
            defaulted = _null_default_aggregate(inner)
            if not (isinstance(inner, exp.AggFunc) or defaulted is not None) or len(aggs) != 1:
                return _not_covered("projection mixes an aggregate with other expressions")
            if measure_idx >= len(measure_mined):
                return _not_covered("aggregate projection could not be mined")
            mined = measure_mined[measure_idx]
            measure_idx += 1
            if mined.get("token") is None:
                return _not_covered(f"measure not in the metric view: {mined.get('reason') or 'unsupported aggregate'}")
            feature = str(mined.get("feature") or "")
            key = feature[len("A:func(") : -1] if feature.startswith("A:func(") else ""
            entry = field_map.get(key)
            if not entry or entry.get("kind") != "measure":
                return _not_covered(
                    _measure_miss_reason(key or str(mined.get("expr") or ""), "measure not in the metric view")
                )
            name = entry["name"]
            measure_names.append(name)
            measure_node = exp.Anonymous(this="MEASURE", expressions=[exp.to_identifier(name)])
            if defaulted is not None:
                measure_node = exp.Coalesce(this=measure_node, expressions=[inner.expressions[0].copy()])
            projections.append(exp.alias_(measure_node, alias or name))
            projected_by_sql[inner.sql(dialect=_DIALECT)] = alias or name
            measure_by_sql[(defaulted or inner).sql(dialect=_DIALECT)] = (name, entry)
            measure_projections.append((inner, entry))
            continue

        sql_key = inner.sql(dialect=_DIALECT)
        if sql_key not in dim_name_by_sql:
            # The expression itself is left out: it is the user's SQL and can carry literal values.
            return _not_covered("projection is not a GROUP BY expression")
        name = dim_name_by_sql[sql_key]
        projected_dims.add(name)
        projections.append(exp.alias_(exp.column(name), alias) if alias and alias != name else exp.column(name))

    if not projections:
        return _not_covered("no projections to rewrite")

    where_expr = None
    where = outer.args.get("where")
    if where is not None:
        cond = where.this
        if cond.find(exp.AggFunc) is not None:
            return _not_covered("aggregate in WHERE is not rewritten")
        if cond.find(exp.Subquery, exp.Select) is not None:
            return _not_covered("subquery in WHERE is not rewritten")
        dim_names_set = {entry["name"] for entry in field_map.values() if entry.get("kind") == "dimension"}
        exposed_refusals: List[str] = []

        def _map_filter(node: exp.Expr) -> exp.Expr:
            # A sub-expression equal to an expression dimension (date_trunc(...)) maps to it as a whole; the
            # traversal does not enter a mapped node. A column maps only to a plain-column dimension.
            if isinstance(node, exp.Column):
                name = _filter_dimension(field_map, node)
                if name in dim_names_set:
                    return exp.column(cast(str, name))
                exposed_refusals.append(node.sql(dialect=_DIALECT))
                return node
            if not isinstance(node, (exp.Literal, exp.Boolean, exp.Paren)):
                token = expression_dimension_mining(parsed, outer, node, catalog_columns)
                entry = field_map.get(token) if token else None
                if entry and entry.get("kind") == "dimension" and entry.get("name") in dim_names_set:
                    return exp.column(entry["name"])
            return node

        where_expr = cond.copy().transform(_map_filter)
        if exposed_refusals:
            return _not_covered(f"filter column not exposed as a plain dimension: {exposed_refusals[0]}")

    having_expr, having_measures, reason = _having_condition(
        outer, list(mining["having_measures"]), measure_by_sql, dim_name_by_sql, field_map, set(dim_names)
    )
    if reason:
        return _not_covered(reason)

    order_items: Optional[List[exp.Expr]] = None
    order = outer.args.get("order")
    if isinstance(order, exp.Order) and order.expressions:
        order_items, reason = _order_items(
            order,
            projections,
            projected_by_sql,
            dim_name_by_sql,
            field_map,
            set(dim_names),
            generated_inner,
        )
        if reason:
            return _not_covered(reason)

    select = exp.Select(expressions=projections).from_(exp.to_table(mv_name))
    if where_expr is not None:
        select.set("where", exp.Where(this=where_expr))
    if group is None:
        pass  # global aggregate: no grouping in the rewrite either
    elif set(dim_names) <= projected_dims:
        select.set("group", exp.Group(all=True))
    else:
        # A grouping column that is not projected would change the row count under GROUP BY ALL.
        select.set("group", exp.Group(expressions=[exp.column(n) for n in dict.fromkeys(dim_names)]))
    if having_expr is not None:
        select.set("having", exp.Having(this=having_expr))
    if order_items:
        select.set("order", exp.Order(expressions=order_items))
    for key in ("limit", "offset"):
        node = outer.args.get(key)
        if node is not None:
            select.set(key, node.copy())
    has_top_n = bool(order_items) or outer.args.get("limit") is not None or outer.args.get("offset") is not None

    fan_out = (
        _original_fan_out(outer, cast("Mapping[str, Any]", view_scope), measure_projections + having_measures)
        if scope_checked
        else None
    )
    return {
        "outcome": ORIGINAL_FAN_OUT if fan_out else REWRITTEN,
        "reason": fan_out,
        "sql": select.sql(dialect=_DIALECT),
        "dimensions": list(dict.fromkeys(dim_names)),
        "measures": measure_names,
        "scope_checked": scope_checked,
        "scope_reason": None if scope_checked else SCOPE_NOT_CHECKED,
        "note": TOP_N_NOTE if has_top_n else None,
    }


def strip_order_and_limit(sql: str) -> str:
    """Original query with ORDER BY and LIMIT removed (AST based; used for result comparison).

    Parsed with plain sqlglot, not parse_query, so identifiers and aliases are emitted as written.
    """
    ast = parse_one(sql, read=_DIALECT)
    if ast is None:
        return sql
    target = ast
    if isinstance(ast, exp.With):
        target = ast.this
    if isinstance(target, exp.Query):
        for key in ("order", "limit", "offset"):
            target.set(key, None)
    return ast.sql(dialect=_DIALECT)
