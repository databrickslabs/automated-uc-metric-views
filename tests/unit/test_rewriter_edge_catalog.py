"""Edge catalog for the query rewriter: one row per query shape, plus metamorphic variants.

Each row is (name, SQL, expectation). The expectation is ``("REWRITTEN", exact SQL)``, ``("NOT_COVERED", reason
substring)`` or ``("ORIGINAL_FAN_OUT", reason substring)``. The fixtures model a metric view over ``orders`` with a
``customer`` lookup and a ``lineitem`` one_to_many join, the same scope that build_view_scope gives for that YAML.
"""

from __future__ import annotations

import pytest
from sqlglot import exp, parse_one

from src.ast_parser import parse_query
from src.field_map import build_view_scope
from src.measure_tokens import set_measure_token_key
from src.mv_query_rewriter import NOT_COVERED, ORIGINAL_FAN_OUT, REWRITTEN, rewrite_example, strip_order_and_limit
from src.query_normalize import and_conjuncts
from src.spjg_extractor import outer_query_mining_tokens

set_measure_token_key("edge-catalog-test-key-0123456789")

ORDERS = "main.sales.orders"
CUSTOMER = "main.sales.customer"
LINEITEM = "main.sales.lineitem"
MV = "main.metric_views.sales_mv"

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region", "owner_table": ORDERS, "grain": "source"},
    "o_orderstatus": {
        "kind": "dimension",
        "name": "order_status",
        "expr": "o_orderstatus",
        "owner_table": ORDERS,
        "grain": "source",
    },
    "o_orderdate": {
        "kind": "dimension",
        "name": "order_date",
        "expr": "o_orderdate",
        "owner_table": ORDERS,
        "grain": "source",
    },
    "c_mktsegment": {
        "kind": "dimension",
        "name": "market_segment",
        "expr": "customer.c_mktsegment",
        "owner_table": CUSTOMER,
        "grain": "orders.customer",
    },
    "SUM,amount": {
        "kind": "measure",
        "name": "total_amount",
        "expr": "SUM(amount)",
        "owner_table": ORDERS,
        "grain": "source",
    },
    "SUM,o_totalprice": {
        "kind": "measure",
        "name": "total_price",
        "expr": "SUM(o_totalprice)",
        "owner_table": ORDERS,
        "grain": "source",
    },
    "SUM,l_extendedprice": {
        "kind": "measure",
        "name": "line_revenue",
        "expr": "SUM(l_extendedprice)",
        "owner_table": LINEITEM,
        "grain": "orders.lineitem",
    },
    "COUNT,*": {"kind": "measure", "name": "order_count", "expr": "COUNT(1)", "owner_table": ORDERS, "grain": "source"},
}

YAML = f"""
version: 1.1
source: {ORDERS}
joins:
  - name: customer
    source: {CUSTOMER}
    on: source.o_custkey = customer.c_custkey
  - name: lineitem
    source: {LINEITEM}
    cardinality: one_to_many
    on: source.o_orderkey = lineitem.l_orderkey
"""
SCOPE = build_view_scope(YAML)

CATALOG = {
    ORDERS: {"o_orderkey", "o_custkey", "o_totalprice", "o_orderdate", "o_orderstatus", "region", "amount"},
    CUSTOMER: {"c_custkey", "c_mktsegment"},
    LINEITEM: {"l_orderkey", "l_extendedprice"},
}

REWRITE_ROWS = [
    # CTEs and derived tables: merged when they are safe wrappers, refused otherwise
    (
        "cascaded_ctes_lift_the_filter",
        f"WITH a AS (SELECT region, amount, o_orderstatus FROM {ORDERS}), "
        f"b AS (SELECT region, amount, o_orderstatus FROM a WHERE o_orderstatus = 'O') "
        f"SELECT region, SUM(amount) AS total FROM b GROUP BY region",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} WHERE order_status = 'O' GROUP BY ALL"),
    ),
    (
        "powerbi_directquery_derived_table",
        f"SELECT c_mktsegment, SUM(o_totalprice) FROM (SELECT o.o_totalprice, c.c_mktsegment, o.o_orderdate "
        f"FROM {ORDERS} o LEFT JOIN {CUSTOMER} c ON o.o_custkey = c.c_custkey) t "
        f"WHERE o_orderdate >= DATE '2026-01-01' GROUP BY c_mktsegment",
        (
            REWRITTEN,
            f"SELECT market_segment AS c_mktsegment, MEASURE(total_price) AS total_price FROM {MV} "
            f"WHERE order_date >= CAST('2026-01-01' AS DATE) GROUP BY ALL",
        ),
    ),
    (
        "tableau_custom_sql_nested_select",
        f"SELECT t.region, SUM(t.amount) AS total FROM (SELECT region, amount FROM {ORDERS} "
        f"WHERE o_orderstatus = 'O') t GROUP BY t.region",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} WHERE order_status = 'O' GROUP BY ALL"),
    ),
    (
        "looker_cte_over_star",
        f"WITH orders AS (SELECT * FROM {ORDERS}) SELECT region, SUM(amount) AS total FROM orders GROUP BY region",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} GROUP BY ALL"),
    ),
    (
        "filtered_cte_carries_its_filter",
        f"WITH open_orders AS (SELECT region, amount FROM {ORDERS} WHERE o_orderstatus = 'O') "
        f"SELECT region, SUM(amount) AS total FROM open_orders GROUP BY region",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} WHERE order_status = 'O' GROUP BY ALL"),
    ),
    (
        "cte_joined_to_the_source",
        f"WITH c AS (SELECT c_custkey, c_mktsegment FROM {CUSTOMER}) "
        f"SELECT c.c_mktsegment, SUM(o.o_totalprice) AS t FROM {ORDERS} o JOIN c ON o.o_custkey = c.c_custkey "
        f"GROUP BY c.c_mktsegment",
        (REWRITTEN, f"SELECT market_segment AS c_mktsegment, MEASURE(total_price) AS t FROM {MV} GROUP BY ALL"),
    ),
    (
        "derived_aggregate_is_not_merged",
        f"SELECT region, t FROM (SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY region) x",
        (NOT_COVERED, "pre-aggregated CTE or derived table is not rewritten"),
    ),
    (
        "cte_aggregate_is_not_merged",
        f"WITH x AS (SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY region) SELECT region, t FROM x",
        (NOT_COVERED, "pre-aggregated CTE or derived table is not rewritten"),
    ),
    (
        "derived_table_with_limit",
        f"SELECT region, SUM(amount) AS t FROM (SELECT * FROM {ORDERS} LIMIT 10) x GROUP BY region",
        (NOT_COVERED, "derived table with LIMIT is not rewritten"),
    ),
    (
        "derived_window_is_refused_before_merge",
        f"SELECT region, SUM(amount) AS t FROM (SELECT region, amount, "
        f"ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount) AS rn FROM {ORDERS}) x GROUP BY region",
        (NOT_COVERED, "window function in a CTE or derived table is not rewritten"),
    ),
    (
        "derived_distinct",
        f"SELECT region, SUM(amount) AS t FROM (SELECT DISTINCT region, amount FROM {ORDERS}) x GROUP BY region",
        (NOT_COVERED, "DISTINCT in a CTE or derived table is not rewritten"),
    ),
    (
        "derived_join_with_where_is_not_merged",
        f"SELECT o.region, SUM(o.amount) AS t FROM {ORDERS} o LEFT JOIN "
        f"(SELECT c_custkey FROM {CUSTOMER} WHERE c_mktsegment = 'AUTO') c ON o.o_custkey = c.c_custkey GROUP BY o.region",
        (NOT_COVERED, "CTE or derived table is not rewritten"),
    ),
    (
        "cte_union",
        f"WITH a AS (SELECT region, amount FROM {ORDERS} UNION ALL SELECT region, amount FROM {ORDERS}) "
        f"SELECT region, SUM(amount) AS t FROM a GROUP BY region",
        (NOT_COVERED, "UNION in a CTE or derived table is not rewritten"),
    ),
    (
        "lineage_date_trunc_reaches_mining",
        f"SELECT m, SUM(amount) AS t FROM (SELECT DATE_TRUNC('MONTH', o_orderdate) AS m, amount FROM {ORDERS}) q "
        f"GROUP BY m",
        (NOT_COVERED, "GROUP BY dimension not in the metric view"),
    ),
    # subqueries and predicates
    (
        "subquery_in_where",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} WHERE o_custkey IN (SELECT c_custkey FROM {CUSTOMER}) "
        f"GROUP BY region",
        (NOT_COVERED, "subquery in WHERE is not rewritten"),
    ),
    (
        "in_list_between_like_and_null",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} WHERE region IN ('EU', 'US') AND region LIKE 'E%' "
        f"AND o_orderstatus IS NOT NULL GROUP BY region",
        (
            REWRITTEN,
            f"SELECT region, MEASURE(total_amount) AS t FROM {MV} WHERE region IN ('EU', 'US') AND "
            f"region LIKE 'E%' AND NOT order_status IS NULL GROUP BY ALL",
        ),
    ),
    (
        "filter_on_a_column_without_a_dimension",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} WHERE amount > 10 GROUP BY region",
        (NOT_COVERED, "filter column not exposed as a plain dimension"),
    ),
    # windows, QUALIFY, HAVING, DISTINCT, UNION, CASE
    (
        "window_in_projection",
        f"SELECT region, SUM(amount) OVER () AS t FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "window function in the projection is not rewritten"),
    ),
    (
        "qualify",
        f"SELECT region, amount FROM {ORDERS} QUALIFY ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount) = 1",
        (NOT_COVERED, "QUALIFY is not rewritten"),
    ),
    (
        "having",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY region HAVING SUM(amount) > 10",
        (
            REWRITTEN,
            f"SELECT region, MEASURE(total_amount) AS t FROM {MV} GROUP BY ALL HAVING MEASURE(total_amount) > 10",
        ),
    ),
    (
        "distinct_outer",
        f"SELECT DISTINCT region, SUM(amount) AS t FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "DISTINCT is not rewritten"),
    ),
    (
        "union",
        f"SELECT region, SUM(amount) FROM {ORDERS} GROUP BY region UNION ALL "
        f"SELECT region, SUM(amount) FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "UNION/INTERSECT/EXCEPT is not rewritten"),
    ),
    (
        "case_in_group_by",
        f"SELECT CASE WHEN region = 'EU' THEN 1 ELSE 0 END AS g, SUM(amount) AS t FROM {ORDERS} "
        f"GROUP BY CASE WHEN region = 'EU' THEN 1 ELSE 0 END",
        (NOT_COVERED, "GROUP BY dimension not in the metric view"),
    ),
    (
        "case_inside_an_aggregate",
        f"SELECT region, SUM(CASE WHEN o_orderstatus = 'O' THEN amount END) AS t FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "measure"),
    ),
    # GROUP BY forms
    (
        "group_by_ordinal",
        f"SELECT region, SUM(amount) AS total FROM {ORDERS} GROUP BY 1",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} GROUP BY ALL"),
    ),
    (
        "group_by_all_resolves_to_projections",
        f"SELECT region, SUM(amount) AS total FROM {ORDERS} GROUP BY ALL",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} GROUP BY ALL"),
    ),
    (
        "group_by_all_without_grouping_columns",
        f"SELECT SUM(amount) AS t FROM {ORDERS} GROUP BY ALL",
        (NOT_COVERED, "GROUP BY ALL has no grouping expression"),
    ),
    (
        "rollup",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY ROLLUP(region)",
        (NOT_COVERED, "ROLLUP is not rewritten"),
    ),
    (
        "cube",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY CUBE(region)",
        (NOT_COVERED, "CUBE is not rewritten"),
    ),
    (
        "grouping_sets",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY GROUPING SETS ((region), ())",
        (NOT_COVERED, "GROUPING SETS is not rewritten"),
    ),
    ("no_group_by", f"SELECT region FROM {ORDERS}", (NOT_COVERED, "no GROUP BY")),
    (
        "global_aggregate_is_one_measure_row",
        f"SELECT SUM(amount) AS total FROM {ORDERS}",
        (REWRITTEN, f"SELECT MEASURE(total_amount) AS total FROM {MV}"),
    ),
    (
        "global_aggregate_with_a_filter",
        f"SELECT SUM(amount) AS total FROM {ORDERS} WHERE o_orderstatus = 'O'",
        (REWRITTEN, f"SELECT MEASURE(total_amount) AS total FROM {MV} WHERE order_status = 'O'"),
    ),
    (
        "global_aggregate_with_a_plain_projection",
        f"SELECT region, SUM(amount) AS total FROM {ORDERS}",
        (NOT_COVERED, "projection is not a GROUP BY expression"),
    ),
    (
        "coalesce_around_an_aggregate_keeps_the_default",
        f"SELECT region, COALESCE(SUM(amount), 0) AS t FROM {ORDERS} GROUP BY region",
        (REWRITTEN, f"SELECT region, COALESCE(MEASURE(total_amount), 0) AS t FROM {MV} GROUP BY ALL"),
    ),
    (
        "coalesce_around_an_aggregate_in_order_by",
        f"SELECT region, COALESCE(SUM(amount), 0) AS t FROM {ORDERS} GROUP BY region ORDER BY t DESC",
        (REWRITTEN, f"SELECT region, COALESCE(MEASURE(total_amount), 0) AS t FROM {MV} GROUP BY ALL ORDER BY t DESC"),
    ),
    (
        "coalesce_with_a_null_default_is_not_rewritten",
        f"SELECT region, COALESCE(SUM(amount), NULL) AS t FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "projection mixes an aggregate with other expressions"),
    ),
    # aggregates
    (
        "count_of_a_literal_is_count_star_1",
        f"SELECT region, COUNT(1) AS n FROM {ORDERS} GROUP BY region",
        (REWRITTEN, f"SELECT region, MEASURE(order_count) AS n FROM {MV} GROUP BY ALL"),
    ),
    (
        "count_of_a_literal_is_count_star_0",
        f"SELECT region, COUNT(0) AS n FROM {ORDERS} GROUP BY region",
        (REWRITTEN, f"SELECT region, MEASURE(order_count) AS n FROM {MV} GROUP BY ALL"),
    ),
    (
        "count_of_null_is_not_count_star",
        f"SELECT region, COUNT(NULL) AS n FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "measure not in the metric view"),
    ),
    (
        "count_distinct_is_not_in_the_view",
        f"SELECT region, COUNT(DISTINCT o_orderkey) AS c FROM {ORDERS} GROUP BY region",
        (NOT_COVERED, "measure not in the metric view"),
    ),
    (
        "quoted_and_mixed_case_identifiers",
        "SELECT `Region`, SUM(`Amount`) AS t FROM `Main`.`Sales`.`Orders` GROUP BY `Region`",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS t FROM {MV} GROUP BY ALL"),
    ),
    (
        "struct_field_is_not_a_dimension",
        f"SELECT s.f, SUM(amount) AS t FROM {ORDERS} GROUP BY s.f",
        (NOT_COVERED, "GROUP BY dimension not in the metric view"),
    ),
    (
        "metric_view_call_is_not_a_projection",
        f"SELECT region, MEASURE(total_amount) AS t FROM {MV} GROUP BY region",
        (NOT_COVERED, "query reads tables or joins the metric view does not have"),
    ),
    # top-N
    (
        "top_n_keeps_order_by_and_limit",
        f"SELECT region, SUM(amount) AS total FROM {ORDERS} GROUP BY region ORDER BY total DESC LIMIT 5",
        (
            REWRITTEN,
            f"SELECT region, MEASURE(total_amount) AS total FROM {MV} GROUP BY ALL ORDER BY total DESC LIMIT 5",
        ),
    ),
    (
        "top_n_by_ordinal",
        f"SELECT region, SUM(amount) AS total FROM {ORDERS} GROUP BY region ORDER BY 2 DESC",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS total FROM {MV} GROUP BY ALL ORDER BY total DESC"),
    ),
    (
        "top_n_order_by_unnamed_aggregate_is_mapped",
        f"SELECT region, SUM(amount) FROM {ORDERS} GROUP BY region ORDER BY SUM(amount) DESC",
        (
            REWRITTEN,
            f"SELECT region, MEASURE(total_amount) AS total_amount FROM {MV} GROUP BY ALL ORDER BY total_amount DESC",
        ),
    ),
    (
        "order_by_a_dimension_expression",
        f"SELECT o.region, SUM(o.amount) AS t FROM {ORDERS} o GROUP BY o.region ORDER BY o.region",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS t FROM {MV} GROUP BY ALL ORDER BY region"),
    ),
    (
        "order_by_an_unprojected_aggregate",
        f"SELECT region FROM {ORDERS} GROUP BY region ORDER BY SUM(amount) DESC LIMIT 5",
        (NOT_COVERED, "ORDER BY on an aggregate that is not projected"),
    ),
    (
        "order_by_a_window",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY region ORDER BY ROW_NUMBER() OVER (ORDER BY region)",
        (NOT_COVERED, "window function in ORDER BY is not rewritten"),
    ),
    (
        "limit_without_order_by_is_kept",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} GROUP BY region LIMIT 3",
        (REWRITTEN, f"SELECT region, MEASURE(total_amount) AS t FROM {MV} GROUP BY ALL LIMIT 3"),
    ),
    # tables and joins against the view
    (
        "unrelated_tables_with_the_same_column_names",
        "SELECT region, SUM(amount) AS total FROM main.other.returns GROUP BY region",
        (NOT_COVERED, "query reads tables or joins the metric view does not have: main.other.returns"),
    ),
    (
        "join_on_a_different_key_than_the_view",
        f"SELECT c.c_mktsegment, SUM(o.o_totalprice) AS t FROM {ORDERS} o JOIN {CUSTOMER} c "
        f"ON o.o_orderdate = c.c_custkey GROUP BY c.c_mktsegment",
        (NOT_COVERED, "query reads tables or joins the metric view does not have: join key"),
    ),
    (
        "self_join_needs_two_copies_of_the_source",
        f"SELECT a.region, SUM(a.amount) AS t FROM {ORDERS} a JOIN {ORDERS} b ON a.o_orderkey = b.o_custkey "
        f"GROUP BY a.region",
        (NOT_COVERED, "query reads tables or joins the metric view does not have: main.sales.orders"),
    ),
    (
        "join_without_on_is_not_rewritten",
        f"SELECT region, SUM(amount) AS t FROM {ORDERS} CROSS JOIN {CUSTOMER} GROUP BY region",
        (NOT_COVERED, "join without an ON key is not rewritten"),
    ),
    (
        "join_with_a_non_equality_condition",
        f"SELECT o.region, SUM(o.amount) AS t FROM {ORDERS} o JOIN {CUSTOMER} c "
        f"ON o.o_custkey = c.c_custkey AND c.c_mktsegment = 'AUTO' GROUP BY o.region",
        (NOT_COVERED, "join condition is not a plain key equality"),
    ),
    # fan-out: the original double counts
    (
        "original_sums_the_source_once_per_lineitem",
        f"SELECT o.o_orderstatus, SUM(o.o_totalprice) AS t FROM {ORDERS} o JOIN {LINEITEM} l "
        f"ON o.o_orderkey = l.l_orderkey GROUP BY o.o_orderstatus",
        (ORIGINAL_FAN_OUT, "counts each orders row several times; the metric view counts each orders row once"),
    ),
    (
        "global_aggregate_over_a_one_to_many_join_is_fan_out",
        f"SELECT SUM(o.o_totalprice) AS t FROM {ORDERS} o JOIN {LINEITEM} l ON o.o_orderkey = l.l_orderkey",
        (ORIGINAL_FAN_OUT, "counts each orders row several times; the metric view counts each orders row once"),
    ),
    (
        "global_aggregate_over_the_many_side_is_fine",
        f"SELECT SUM(l.l_extendedprice) AS t FROM {ORDERS} o JOIN {LINEITEM} l ON o.o_orderkey = l.l_orderkey",
        (REWRITTEN, f"SELECT MEASURE(line_revenue) AS t FROM {MV}"),
    ),
    (
        "lineitem_measure_on_the_same_join_is_fine",
        f"SELECT o.o_orderstatus, SUM(l.l_extendedprice) AS t FROM {ORDERS} o JOIN {LINEITEM} l "
        f"ON o.o_orderkey = l.l_orderkey GROUP BY o.o_orderstatus",
        (REWRITTEN, f"SELECT order_status AS o_orderstatus, MEASURE(line_revenue) AS t FROM {MV} GROUP BY ALL"),
    ),
    (
        "having_on_a_source_sum_over_lineitem_is_fan_out",
        f"SELECT o.o_orderstatus, SUM(l.l_extendedprice) AS t FROM {ORDERS} o JOIN {LINEITEM} l "
        f"ON o.o_orderkey = l.l_orderkey GROUP BY o.o_orderstatus HAVING SUM(o.o_totalprice) > 10",
        (ORIGINAL_FAN_OUT, "counts each orders row several times; the metric view counts each orders row once"),
    ),
    (
        "having_on_a_lineitem_sum_is_fine",
        f"SELECT o.o_orderstatus, SUM(l.l_extendedprice) AS t FROM {ORDERS} o JOIN {LINEITEM} l "
        f"ON o.o_orderkey = l.l_orderkey GROUP BY o.o_orderstatus HAVING SUM(l.l_extendedprice) > 10",
        (
            REWRITTEN,
            f"SELECT order_status AS o_orderstatus, MEASURE(line_revenue) AS t FROM {MV} GROUP BY ALL "
            "HAVING MEASURE(line_revenue) > 10",
        ),
    ),
]


def _run(sql, *, scope=SCOPE, field_map=FIELD_MAP, catalog=CATALOG):
    return rewrite_example(sql, MV, field_map, catalog, view_scope=scope)


@pytest.mark.parametrize("name, sql, expected", REWRITE_ROWS, ids=[row[0] for row in REWRITE_ROWS])
def test_edge_catalog_row(name, sql, expected):
    outcome, expectation = expected
    out = _run(sql)
    assert out["outcome"] == outcome, out
    if outcome == REWRITTEN:
        assert out["sql"] == expectation
        assert out["scope_checked"] is True and out["scope_reason"] is None
    elif outcome == NOT_COVERED:
        assert out["sql"] is None
        assert expectation in out["reason"], out["reason"]
    else:
        assert expectation in out["reason"], out["reason"]
        assert out["sql"] and out["measures"]


def test_star_wrapper_needs_the_table_columns_in_the_catalog():
    sql = f"WITH x AS (SELECT * FROM {ORDERS}) SELECT region, SUM(amount) AS t FROM x GROUP BY region"
    refused = _run(sql, catalog=None)
    assert refused["outcome"] == NOT_COVERED
    assert "SELECT * in a CTE or derived table is not rewritten" in refused["reason"]
    assert _run(sql)["outcome"] == REWRITTEN


def test_unparseable_query_is_not_covered():
    out = _run("SELECT FROM WHERE GROUP")
    assert out["outcome"] == NOT_COVERED and "parse" in out["reason"]


# ---------------------------------------------------------------------------
# Scope when no view scope is stored, and the view scope itself
# ---------------------------------------------------------------------------


def test_legacy_rows_without_a_view_scope_are_rewritten_with_the_scope_not_checked():
    out = _run("SELECT region, SUM(amount) AS t FROM main.other.returns GROUP BY region", scope=None)
    assert out["outcome"] == REWRITTEN
    assert out["scope_checked"] is False
    assert out["scope_reason"].startswith("scope not checked")


def test_view_scope_reads_the_on_clause_qualifiers_and_flags_complex_joins():
    scope = build_view_scope(YAML)
    assert scope["source"] == ORDERS
    by_name = {join["name"]: join for join in scope["joins"]}
    assert by_name["customer"]["on"] == [[ORDERS, "o_custkey", CUSTOMER, "c_custkey"]]
    assert by_name["customer"]["complex"] is False and by_name["customer"]["cardinality"] is None
    assert by_name["lineitem"]["cardinality"] == "one_to_many"


def test_view_scope_accepts_the_unquoted_on_key_and_marks_extra_conditions_complex():
    yaml_text = f"""
source: {ORDERS}
joins:
  - name: customer
    source: {CUSTOMER}
    on: source.o_custkey = customer.c_custkey AND customer.c_mktsegment = 'AUTO'
"""
    scope = build_view_scope(yaml_text)
    assert scope["joins"][0]["complex"] is True
    # A join with a complex ON contributes no key, so an example joining on that key is not covered.
    out = _run(
        f"SELECT o.region, SUM(o.amount) AS t FROM {ORDERS} o JOIN {CUSTOMER} c ON o.o_custkey = c.c_custkey "
        "GROUP BY o.region",
        scope=scope,
    )
    assert out["outcome"] == NOT_COVERED and "join key" in out["reason"]


def test_view_scope_for_an_empty_document_is_empty():
    assert build_view_scope("version: 1.1\n") == {}


# ---------------------------------------------------------------------------
# Metamorphic: equivalent variants give the same canonical rewritten SQL
# ---------------------------------------------------------------------------


def _canonical(sql: str) -> str:
    """Rewritten SQL with aliases removed, AND conjuncts sorted and GROUP BY ALL made explicit."""
    tree = parse_one(sql, read="databricks")
    tree = tree.transform(lambda node: node.this if isinstance(node, exp.Alias) else node)
    select = tree
    where = select.args.get("where")
    if where is not None:
        conjuncts = sorted(and_conjuncts(where.this), key=lambda node: node.sql(dialect="databricks"))
        combined = conjuncts[0]
        for conjunct in conjuncts[1:]:
            combined = exp.And(this=combined, expression=conjunct)
        where.set("this", combined)
    group = select.args.get("group")
    if group is not None and group.args.get("all"):
        names = [
            e.sql(dialect="databricks") for e in select.expressions if "MEASURE" not in e.sql(dialect="databricks")
        ]
        select.set("group", exp.Group(expressions=[exp.to_identifier(n) for n in sorted(names)]))
    elif group is not None:
        names = sorted(e.sql(dialect="databricks") for e in group.expressions)
        select.set("group", exp.Group(expressions=[exp.to_identifier(n) for n in names]))
    return select.sql(dialect="databricks")


METAMORPHIC_VARIANTS = {
    "base": f"SELECT region, SUM(amount) AS total FROM {ORDERS} WHERE o_orderstatus = 'O' AND region = 'EU' "
    "GROUP BY region",
    "other_alias": f"SELECT region, SUM(amount) AS grand FROM {ORDERS} WHERE o_orderstatus = 'O' AND region = 'EU' "
    "GROUP BY region",
    "predicate_order": f"SELECT region, SUM(amount) AS total FROM {ORDERS} WHERE region = 'EU' AND "
    "o_orderstatus = 'O' GROUP BY region",
    "cte_instead_of_inline": f"WITH x AS (SELECT region, amount, o_orderstatus FROM {ORDERS}) "
    "SELECT region, SUM(amount) AS total FROM x WHERE o_orderstatus = 'O' AND "
    "region = 'EU' GROUP BY region",
    "ordinal_instead_of_name": f"SELECT region, SUM(amount) AS total FROM {ORDERS} WHERE o_orderstatus = 'O' AND "
    "region = 'EU' GROUP BY 1",
    "group_by_all": f"SELECT region, SUM(amount) AS total FROM {ORDERS} WHERE o_orderstatus = 'O' AND "
    "region = 'EU' GROUP BY ALL",
    "quoted_identifiers": "SELECT `region`, SUM(`amount`) AS total FROM `main`.`sales`.`orders` WHERE "
    "`o_orderstatus` = 'O' AND `region` = 'EU' GROUP BY `region`",
    "upper_case_keywords_and_names": f"select REGION, sum(AMOUNT) as TOTAL from {ORDERS.upper()} "
    "where O_ORDERSTATUS = 'O' and REGION = 'EU' group by REGION",
}


def test_equivalent_variants_rewrite_to_the_same_canonical_sql():
    canonical = {}
    for name, sql in METAMORPHIC_VARIANTS.items():
        out = _run(sql)
        assert out["outcome"] == REWRITTEN, (name, out)
        canonical[name] = _canonical(out["sql"])
    assert len(set(canonical.values())) == 1, canonical


def test_variant_literals_are_kept_in_every_form():
    out = _run(METAMORPHIC_VARIANTS["quoted_identifiers"])
    assert "'O'" in out["sql"] and "'EU'" in out["sql"]


def test_top_n_snippet_and_strip_agree_on_the_full_result_set():
    sql = f"SELECT region, SUM(amount) AS total FROM {ORDERS} GROUP BY region ORDER BY total DESC LIMIT 5"
    out = _run(sql)
    assert out["outcome"] == REWRITTEN
    stripped = strip_order_and_limit(out["sql"])
    assert "ORDER BY" not in stripped and "LIMIT" not in stripped
    assert out["note"] and "ties" in out["note"]


def test_lookup_side_summed_per_order_is_an_original_fan_out():
    # customer is the one side of its join (a lookup), so summing its balance per order counts each customer many times.
    field_map = {
        **FIELD_MAP,
        "SUM,c_acctbal": {
            "kind": "measure",
            "name": "total_balance",
            "expr": "SUM(c_acctbal)",
            "owner_table": CUSTOMER,
            "grain": "orders.customer",
        },
    }
    out = _run(
        f"SELECT o.region, SUM(c.c_acctbal) AS t FROM {ORDERS} o JOIN {CUSTOMER} c "
        "ON o.o_custkey = c.c_custkey GROUP BY o.region",
        field_map=field_map,
        catalog={**CATALOG, CUSTOMER: CATALOG[CUSTOMER] | {"c_acctbal"}},
    )
    assert out["outcome"] == ORIGINAL_FAN_OUT
    assert "sums main" not in out["reason"] and "customer.c_acctbal" in out["reason"]
    assert "counts each customer row several times" in out["reason"]
    assert out["sql"] == f"SELECT region, MEASURE(total_balance) AS t FROM {MV} GROUP BY ALL"


def _token_of(sql, position=0):
    """Mined token of the position-th GROUP BY expression (or the composed projection) of a query."""
    mined = outer_query_mining_tokens(parse_query(sql), CATALOG)
    return mined["dimensions"][position]["token"]


def _composed_token_of(sql):
    entries = outer_query_mining_tokens(parse_query(sql), CATALOG)["measures"]
    return next(e["token"] for e in entries if str(e.get("feature") or "").startswith("C:compose("))


def test_expression_dimension_in_the_view_rewrites_and_lineage_reaches_the_same_token():
    direct = (
        f"SELECT DATE_TRUNC('MONTH', o_orderdate) AS m, SUM(amount) AS t FROM {ORDERS} "
        "GROUP BY DATE_TRUNC('MONTH', o_orderdate)"
    )
    field_map = {
        **FIELD_MAP,
        _token_of(direct): {
            "kind": "dimension",
            "name": "order_month",
            "expr": "DATE_TRUNC('MONTH', o_orderdate)",
            "owner_table": ORDERS,
        },
    }
    expected = f"SELECT order_month AS m, MEASURE(total_amount) AS t FROM {MV} GROUP BY ALL"
    assert _run(direct, field_map=field_map)["sql"] == expected
    # The derived table is merged, so the GROUP BY on its alias is the same expression.
    lineage = (
        f"SELECT m, SUM(amount) AS t FROM (SELECT DATE_TRUNC('MONTH', o_orderdate) AS m, amount "
        f"FROM {ORDERS}) q GROUP BY m"
    )
    out = _run(lineage, field_map=field_map)
    assert out["outcome"] == REWRITTEN and out["sql"] == expected


def test_composed_ratio_in_the_view_rewrites_to_one_measure_reference():
    ratio = f"SELECT region, SUM(amount) / COUNT(*) AS aov FROM {ORDERS} GROUP BY region"
    field_map = {
        **FIELD_MAP,
        _composed_token_of(ratio): {
            "kind": "measure",
            "name": "avg_ticket",
            "expr": "SUM(amount) / COUNT(1)",
            "owner_table": ORDERS,
        },
    }
    out = _run(ratio, field_map=field_map)
    assert out["outcome"] == REWRITTEN
    assert out["sql"] == f"SELECT region, MEASURE(avg_ticket) AS aov FROM {MV} GROUP BY ALL"


def test_count_literal_spellings_share_one_canonical_form():
    spellings = {
        name: f"SELECT region, {agg} AS n FROM {ORDERS} GROUP BY region"
        for name, agg in {"star": "COUNT(*)", "one": "COUNT(1)", "zero": "COUNT(0)"}.items()
    }
    canonical = {}
    for name, sql in spellings.items():
        out = _run(sql)
        assert out["outcome"] == REWRITTEN, (name, out)
        canonical[name] = _canonical(out["sql"])
    assert len(set(canonical.values())) == 1, canonical
