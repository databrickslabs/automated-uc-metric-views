"""Plain WHERE columns are metric view dimensions, so the rewriter can map a filter onto the view.

The generator adds each plain WHERE column of the group as a dimension, so a query filtering on a column that is
not also a grouping dimension (o_totalprice, o_orderdate) can be covered. The materialization planner keeps raw
TIMESTAMP filters out of grains.

Groups are built the way discovery stores them: tokens come from the seed SQL's own mining, with the test key.
"""

from __future__ import annotations

from sqlglot import exp

from src.ast_parser import parse_query
from src.field_map import build_field_map
from src.materialization_planner import member_grain, timestamp_dimension_tokens
from src.measure_tokens import composed_measure_key
from src.metric_view_generator import (
    FILTER_COLUMN_COMMENT,
    _filter_columns_reachable,
    _prepare_bindable_skeleton,
    _resolve_best_example_sql_context,
    _where_filter_columns,
    extract_spine,
)
from src.mv_query_rewriter import REWRITTEN, rewrite_example
from src.spjg_extractor import extract_spjg, outer_query_mining_tokens

S = "aumv_e2e_catalog.e2e_src"
CATALOG = {
    f"{S}.orders": {
        "o_orderkey",
        "o_custkey",
        "o_orderstatus",
        "o_totalprice",
        "o_orderdate",
        "o_orderpriority",
        "o_clerk",
    },
    f"{S}.customer": {"c_custkey", "c_nationkey", "c_mktsegment"},
    f"{S}.lineitem": {"l_orderkey", "l_extendedprice", "l_discount"},
    f"{S}.nation": {"n_nationkey", "n_name", "n_regionkey"},
}
CATALOG_TYPES = {f"{S}.orders": {"o_orderdate": "DATE", "o_totalprice": "DOUBLE"}}
SEED_SQL = {
    "orders_customer": (
        f"SELECT o.o_orderpriority, COUNT(DISTINCT o.o_custkey) AS distinct_customers FROM {S}.orders o "
        f"JOIN {S}.customer c ON o.o_custkey = c.c_custkey WHERE o.o_totalprice > 100000 GROUP BY o.o_orderpriority"
    ),
    "orders_case": (
        f"SELECT o.o_orderstatus, SUM(CASE WHEN o.o_totalprice > 100000 THEN 1 ELSE 0 END) AS big_orders "
        f"FROM {S}.orders o GROUP BY o.o_orderstatus"
    ),
    "orders_aov": (
        f"SELECT o.o_orderpriority, SUM(o.o_totalprice) / COUNT(*) AS aov FROM {S}.orders o "
        f"WHERE o.o_orderdate >= DATE '1995-01-01' GROUP BY o.o_orderpriority"
    ),
    "revenue_join": (
        f"SELECT n.n_name, SUM(l.l_extendedprice * (1 - l.l_discount)) AS net_revenue FROM {S}.lineitem l "
        f"JOIN {S}.orders o ON l.l_orderkey = o.o_orderkey JOIN {S}.customer c ON o.o_custkey = c.c_custkey "
        f"JOIN {S}.nation n ON c.c_nationkey = n.n_nationkey "
        f"WHERE o.o_orderdate >= DATE '1995-01-01' AND o.o_orderdate < DATE '1995-07-01' GROUP BY n.n_name"
    ),
}


def _generate(sql):
    """Group from the SQL's own mined tokens, then the skeleton and field map the generator would build."""
    parsed = parse_query(sql)
    mined = outer_query_mining_tokens(parsed, CATALOG)
    profile = extract_spjg(parsed, CATALOG)
    composed = profile.composed_expressions or {}
    tables = sorted(t for t in CATALOG if t.rsplit(".", 1)[-1] in sql)
    measures, components = [], {}
    for item in mined["measures"]:
        feature = str(item["feature"])
        if feature.startswith("C:compose("):
            token = item["token"]
            measures.append(composed_measure_key(token))
            components[token] = list((composed[token].get("aggregates") or {}).values())
            # A discovery group also carries the atomic component measures of its composed measure.
            measures.extend(c for c in components[token] if c not in measures)
        else:
            measures.append(feature[len("A:func(") : -1])
    predicates = [f"P:where({c} ?)" for c in _where_columns(sql)]
    group = {
        "source_tables": tables,
        "join_features": [],
        "dimensions": [item["token"] for item in mined["dimensions"]],
        "measures": measures,
        "predicates": predicates,
        "composed_components": components,
        "example_sql": sql,
    }
    spine = extract_spine(group)
    ctx = _resolve_best_example_sql_context(
        [sql],
        spine["spine_tables"],
        spine["spine_dimensions"],
        spine["spine_measures"],
        {},
        composed,
    )
    skeleton, removed, _chosen = _prepare_bindable_skeleton(
        spine_tables=spine["spine_tables"],
        spine_joins=spine["spine_joins"],
        spine_dims=spine["spine_dimensions"],
        spine_measures=spine["spine_measures"],
        derived_expressions=ctx["derived_expressions"],
        expression_asts=ctx["expression_asts"],
        query_ast=ctx["query_ast"],
        lineage_graph=ctx["lineage_graph"],
        catalog_columns=CATALOG,
        catalog_column_types=CATALOG_TYPES,
        comment="test",
        allow_unresolved_without_catalog=False,
        join_attributions=None,
        composed_expressions=ctx["composed_expressions"],
        filter_columns=_where_filter_columns(group["predicates"]),
    )
    return skeleton, build_field_map(skeleton), removed


def _where_columns(sql):
    where = parse_query(sql).ast.find(exp.Where)
    if where is None:
        return []
    return sorted({c.name for c in where.find_all(exp.Column)})


def _rewrite(seed):
    skeleton, field_map, _removed = _generate(SEED_SQL[seed])
    return skeleton, rewrite_example(SEED_SQL[seed], "cat.sch.mv", field_map, CATALOG)


def test_filter_on_a_non_grouped_column_rewrites_orders_customer():
    skeleton, result = _rewrite("orders_customer")
    dims = {d["name"]: d for d in skeleton["dimensions"]}
    assert dims["o_totalprice"]["comment"] == FILTER_COLUMN_COMMENT
    assert result["outcome"] == REWRITTEN, result
    assert "o_totalprice > 100000" in result["sql"]


def test_filter_on_order_date_rewrites_orders_aov():
    _skeleton, result = _rewrite("orders_aov")
    assert result["outcome"] == REWRITTEN, result
    assert "o_orderdate >= CAST('1995-01-01' AS DATE)" in result["sql"]


def test_filter_on_order_date_rewrites_revenue_join():
    _skeleton, result = _rewrite("revenue_join")
    assert result["outcome"] == REWRITTEN, result
    assert "o_orderdate" in result["sql"]


def test_grouping_by_a_measure_argument_still_rewrites_orders_case():
    _skeleton, result = _rewrite("orders_case")
    assert result["outcome"] == REWRITTEN, result


def test_filter_column_that_is_already_a_dimension_is_not_added_twice():
    skeleton, _ = _rewrite("orders_customer")
    names = [d["name"] for d in skeleton["dimensions"]]
    assert names.count("o_orderpriority") == 1


def test_filter_columns_must_be_owned_by_the_candidate_or_its_joins():
    cols = ["o_comment", "o_orderdate"]
    assert _filter_columns_reachable(cols, [f"{S}.orders"], CATALOG) == ["o_orderdate"]
    assert _filter_columns_reachable(cols, [f"{S}.orders"], None) == cols


def test_raw_timestamp_filter_is_excluded_from_grains():
    field_map = {
        "o_ts": {"kind": "dimension", "name": "o_ts", "expr": "o_ts"},
        "COUNT,*": {"kind": "measure", "name": "n", "expr": "COUNT(1)"},
    }
    column_types = {f"{S}.orders": {"o_ts": "TIMESTAMP"}}
    member = {
        "pattern_id": "p1",
        "frequency": 5,
        "avg_duration_sec": 1.0,
        "features": ["P:where(o_ts GTE ?)", "A:func(COUNT,*)"],
    }
    excluded = timestamp_dimension_tokens(field_map, column_types)
    assert excluded == {"o_ts"}
    out = member_grain(member, field_map, excluded)
    assert out["reason"].startswith("raw timestamp filter excluded from materialization")
    assert "dimensions" not in out


def test_date_filter_is_a_grain_dimension():
    field_map = {
        "o_orderdate": {"kind": "dimension", "name": "o_orderdate", "expr": "o_orderdate"},
        "COUNT,*": {"kind": "measure", "name": "n", "expr": "COUNT(1)"},
    }
    member = {
        "pattern_id": "p1",
        "frequency": 5,
        "avg_duration_sec": 1.0,
        "features": ["P:where(o_orderdate GTE ?)", "A:func(COUNT,*)"],
    }
    out = member_grain(member, field_map, timestamp_dimension_tokens(field_map, {}))
    assert out["dimensions"] == frozenset({"o_orderdate"})
