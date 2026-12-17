"""Generator gate: staged join attributions are authoritative; ambiguous keys produce no DDL."""

import json
from pathlib import Path

import pytest

from src.ast_parser import parse_query
from src.join_key_attribution import attribute_join_keys
from src.metric_view_generator import (
    BindingDropGenerationError,
    _iter_join_tree,
    _prepare_bindable_skeleton,
    normalize_join_attributions,
)

FIXTURES = Path(__file__).parent / "fixtures" / "join_candidates"
TPCH = json.loads((FIXTURES / "tpch_catalog.json").read_text())
SAME_NAME_CATALOG = {
    "demo.tpch.orders_k": ["custkey", "orderkey", "totalprice", "orderpriority", "orderstatus"],
    "demo.tpch.customer_k": ["custkey", "name", "nationkey", "mktsegment"],
}


def _skeleton(sql, catalog, attributions):
    pq = parse_query(sql)
    tables = sorted({t for t in catalog})
    return _prepare_bindable_skeleton(
        spine_tables=tables,
        spine_joins=[],
        spine_dims=["mktsegment"] if "mktsegment" in str(catalog) else [],
        spine_measures=["SUM,totalprice"],
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns={k: set(v) for k, v in catalog.items()},
        catalog_column_types=None,
        comment="gate",
        allow_unresolved_without_catalog=False,
        join_attributions=attributions,
    )


def test_qualified_same_name_keys_generate_a_join_from_the_attribution():
    sql = (
        "SELECT c.mktsegment, SUM(o.totalprice) FROM demo.tpch.orders_k o "
        "JOIN demo.tpch.customer_k c ON o.custkey = c.custkey GROUP BY c.mktsegment"
    )
    attributions = attribute_join_keys(sql, SAME_NAME_CATALOG)
    assert all(r["resolution"] == "qualified" for r in attributions)
    skeleton, removed, _chosen = _skeleton(sql, SAME_NAME_CATALOG, normalize_join_attributions(attributions))
    joins = skeleton.get("joins") or []
    assert len(joins) == 1
    assert joins[0]["source"] == "demo.tpch.customer_k"
    assert joins[0]["on"].count("=") == 1
    assert "custkey" in joins[0]["on"]


def test_ambiguous_unqualified_key_blocks_ddl_with_a_clear_diagnostic():
    sql = (
        "SELECT c.mktsegment, SUM(o.totalprice) FROM demo.tpch.orders_k o "
        "JOIN demo.tpch.customer_k c ON custkey = custkey GROUP BY c.mktsegment"
    )
    attributions = attribute_join_keys(sql, SAME_NAME_CATALOG)
    with pytest.raises(BindingDropGenerationError) as exc:
        _skeleton(sql, SAME_NAME_CATALOG, normalize_join_attributions(attributions))
    diagnostics = exc.value.diagnostics
    assert diagnostics["failure_code"] == "AMBIGUOUS_JOIN_KEY"
    assert "ambiguous join key custkey between demo.tpch.customer_k, demo.tpch.orders_k" == diagnostics["user_summary"]


def test_self_join_attribution_is_refused_by_the_generator_not_guessed():
    sql = "SELECT e.name FROM demo.hr.employees e JOIN demo.hr.employees m ON e.manager_id = m.id"
    catalog = {"demo.hr.employees": ["id", "manager_id", "name"]}
    attributions = attribute_join_keys(sql, catalog)
    with pytest.raises(BindingDropGenerationError) as exc:
        _skeleton(sql, catalog, normalize_join_attributions(attributions))
    assert exc.value.diagnostics["failure_code"] == "SELF_JOIN_NOT_SUPPORTED"


def test_no_attribution_falls_back_to_legacy_inference():
    """Candidates with no staged rows use the existing AST/metadata path and still build joins."""
    fx = json.loads((FIXTURES / "three_table_orders_customer_nation.json").read_text())
    pq = parse_query(fx["example_sql"])
    skeleton, _removed, _chosen = _prepare_bindable_skeleton(
        spine_tables=fx["source_tables"],
        spine_joins=fx["join_features"],
        spine_dims=fx["dimensions"],
        spine_measures=fx["measures"],
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns=TPCH,
        catalog_column_types=None,
        comment="legacy",
        allow_unresolved_without_catalog=False,
        join_attributions=normalize_join_attributions(None),
    )
    assert skeleton.get("joins")


def test_normalize_handles_jsonb_text_and_empty_values():
    assert normalize_join_attributions(None) is None
    assert normalize_join_attributions([]) is None
    assert normalize_join_attributions("[]") is None
    assert normalize_join_attributions('[{"resolution": "qualified"}]') == [{"resolution": "qualified"}]


# ---------------------------------------------------------------------------
# Attribution rows for tables outside the group's source tables are not part of the group.

GROUP_CATALOG = {
    "demo.tpch.orders": ["o_orderkey", "o_custkey", "o_totalprice"],
    "demo.tpch.customer": ["c_custkey", "c_nationkey", "c_mktsegment"],
    "demo.tpch.nation": ["n_nationkey", "n_regionkey", "n_name"],
    "demo.tpch.lineitem": ["l_orderkey", "l_extendedprice"],
    "demo.tpch.region": ["r_regionkey", "r_name"],
}
GROUP_SQL = (
    "SELECT c.c_mktsegment, n.n_name, SUM(o.o_totalprice) AS total "
    "FROM demo.tpch.orders o JOIN demo.tpch.customer c ON o.o_custkey = c.c_custkey "
    "JOIN demo.tpch.nation n ON c.c_nationkey = n.n_nationkey GROUP BY c.c_mktsegment, n.n_name"
)


def _row(lt, lc, rt, rc, resolution="qualified"):
    return {"left_table": lt, "left_column": lc, "right_table": rt, "right_column": rc, "resolution": resolution}


def test_attribution_rows_outside_the_group_are_ignored():
    from src.ast_parser import parse_query
    from src.join_cardinality import MODE_STRICT, check_joins_against_warehouse

    rows = [
        _row("demo.tpch.orders", "o_custkey", "demo.tpch.customer", "c_custkey"),
        _row("demo.tpch.customer", "c_nationkey", "demo.tpch.nation", "n_nationkey"),
        # Outside the group: lineitem.l_orderkey is not unique, and this row would fail the cardinality gate
        # if it were used. Ambiguous resolution would also raise if the row reached the generator.
        _row("demo.tpch.lineitem", "l_orderkey", "demo.tpch.orders", "o_orderkey", resolution="ambiguous"),
        _row("demo.tpch.nation", "n_regionkey", "demo.tpch.region", "r_regionkey"),
    ]

    def fake_execute(sql):
        if "information_schema" in sql:
            return []  # no PK/UNIQUE constraints: every key is probed
        if "demo.tpch.lineitem" in sql:
            return [[1]]  # duplicate l_orderkey values
        return []  # no duplicates elsewhere

    cache = {}

    def cardinality(joins, candidate=None):
        problems = check_joins_against_warehouse(
            joins,
            fake_execute,
            mode=MODE_STRICT,
            cache=cache,
            primary_source=candidate,
        )
        return problems[0] if problems else None

    pq = parse_query(GROUP_SQL)
    skeleton, _removed, chosen = _prepare_bindable_skeleton(
        spine_tables=["demo.tpch.customer", "demo.tpch.orders", "demo.tpch.nation"],
        spine_joins=[],
        spine_dims=["c_mktsegment", "n_name"],
        spine_measures=["SUM,o_totalprice"],
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns={k: set(v) for k, v in GROUP_CATALOG.items()},
        catalog_column_types=None,
        comment="gate",
        allow_unresolved_without_catalog=False,
        join_attributions=normalize_join_attributions(rows),
        cardinality_check=cardinality,
    )
    assert chosen == "demo.tpch.orders"
    joins_text = repr(skeleton.get("joins"))
    assert "lineitem" not in joins_text
    assert "region" not in joins_text
    assert {j["source"] for j in _iter_join_tree(skeleton.get("joins") or [])} == {
        "demo.tpch.customer",
        "demo.tpch.nation",
    }
