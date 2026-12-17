"""Dimensions from a nested join are alias-qualified in the metric view YAML.

The generated joins nest (orders -> customer -> nation). Qualification must see every level, or a
dimension owned by nation stays a bare name that the metric view cannot resolve.

Unity Catalog resolves a nested join by its path from the source: `orders.customer.nation.n_name`, not
`nation.n_name` (verified on the warehouse: `orders.customer.c_mktsegment` resolves; `customer.c_mktsegment`
fails with UNRESOLVED_COLUMN).
"""

from __future__ import annotations

from src.metric_view_generator import _qualify_expr_for_reachable_tables

COLUMNS = {
    "demo_catalog.e2e_src.nation": {"n_name", "n_nationkey", "n_regionkey"},
    "demo_catalog.e2e_src.orders": {"o_orderpriority", "o_custkey", "o_orderstatus"},
}
SOURCE = "demo_catalog.e2e_src.lineitem"


def test_dimension_of_nested_join_is_alias_qualified():
    joins = [
        {
            "name": "orders",
            "source": "demo_catalog.e2e_src.orders",
            "on": "source.l_orderkey = orders.o_orderkey",
            "joins": [
                {
                    "name": "customer",
                    "source": "demo_catalog.e2e_src.customer",
                    "on": "orders.o_custkey = customer.c_custkey",
                    "joins": [
                        {
                            "name": "nation",
                            "source": "demo_catalog.e2e_src.nation",
                            "on": "customer.c_nationkey = nation.n_nationkey",
                        }
                    ],
                }
            ],
        }
    ]
    out = _qualify_expr_for_reachable_tables("n_name", primary_source=SOURCE, joins=joins, catalog_columns=COLUMNS)
    assert out == "orders.customer.nation.n_name"


def test_nested_alias_reference_uses_the_full_path():
    joins = [
        {
            "name": "orders",
            "source": "demo_catalog.e2e_src.orders",
            "on": "source.l_orderkey = orders.o_orderkey",
            "joins": [
                {
                    "name": "customer",
                    "source": "demo_catalog.e2e_src.customer",
                    "on": "orders.o_custkey = customer.c_custkey",
                }
            ],
        }
    ]
    out = _qualify_expr_for_reachable_tables(
        "customer.c_mktsegment",
        primary_source=SOURCE,
        joins=joins,
        catalog_columns={**COLUMNS, "demo_catalog.e2e_src.customer": {"c_mktsegment", "c_custkey"}},
    )
    assert out == "orders.customer.c_mktsegment"


def test_top_level_join_still_qualifies():
    joins = [{"name": "nation", "source": "demo_catalog.e2e_src.nation", "on": "x = nation.n_nationkey"}]
    out = _qualify_expr_for_reachable_tables("n_name", primary_source=SOURCE, joins=joins, catalog_columns=COLUMNS)
    assert out == "nation.n_name"


# ---------------------------------------------------------------------------
# Flat join list (as _join_dicts_from_edges produces it) is nested before qualification.


def test_flat_join_list_qualifies_through_the_nested_path():
    from src.metric_view_generator import _join_dicts_from_edges, _qualify_doc_columns_for_joins

    edges = [
        ("demo_catalog.e2e_src.lineitem", "l_orderkey", "demo_catalog.e2e_src.orders", "o_orderkey"),
        ("demo_catalog.e2e_src.orders", "o_custkey", "demo_catalog.e2e_src.customer", "c_custkey"),
        ("demo_catalog.e2e_src.customer", "c_nationkey", "demo_catalog.e2e_src.nation", "n_nationkey"),
    ]
    flat = _join_dicts_from_edges(SOURCE, edges)
    assert [j["name"] for j in flat] == ["orders", "customer", "nation"]  # flat: no nested joins yet
    doc = {
        "joins": flat,
        "dimensions": [{"name": "c_mktsegment", "expr": "c_mktsegment"}, {"name": "n_name", "expr": "n_name"}],
        "measures": [],
    }
    catalog = {**COLUMNS, "demo_catalog.e2e_src.customer": {"c_mktsegment", "c_custkey", "c_nationkey"}}
    out = _qualify_doc_columns_for_joins(doc, primary_source=SOURCE, catalog_columns=catalog)
    assert out["dimensions"][0]["expr"] == "orders.customer.c_mktsegment"
    assert out["dimensions"][1]["expr"] == "orders.customer.nation.n_name"


def test_end_to_end_skeleton_qualifies_nested_dimensions():
    from src.ast_parser import parse_query
    from src.join_key_attribution import attribute_join_keys
    from src.metric_view_generator import _prepare_bindable_skeleton, normalize_join_attributions

    sql = (
        "SELECT c.c_mktsegment, n.n_name, SUM(l.l_extendedprice) AS rev "
        "FROM demo_catalog.e2e_src.lineitem l "
        "JOIN demo_catalog.e2e_src.orders o ON l.l_orderkey = o.o_orderkey "
        "JOIN demo_catalog.e2e_src.customer c ON o.o_custkey = c.c_custkey "
        "JOIN demo_catalog.e2e_src.nation n ON c.c_nationkey = n.n_nationkey "
        "GROUP BY c.c_mktsegment, n.n_name"
    )
    catalog = {
        "demo_catalog.e2e_src.lineitem": ["l_orderkey", "l_extendedprice", "l_discount"],
        "demo_catalog.e2e_src.orders": ["o_orderkey", "o_custkey", "o_orderpriority"],
        "demo_catalog.e2e_src.customer": ["c_custkey", "c_nationkey", "c_mktsegment"],
        "demo_catalog.e2e_src.nation": ["n_nationkey", "n_name"],
    }
    attributions = normalize_join_attributions(attribute_join_keys(sql, catalog))
    pq = parse_query(sql)
    skeleton, removed, chosen = _prepare_bindable_skeleton(
        spine_tables=sorted(catalog),
        spine_joins=[],
        spine_dims=["c_mktsegment", "n_name"],
        spine_measures=["SUM,l_extendedprice"],
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns={k: set(v) for k, v in catalog.items()},
        catalog_column_types=None,
        comment="nested",
        allow_unresolved_without_catalog=False,
        join_attributions=attributions,
    )
    assert chosen == SOURCE
    exprs = {d["name"]: d["expr"] for d in skeleton["dimensions"]}
    assert exprs["c_mktsegment"] == "orders.customer.c_mktsegment"
    assert exprs["n_name"] == "orders.customer.nation.n_name"


def test_compile_probe_rewrites_nested_join_paths_to_flat_aliases():
    # The YAML writes nested join columns as paths; the probe lists the joins flat, so it needs aliases.
    from src.metric_view_generator import build_compile_probe_sql

    doc = {
        "source": "demo_catalog.src.lineitem",
        "joins": [
            {
                "name": "orders",
                "source": "demo_catalog.src.orders",
                "on": "source.l_orderkey = orders.o_orderkey",
                "joins": [
                    {
                        "name": "customer",
                        "source": "demo_catalog.src.customer",
                        "on": "orders.o_custkey = customer.c_custkey",
                        "joins": [
                            {
                                "name": "nation",
                                "source": "demo_catalog.src.nation",
                                "on": "customer.c_nationkey = nation.n_nationkey",
                            }
                        ],
                    }
                ],
            }
        ],
        "dimensions": [
            {"name": "c_mktsegment", "expr": "orders.customer.c_mktsegment"},
            {"name": "n_name", "expr": "orders.customer.nation.n_name"},
            {"name": "o_orderpriority", "expr": "orders.o_orderpriority"},
        ],
        "measures": [{"name": "revenue", "expr": "SUM(l_extendedprice * (1 - l_discount))"}],
    }
    sql = build_compile_probe_sql(doc)
    assert sql is not None
    assert "orders.customer.c_mktsegment" not in sql
    assert "customer.nation.n_name" not in sql
    assert "(customer.c_mktsegment) AS _c0" in sql
    assert "(nation.n_name) AS _c1" in sql
    assert "(orders.o_orderpriority) AS _c2" in sql
    assert "LEFT JOIN demo_catalog.src.nation AS nation" in sql


def test_compile_probe_keeps_references_that_are_not_join_paths():
    from src.metric_view_generator import _flatten_join_paths_for_probe

    names = {"orders", "customer"}
    assert _flatten_join_paths_for_probe("orders.customer.c_mktsegment", names) == "customer.c_mktsegment"
    # A three-part name whose qualifiers are not join names (for example a struct field path) is unchanged.
    assert _flatten_join_paths_for_probe("info.address.city", names) == "info.address.city"
    assert _flatten_join_paths_for_probe("customer.c_name", names) == "customer.c_name"
    assert _flatten_join_paths_for_probe("UPPER(orders.customer.c_name)", names) == "UPPER(customer.c_name)"
