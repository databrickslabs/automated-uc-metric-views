"""Column bindings through nested joins (orders -> customer -> nation) are kept, not removed.

_validate_column_bindings searches every join level, so a dimension on a nested table
(customer.c_mktsegment) binds and is kept. Otherwise the create refuses the view with
"Some fields reference columns that do not exist in their source tables".
"""

from __future__ import annotations

from src.metric_view_generator import _iter_join_tree, _validate_column_bindings

SOURCE = "demo_catalog.e2e_src.lineitem"
COLUMNS = {
    "demo_catalog.e2e_src.lineitem": {"l_orderkey", "l_extendedprice", "l_discount"},
    "demo_catalog.e2e_src.orders": {"o_orderkey", "o_custkey", "o_orderpriority"},
    "demo_catalog.e2e_src.customer": {"c_custkey", "c_nationkey", "c_mktsegment"},
    "demo_catalog.e2e_src.nation": {"n_nationkey", "n_name"},
}


def _nested_doc():
    return {
        "source": SOURCE,
        "joins": [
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
        ],
        "dimensions": [
            {"name": "c_mktsegment", "expr": "customer.c_mktsegment"},
            {"name": "n_name", "expr": "nation.n_name"},
        ],
        "measures": [{"name": "revenue", "expr": "SUM(l_extendedprice * (1 - l_discount))"}],
    }


def test_iter_join_tree_is_pre_order_over_nested_joins():
    names = [j["name"] for j in _iter_join_tree(_nested_doc()["joins"])]
    assert names == ["orders", "customer", "nation"]


def test_nested_dimension_columns_are_not_removed():
    doc, removed = _validate_column_bindings(
        _nested_doc(),
        None,
        None,
        [SOURCE],
        catalog_columns=COLUMNS,
        catalog_column_types=None,
    )
    assert removed == []
    assert {d["name"] for d in doc["dimensions"]} == {"c_mktsegment", "n_name"}
