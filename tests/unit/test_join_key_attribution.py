"""Mining-time join key attribution: qualified, metadata-unique, ambiguous, self-join."""

from src.join_key_attribution import (
    attribute_join_keys,
    blocking_attributions,
    rollup_join_attributions,
)

ORDERS_COLS = ["orderkey", "custkey", "totalprice"]
CUSTOMER_COLS = ["custkey", "name", "nationkey"]
CATALOG = {"demo.tpch.orders": ORDERS_COLS, "demo.tpch.customer": CUSTOMER_COLS}


def test_a_qualified_same_name_keys_on_both_sides_resolve_to_their_aliases():
    sql = "SELECT o.totalprice FROM demo.tpch.orders o JOIN demo.tpch.customer c ON o.custkey = c.custkey"
    rows = attribute_join_keys(sql, CATALOG)
    assert len(rows) == 1
    row = rows[0]
    assert row["resolution"] == "qualified"
    assert (row["left_alias"], row["left_table"], row["left_column"]) == ("o", "demo.tpch.orders", "custkey")
    assert (row["right_alias"], row["right_table"], row["right_column"]) == ("c", "demo.tpch.customer", "custkey")
    assert blocking_attributions(rows) == []


def test_b_unqualified_names_unique_to_one_table_resolve_via_metadata():
    sql = "SELECT o.totalprice FROM demo.tpch.orders o JOIN demo.tpch.customer c ON orderkey = nationkey"
    rows = attribute_join_keys(sql, CATALOG)
    assert len(rows) == 1
    assert rows[0]["resolution"] == "metadata_unique"
    assert rows[0]["left_table"] == "demo.tpch.orders"
    assert rows[0]["right_table"] == "demo.tpch.customer"


def test_c_unqualified_name_in_two_in_scope_tables_is_ambiguous_and_blocks():
    sql = "SELECT o.totalprice FROM demo.tpch.orders o JOIN demo.tpch.customer c ON custkey = custkey"
    rows = attribute_join_keys(sql, CATALOG)
    assert len(rows) == 1
    row = rows[0]
    assert row["resolution"] == "ambiguous"
    assert row["left_table"] is None and row["right_table"] is None
    assert "ambiguous join key custkey between demo.tpch.customer, demo.tpch.orders" == row["detail"]
    assert blocking_attributions(rows) == rows


def test_d_self_join_by_alias_keeps_both_sides_distinct():
    sql = "SELECT e.name FROM demo.hr.employees e JOIN demo.hr.employees m ON e.manager_id = m.id"
    catalog = {"demo.hr.employees": ["id", "manager_id", "name"]}
    rows = attribute_join_keys(sql, catalog)
    assert len(rows) == 1
    row = rows[0]
    assert row["resolution"] == "qualified"
    assert row["left_alias"] == "e" and row["right_alias"] == "m"
    assert row["left_table"] == row["right_table"] == "demo.hr.employees"
    assert row["left_alias"] != row["right_alias"]


def test_d2_unqualified_key_in_self_join_is_ambiguous_not_guessed():
    sql = "SELECT e.name FROM demo.hr.employees e JOIN demo.hr.employees m ON manager_id = id"
    catalog = {"demo.hr.employees": ["id", "manager_id", "name"]}
    rows = attribute_join_keys(sql, catalog)
    assert rows[0]["resolution"] == "ambiguous"
    assert blocking_attributions(rows)


def test_unresolved_when_no_in_scope_table_owns_the_column():
    sql = "SELECT o.totalprice FROM demo.tpch.orders o JOIN demo.tpch.customer c ON o.custkey = c.missing_col"
    rows = attribute_join_keys(sql, CATALOG)  # customer metadata known and lacks missing_col
    assert rows[0]["resolution"] == "unresolved"
    assert rows[0]["detail"].startswith("unresolved join key")


def test_qualified_column_without_table_metadata_is_not_guessed_as_unresolved():
    """No metadata for the table means the explicit qualifier is accepted (cannot be disproved)."""
    sql = "SELECT o.totalprice FROM demo.tpch.orders o JOIN demo.tpch.customer c ON o.custkey = c.custkey"
    rows = attribute_join_keys(sql, {"demo.tpch.orders": ORDERS_COLS})
    assert rows[0]["resolution"] == "qualified"


def test_unknown_qualifier_is_unresolved():
    sql = "SELECT o.totalprice FROM demo.tpch.orders o JOIN demo.tpch.customer c ON x.custkey = c.custkey"
    rows = attribute_join_keys(sql, CATALOG)
    assert rows[0]["resolution"] == "unresolved"


def test_rollup_keeps_worst_resolution_and_counts_occurrences():
    qualified = attribute_join_keys(
        "SELECT 1 FROM demo.tpch.orders o JOIN demo.tpch.customer c ON o.custkey = c.custkey", CATALOG
    )
    ambiguous = attribute_join_keys(
        "SELECT 1 FROM demo.tpch.orders o JOIN demo.tpch.customer c ON custkey = custkey", CATALOG
    )
    rolled = rollup_join_attributions(qualified + qualified + ambiguous)
    assert len(rolled) == 2  # the ambiguous predicate has no qualified aliases, so it is its own edge
    counts = {r["resolution"]: r["occurrences"] for r in rolled}
    assert counts == {"qualified": 2, "ambiguous": 1}
