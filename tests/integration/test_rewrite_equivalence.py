"""Rewritten MEASURE() queries return the same results as the original SQL, on a real metric view."""

import pytest

from src.field_map import build_view_scope
from src.mv_query_rewriter import REWRITTEN, rewrite_example
from src.validation_engine import MATCH, MISMATCH, run_equivalence

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "order_year": {"kind": "dimension", "name": "order_year", "expr": "order_year"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
    "COUNT_DISTINCT,cust_id": {"kind": "measure", "name": "customers", "expr": "COUNT(DISTINCT cust_id)"},
}

ROWS = (
    "(1, 'EU', 'c1', 2025, 10.0), (2, 'EU', 'c2', 2025, 15.5), (3, 'EU', 'c1', 2026, 4.0), "
    "(4, 'US', 'c3', 2025, 30.0), (5, 'US', 'c3', 2026, 1.25), (6, 'APAC', 'c4', 2026, 7.0)"
)


@pytest.fixture
def sales(make_schema, sql_backend, catalog):
    schema = make_schema(catalog_name=catalog)
    orders = f"{schema.full_name}.orders"
    sql_backend.execute(
        f"CREATE TABLE {orders} AS SELECT * FROM VALUES {ROWS} AS t(order_id, region, cust_id, order_year, amount)"
    )
    yaml = (
        "version: 1.1\n"
        f"source: {orders}\n"
        "dimensions:\n"
        "  - name: region\n    expr: region\n"
        "  - name: order_year\n    expr: order_year\n"
        "measures:\n"
        "  - name: total_amount\n    expr: SUM(amount)\n"
        "  - name: customers\n    expr: COUNT(DISTINCT cust_id)\n"
    )
    view = f"{schema.full_name}.sales_metrics"
    sql_backend.execute(f"CREATE OR REPLACE VIEW {view} WITH METRICS LANGUAGE YAML AS $$\n{yaml}$$")
    return orders, view, build_view_scope(yaml)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region, SUM(amount) AS total FROM {orders} GROUP BY region",
        "SELECT region, order_year, COUNT(DISTINCT cust_id) AS buyers FROM {orders} "
        "WHERE order_year >= 2025 GROUP BY region, order_year",
        "SELECT SUM(amount) AS total FROM {orders} WHERE region = 'EU'",
        "SELECT region, SUM(amount) AS total FROM {orders} GROUP BY region HAVING SUM(amount) > 20",
        "SELECT region FROM {orders} GROUP BY region HAVING COUNT(DISTINCT cust_id) >= 2",
    ],
)
def test_rewritten_query_matches_the_original(sales, executor, sql):
    orders, view, scope = sales
    original = sql.format(orders=orders)
    rewrite = rewrite_example(original, view, FIELD_MAP, view_scope=scope)
    assert rewrite["outcome"] == REWRITTEN, rewrite
    result = run_equivalence(executor, original, rewrite["sql"])
    assert result["outcome"] == MATCH, result


def test_a_wrong_measure_mapping_is_a_mismatch(sales, executor):
    orders, view, scope = sales
    wrong = {**FIELD_MAP, "SUM,amount": {"kind": "measure", "name": "customers", "expr": "COUNT(DISTINCT cust_id)"}}
    original = f"SELECT region, SUM(amount) AS total FROM {orders} GROUP BY region"
    rewrite = rewrite_example(original, view, wrong, view_scope=scope)
    assert rewrite["outcome"] == REWRITTEN
    assert run_equivalence(executor, original, rewrite["sql"])["outcome"] == MISMATCH
