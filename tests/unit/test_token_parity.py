"""Token parity: a query gets the same mining tokens in discovery (raw SQL) and in the rewriter (normalized SQL).

Discovery mines the raw example. The rewriter normalizes it first (qualify, merge, GROUP BY ALL) and mines the
normalized text. A token that differs between the two would make a query that the view was built from miss its own
field. The property below runs over a list of shapes: derived tables, composed ratios, CASE and literals, COUNT
forms, date_trunc dimensions, quoted and mixed-case identifiers, ordinals and aliases in GROUP BY, joins and CTEs.
"""

from __future__ import annotations

import pytest

from src.ast_parser import parse_query
from src.measure_tokens import set_measure_token_key
from src.mv_query_rewriter import REWRITTEN, rewrite_example
from src.query_normalize import normalize_example
from src.spjg_extractor import outer_query_mining_tokens

set_measure_token_key("token-parity-test-key-0123456789")

ORDERS = "main.sales.orders"
CUSTOMER = "main.sales.customer"
MV = "main.metric_views.sales_mv"
CATALOG = {
    ORDERS: {"o_orderkey", "o_custkey", "o_totalprice", "o_orderdate", "o_orderstatus", "region", "amount"},
    CUSTOMER: {"c_custkey", "c_mktsegment"},
}

SHAPES = [
    ("derived_table_expression", f"SELECT t.region, SUM(t.amount * 2) AS s FROM {ORDERS} t GROUP BY t.region"),
    (
        "composed_ratio_with_case_and_count_distinct",
        f"SELECT o.region, SUM(CASE WHEN o.o_orderstatus = 'F' THEN o.o_totalprice ELSE 0 END) / "
        f"NULLIF(SUM(o.o_totalprice), 0) AS share, COUNT(DISTINCT o.o_custkey) AS customers "
        f"FROM {ORDERS} o GROUP BY o.region",
    ),
    (
        "composed_ratio_unqualified_with_count_literal",
        f"SELECT region, SUM(o_totalprice) / COUNT(1) AS avg_ticket FROM {ORDERS} GROUP BY region",
    ),
    (
        "composed_ratio_with_coalesce_and_decimal_literals",
        f"SELECT o.region, COALESCE(SUM(o.o_totalprice), 0) * 100.0 / NULLIF(SUM(o.amount), 0.0) AS pct "
        f"FROM {ORDERS} o GROUP BY o.region",
    ),
    (
        "case_measure_with_a_date_literal",
        f"SELECT o.region, SUM(CASE WHEN o.o_orderdate >= DATE '2025-01-01' THEN o.o_totalprice ELSE 0 END) AS late "
        f"FROM {ORDERS} o GROUP BY o.region",
    ),
    ("count_distinct_measure", f"SELECT o.region, COUNT(DISTINCT o.o_custkey) AS n FROM {ORDERS} o GROUP BY o.region"),
    (
        "count_star_and_count_of_literals",
        f"SELECT o.region, COUNT(*) AS a, COUNT(1) AS b, COUNT(0) AS c FROM {ORDERS} o GROUP BY o.region",
    ),
    (
        "date_trunc_dimension",
        f"SELECT DATE_TRUNC('MONTH', o.o_orderdate) AS m, SUM(o.o_totalprice) AS t FROM {ORDERS} o "
        "GROUP BY DATE_TRUNC('MONTH', o.o_orderdate)",
    ),
    (
        "date_trunc_lower_case_unit_by_ordinal",
        f"SELECT DATE_TRUNC('month', o.o_orderdate) AS m, SUM(o.o_totalprice) AS t FROM {ORDERS} o GROUP BY 1",
    ),
    (
        "literal_inside_a_group_by_expression",
        f"SELECT CASE WHEN o.o_orderdate >= DATE '2025-01-01' THEN 'late' ELSE 'early' END AS era, "
        f"SUM(o.o_totalprice) AS t FROM {ORDERS} o "
        "GROUP BY CASE WHEN o.o_orderdate >= DATE '2025-01-01' THEN 'late' ELSE 'early' END",
    ),
    (
        "quoted_identifiers",
        "SELECT `o`.`region` AS `r`, SUM(`o`.`o_totalprice`) AS `t` FROM `main`.`sales`.`orders` AS `o` "
        "GROUP BY `o`.`region`",
    ),
    ("mixed_case_identifiers", "SELECT O.REGION, sum(O.o_TOTALPRICE) AS T FROM MAIN.SALES.ORDERS O GROUP BY O.REGION"),
    ("group_by_ordinal", f"SELECT o.region, SUM(o.o_totalprice) AS t FROM {ORDERS} o GROUP BY 1"),
    ("group_by_alias", f"SELECT o.region AS r, SUM(o.o_totalprice) AS t FROM {ORDERS} o GROUP BY r"),
    (
        "cast_inside_a_composed_ratio",
        f"SELECT o.region, SUM(CAST(o.o_totalprice AS DECIMAL(10,2))) / COUNT(*) AS r FROM {ORDERS} o GROUP BY o.region",
    ),
    (
        "composed_ratio_across_a_join",
        f"SELECT c.c_mktsegment, SUM(o.o_totalprice) / SUM(o.o_totalprice * 0.5) AS r FROM {ORDERS} o "
        f"JOIN {CUSTOMER} c ON o.o_custkey = c.c_custkey GROUP BY c.c_mktsegment",
    ),
    (
        "lookup_dimension_across_a_join",
        f"SELECT c.c_mktsegment, SUM(o.o_totalprice) AS t FROM {ORDERS} o "
        f"JOIN {CUSTOMER} c ON o.o_custkey = c.c_custkey GROUP BY c.c_mktsegment",
    ),
    ("global_aggregate", f"SELECT SUM(o.o_totalprice * (1 - 0.1)) AS net FROM {ORDERS} o"),
    (
        "cte_wrapper",
        f"WITH x AS (SELECT region, o_totalprice FROM {ORDERS}) "
        "SELECT region, SUM(o_totalprice) AS t FROM x GROUP BY region",
    ),
    (
        "whitespace_and_line_breaks",
        f"SELECT o.region,\n  SUM(o.o_totalprice    *   2)  AS  t\nFROM {ORDERS} o\nGROUP BY o.region",
    ),
]


def _mined(sql: str) -> dict:
    return outer_query_mining_tokens(parse_query(sql), CATALOG)


def _tokens(mined: dict):
    return (
        [entry["token"] for entry in mined["dimensions"]],
        [(entry["token"], entry["feature"]) for entry in mined["measures"]],
    )


def _rewriter_tokens(sql: str):
    """The tokens the rewriter computes: normalize, re-parse the normalized text, then mine (as rewrite_example does)."""
    normalized, reason = normalize_example(parse_query(sql).ast, CATALOG)
    assert reason is None, reason
    return _tokens(_mined(normalized.sql(dialect="databricks")))


@pytest.mark.parametrize("name, sql", SHAPES, ids=[name for name, _ in SHAPES])
def test_raw_mining_tokens_equal_the_rewriter_tokens_after_normalization(name, sql):
    assert _rewriter_tokens(sql) == _tokens(_mined(sql))


def test_composed_and_count_forms_have_stable_tokens_under_rewriting():
    ratio = f"SELECT region, SUM(o_totalprice) / COUNT(1) AS r FROM {ORDERS} GROUP BY region"
    spelled = f"SELECT region, SUM(o_totalprice) / COUNT(*) AS r FROM {ORDERS} GROUP BY region"
    assert _tokens(_mined(ratio))[1][-1][0] == _rewriter_tokens(ratio)[1][-1][0]
    # COUNT(1) and COUNT(*) are the same measure, so the same composed token.
    assert _tokens(_mined(ratio))[1][-1][0] == _tokens(_mined(spelled))[1][-1][0]


def _field_map_from_raw_tokens(sql: str) -> dict:
    """A view whose fields are the raw-mined tokens of the query (what discovery would give its generator)."""
    mined = _mined(sql)
    field_map = {}
    for index, entry in enumerate(mined["dimensions"]):
        if entry["token"]:
            field_map[entry["token"]] = {"kind": "dimension", "name": f"d{index}", "expr": entry["expr"] or ""}
    for index, entry in enumerate(mined["measures"]):
        feature = str(entry.get("feature") or "")
        if entry["token"] is None or not feature:
            continue
        key = feature[len("A:func(") : -1] if feature.startswith("A:func(") else str(entry["token"])
        field_map[key] = {"kind": "measure", "name": f"m{index}", "expr": ""}
    return field_map


@pytest.mark.parametrize("name, sql", SHAPES, ids=[name for name, _ in SHAPES])
def test_every_shape_rewrites_onto_a_view_built_from_its_own_raw_tokens(name, sql):
    out = rewrite_example(sql, MV, _field_map_from_raw_tokens(sql), CATALOG)
    assert out["outcome"] == REWRITTEN, (name, out)
    assert "MEASURE(" in out["sql"]


def test_seeded_token_schema_version_matches_the_code():
    # A fresh install seeds the version the code mines with; an older install keeps its value and is warned.
    from backend.discovery_job_params import CONFIG_ONLY_DEFAULTS

    from src.discovery_constants import EXPECTED_TOKEN_SCHEMA_VERSION

    assert CONFIG_ONLY_DEFAULTS["token_schema_version"] == EXPECTED_TOKEN_SCHEMA_VERSION == "4"
