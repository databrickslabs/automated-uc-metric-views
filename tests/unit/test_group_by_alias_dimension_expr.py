"""GROUP BY dimensions are emitted as column expressions, never as string literals.

A passthrough column's lineage resolves to its quoted leaf ('"o_orderpriority"'). The generator must emit it as a
column expression, not a Databricks SQL string literal: a literal would make the metric view dimension the constant
'o_orderpriority', and every query would group by a constant. Seeds match tests/fixtures seeds used by the e2e bundle.
"""

from __future__ import annotations

import pytest
from sqlglot import exp, parse_one

from src.ast_parser import parse_query
from src.measure_tokens import set_measure_token_key
from src.metric_view_generator import (
    BindingDropGenerationError,
    _build_skeleton,
    _dim_to_expr,
    _is_safe_lineage_sql_expr,
    _prepare_bindable_skeleton,
    _resolve_best_example_sql_context,
    build_compile_probe_sql,
    extract_spine,
)

S = "aumv_e2e_catalog.e2e_src"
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
}
CASES = [
    # (seed, source table, expected dimension tokens, dimension expr per token)
    ("orders_customer", f"{S}.orders", ["o_orderpriority"], {"o_orderpriority": "o_orderpriority"}),
    ("orders_case", f"{S}.orders", ["o_orderstatus"], {"o_orderstatus": "o_orderstatus"}),
    ("orders_aov", f"{S}.orders", ["o_orderpriority"], {"o_orderpriority": "o_orderpriority"}),
]


def _is_string_literal(expr: str) -> bool:
    try:
        tree = parse_one(expr, read="databricks")
    except Exception:
        return False
    return isinstance(tree, exp.Literal)


@pytest.fixture(autouse=True)
def _measure_key():
    set_measure_token_key("test-measure-token-key-0123456789abcdef")


@pytest.mark.parametrize("seed,primary,dims,expected", CASES)
def test_source_expression_has_no_quotes(seed, primary, dims, expected):
    lineage = parse_query(SEED_SQL[seed]).lineage_graph
    for dim in dims:
        sx = lineage.source_expression(dim)
        assert sx is not None
        assert '"' not in sx and "`" not in sx
        assert sx == expected[dim]


@pytest.mark.parametrize("seed,primary,dims,expected", CASES)
def test_dimension_expr_is_a_bare_column_not_a_literal(seed, primary, dims, expected):
    ctx = _resolve_best_example_sql_context(
        [SEED_SQL[seed]],
        [primary],
        dims,
        [],
        {},
        {},
    )
    for dim in dims:
        expr = _dim_to_expr(
            dim,
            {},
            ctx["lineage_graph"],
            ctx["expression_asts"],
            ctx["query_ast"],
        )
        assert not _is_string_literal(expr), f"{seed}: {dim} emitted as literal {expr!r}"
        assert expr == expected[dim]
        assert parse_one(expr, read="databricks").find(exp.Column) is not None


@pytest.mark.parametrize("seed,primary,dims,expected", CASES)
def test_prepared_skeleton_has_no_literal_dimension(seed, primary, dims, expected):
    pq = parse_query(SEED_SQL[seed])
    group = {
        "source_tables": [primary],
        "join_features": [],
        "dimensions": dims,
        "measures": ["SUM,o_totalprice"],
        "example_sql": SEED_SQL[seed],
    }
    spine = extract_spine(group)
    ctx = _resolve_best_example_sql_context(
        [SEED_SQL[seed]],
        spine["spine_tables"],
        spine["spine_dimensions"],
        spine["spine_measures"],
        {},
        {},
    )
    skeleton, _removed, _chosen = _prepare_bindable_skeleton(
        spine_tables=spine["spine_tables"],
        spine_joins=spine["spine_joins"],
        spine_dims=spine["spine_dimensions"],
        spine_measures=spine["spine_measures"],
        derived_expressions=ctx["derived_expressions"],
        expression_asts=ctx["expression_asts"],
        query_ast=pq.ast,
        lineage_graph=ctx["lineage_graph"],
        catalog_columns=None,
        catalog_column_types=None,
        comment="test",
        allow_unresolved_without_catalog=True,
        join_attributions=None,
        composed_expressions={},
    )
    assert skeleton["dimensions"], seed
    for d in skeleton["dimensions"]:
        assert not _is_string_literal(d["expr"]), f"{seed}: {d['name']} -> {d['expr']!r}"
        assert '"' not in d["expr"]


def test_safe_expr_rejects_double_quoted_identifier():
    assert _is_safe_lineage_sql_expr('"o_orderpriority"') is False
    assert _is_safe_lineage_sql_expr("o_orderpriority") is True


def test_literal_candidate_falls_through_to_the_token():
    # A derived expression that is only a literal is not a column; the dimension keeps its token instead.
    expr = _dim_to_expr("o_orderpriority", {"o_orderpriority": "'o_orderpriority'"}, None, None, None)
    assert expr == "o_orderpriority"


def test_generator_refuses_a_dimension_that_parses_to_a_literal():
    with pytest.raises(BindingDropGenerationError) as exc:
        _build_skeleton(
            primary_source=f"{S}.orders",
            spine_joins=[],
            spine_dims=["'o_orderpriority'"],
            spine_measures=[],
            derived_expressions={},
            comment="test",
        )
    assert exc.value.diagnostics["failure_code"] == "DIMENSION_IS_LITERAL"


def test_compile_probe_is_not_built_for_a_literal_dimension():
    doc = {
        "source": f"{S}.orders",
        "dimensions": [{"name": "p", "expr": "'o_orderpriority'"}],
        "measures": [{"name": "n", "expr": "COUNT(1)"}],
    }
    assert build_compile_probe_sql(doc) is None
