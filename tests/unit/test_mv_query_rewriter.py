import pytest

from src.ast_parser import parse_query
from src.mv_query_rewriter import NOT_COVERED, REWRITTEN, rewrite_example, strip_order_and_limit
from src.spjg_extractor import outer_query_mining_tokens

MV = "main.metric_views.sales_mv"

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "year": {"kind": "dimension", "name": "year", "expr": "year"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
    "COUNT_DISTINCT,cust_id": {"kind": "measure", "name": "customers", "expr": "COUNT(DISTINCT cust_id)"},
}


def test_rewrites_grouped_query_onto_measure_with_alias_and_literals():
    out = rewrite_example(
        "SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE year = 2025 GROUP BY region",
        MV,
        FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert out["sql"] == (
        "SELECT region, MEASURE(total_amount) AS total FROM main.metric_views.sales_mv WHERE year = 2025 GROUP BY ALL"
    )
    assert out["dimensions"] == ["region"]
    assert out["measures"] == ["total_amount"]


def test_projection_order_and_qualified_columns_map_to_names():
    out = rewrite_example(
        "SELECT SUM(amount) AS total, o.region FROM main.sales.orders o "
        "WHERE o.region = 'EU' AND o.year = 2025 GROUP BY o.region",
        MV,
        FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert out["sql"].startswith("SELECT MEASURE(total_amount) AS total, region FROM main.metric_views.sales_mv")
    assert "WHERE region = 'EU' AND year = 2025" in out["sql"]
    assert out["sql"].endswith("GROUP BY ALL")


def test_count_distinct_maps_through_its_own_token():
    out = rewrite_example(
        "SELECT region, COUNT(DISTINCT cust_id) AS c FROM main.sales.orders GROUP BY region",
        MV,
        FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert "MEASURE(customers) AS c" in out["sql"]


def test_group_column_not_projected_uses_explicit_group_by():
    out = rewrite_example(
        "SELECT SUM(amount) AS total FROM main.sales.orders GROUP BY region",
        MV,
        FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert out["sql"].endswith("GROUP BY region")
    assert "GROUP BY ALL" not in out["sql"]


def test_order_by_and_limit_are_kept_in_the_snippet():
    out = rewrite_example(
        "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region ORDER BY total DESC LIMIT 5",
        MV,
        FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert out["sql"].endswith("GROUP BY ALL ORDER BY total DESC LIMIT 5")
    assert "top rows agree" in out["note"]


def test_literals_are_kept_untouched():
    out = rewrite_example(
        "SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE year IN (2024, 2025) AND region <> 'X' GROUP BY region",
        MV,
        FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert "year IN (2024, 2025)" in out["sql"]
    assert "region <> 'X'" in out["sql"]


def _not_covered(sql, field_map=FIELD_MAP):
    out = rewrite_example(sql, MV, field_map)
    assert out["outcome"] == NOT_COVERED, out
    assert out["sql"] is None
    return out["reason"]


def test_union_is_not_covered():
    reason = _not_covered(
        "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region "
        "UNION ALL SELECT region, SUM(amount) FROM main.sales.returns GROUP BY region"
    )
    assert "UNION" in reason


HAVING_BASE = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region HAVING "


@pytest.mark.parametrize(
    "condition,expected",
    [
        # Every aggregate reads its measure with MEASURE(), projected or not, and an output alias reads the same.
        ("SUM(amount) > 10", "HAVING MEASURE(total_amount) > 10"),
        ("total > 10", "HAVING MEASURE(total_amount) > 10"),
        ("COUNT(DISTINCT cust_id) > 3", "HAVING MEASURE(customers) > 3"),
        # A composed condition maps each aggregate on its own.
        ("SUM(amount) / COUNT(DISTINCT cust_id) > 2", "HAVING MEASURE(total_amount) / MEASURE(customers) > 2"),
        # A grouped dimension maps to its name.
        ("region <> 'EU' AND SUM(amount) > 10", "HAVING region <> 'EU' AND MEASURE(total_amount) > 10"),
    ],
)
def test_having_is_rewritten_onto_measures_and_dimensions(condition, expected):
    out = rewrite_example(HAVING_BASE + condition, MV, FIELD_MAP)
    assert out["outcome"] == REWRITTEN, out
    assert out["sql"].endswith("GROUP BY ALL " + expected), out["sql"]


@pytest.mark.parametrize(
    "condition,reason",
    [
        ("MAX(amount) > 5", "HAVING aggregate not in the metric view"),
        ("SUM(amount) > (SELECT 1)", "subquery in HAVING is not rewritten"),
        ("year > 2020", "HAVING column is not a dimension of the query"),
    ],
)
def test_having_that_the_view_cannot_answer_is_not_covered(condition, reason):
    assert reason in _not_covered(HAVING_BASE + condition)


def test_no_group_by_without_an_aggregate_is_not_covered():
    reason = _not_covered("SELECT region FROM main.sales.orders")
    assert "GROUP BY" in reason


def test_global_aggregate_is_one_measure_row_without_group_by():
    out = rewrite_example("SELECT SUM(amount) AS total FROM main.sales.orders", MV, FIELD_MAP)
    assert out["outcome"] == REWRITTEN
    assert out["sql"] == "SELECT MEASURE(total_amount) AS total FROM main.metric_views.sales_mv"
    assert out["dimensions"] == [] and out["note"] is None


def test_group_by_all_resolves_to_the_non_aggregate_projections():
    out = rewrite_example("SELECT region, SUM(amount) AS t FROM main.sales.orders GROUP BY ALL", MV, FIELD_MAP)
    assert out["outcome"] == REWRITTEN
    assert out["sql"] == "SELECT region, MEASURE(total_amount) AS t FROM main.metric_views.sales_mv GROUP BY ALL"


def test_distinct_is_not_covered():
    reason = _not_covered("SELECT DISTINCT region, SUM(amount) AS t FROM main.sales.orders GROUP BY region")
    assert "DISTINCT" in reason


def test_dimension_missing_from_field_map_is_not_covered():
    reason = _not_covered("SELECT channel, SUM(amount) AS t FROM main.sales.orders GROUP BY channel")
    assert "dimension not in the metric view" in reason and "channel" in reason


def test_measure_missing_from_field_map_is_not_covered():
    reason = _not_covered("SELECT region, AVG(amount) AS t FROM main.sales.orders GROUP BY region")
    assert "measure not in the metric view" in reason


def test_filter_column_missing_from_field_map_is_not_covered():
    reason = _not_covered(
        "SELECT region, SUM(amount) AS t FROM main.sales.orders WHERE channel = 'web' GROUP BY region"
    )
    assert "filter column not exposed as a plain dimension" in reason and "channel" in reason


def test_filter_is_not_mapped_onto_a_derived_dimension_of_the_same_column():
    # The month dimension carries the o_orderdate token, but a day-level filter on the raw
    # column must not be rewritten onto the truncated value.
    field_map = dict(FIELD_MAP)
    field_map["o_orderdate"] = {
        "kind": "dimension",
        "name": "order_month",
        "expr": "DATE_TRUNC('MONTH', o_orderdate)",
    }
    out = rewrite_example(
        "SELECT region, SUM(amount) AS t FROM main.sales.orders WHERE o_orderdate >= '2026-01-15' GROUP BY region",
        MV,
        field_map,
    )
    assert out["outcome"] == NOT_COVERED
    assert "plain dimension" in out["reason"] and "o_orderdate" in out["reason"]


def test_filter_maps_onto_a_qualified_plain_dimension():
    field_map = dict(FIELD_MAP)
    field_map["n_name"] = {"kind": "dimension", "name": "nation_name", "expr": "customer.nation.n_name"}
    out = rewrite_example(
        "SELECT region, SUM(amount) AS t FROM main.sales.orders WHERE n_name = 'FRANCE' GROUP BY region",
        MV,
        field_map,
    )
    assert out["outcome"] == REWRITTEN
    assert "WHERE nation_name = 'FRANCE'" in out["sql"]


def test_subquery_in_where_is_not_covered():
    reason = _not_covered(
        "SELECT region, SUM(amount) AS t FROM main.sales.orders "
        "WHERE year IN (SELECT year FROM main.sales.years) GROUP BY region"
    )
    assert "subquery" in reason


def test_aggregate_mixed_with_arithmetic_is_not_covered():
    reason = _not_covered("SELECT region, SUM(amount) + 1 AS t FROM main.sales.orders GROUP BY region")
    assert "mixes an aggregate" in reason


RATIO_SQL = "SELECT region, SUM(amount) / COUNT(*) AS aov FROM main.sales.orders GROUP BY region"


def _composed_token(sql):
    entries = outer_query_mining_tokens(parse_query(sql))["measures"]
    return next(e["token"] for e in entries if str(e.get("feature") or "").startswith("C:compose("))


def test_composed_projection_maps_to_measure_reference_with_alias():
    field_map = {
        **FIELD_MAP,
        _composed_token(RATIO_SQL): {"kind": "measure", "name": "avg_ticket", "expr": "SUM(amount) / COUNT(1)"},
    }
    out = rewrite_example(RATIO_SQL, MV, field_map)
    assert out["outcome"] == REWRITTEN
    assert out["sql"] == ("SELECT region, MEASURE(avg_ticket) AS aov FROM main.metric_views.sales_mv GROUP BY ALL")
    assert out["measures"] == ["avg_ticket"]


def test_composed_and_plain_projections_keep_their_order():
    sql = "SELECT SUM(amount) AS total, region, SUM(amount) / COUNT(*) AS aov FROM main.sales.orders GROUP BY region"
    field_map = {
        **FIELD_MAP,
        _composed_token(sql): {"kind": "measure", "name": "avg_ticket", "expr": "SUM(amount) / COUNT(1)"},
    }
    out = rewrite_example(sql, MV, field_map)
    assert out["outcome"] == REWRITTEN
    assert out["sql"].startswith(
        "SELECT MEASURE(total_amount) AS total, region, MEASURE(avg_ticket) AS aov FROM main.metric_views.sales_mv"
    )


def test_composed_projection_not_in_metric_view_is_not_covered():
    out = rewrite_example(RATIO_SQL, MV, FIELD_MAP)
    assert out["outcome"] == NOT_COVERED
    assert out["reason"].startswith("measure token not found (if discovery and the app use different token keys")


def test_having_on_a_projected_composed_ratio_reads_its_composed_measure():
    sql = RATIO_SQL + " HAVING SUM(amount) / COUNT(*) > 2"
    field_map = {
        **FIELD_MAP,
        _composed_token(RATIO_SQL): {"kind": "measure", "name": "avg_ticket", "expr": "SUM(amount) / COUNT(1)"},
    }
    out = rewrite_example(sql, MV, field_map)
    assert out["outcome"] == REWRITTEN, out
    assert out["sql"] == (
        "SELECT region, MEASURE(avg_ticket) AS aov FROM main.metric_views.sales_mv GROUP BY ALL "
        "HAVING MEASURE(avg_ticket) > 2"
    )


def test_having_on_a_global_aggregate_keeps_no_grouping():
    out = rewrite_example("SELECT SUM(amount) AS t FROM main.sales.orders HAVING SUM(amount) > 10", MV, FIELD_MAP)
    assert out["outcome"] == REWRITTEN, out
    assert out["sql"] == (
        "SELECT MEASURE(total_amount) AS t FROM main.metric_views.sales_mv HAVING MEASURE(total_amount) > 10"
    )


def test_having_keeps_a_coalesce_around_the_measure():
    out = rewrite_example(HAVING_BASE + "COALESCE(SUM(amount), 0) > 10", MV, FIELD_MAP)
    assert out["outcome"] == REWRITTEN, out
    assert out["sql"].endswith("HAVING COALESCE(MEASURE(total_amount), 0) > 10")


def test_having_on_a_defaulted_projection_keeps_its_coalesce():
    sql = (
        "SELECT region, COALESCE(SUM(amount), 0) AS t FROM main.sales.orders GROUP BY region "
        "HAVING COALESCE(SUM(amount), 0) > 10"
    )
    out = rewrite_example(sql, MV, FIELD_MAP)
    assert out["outcome"] == REWRITTEN, out
    assert out["sql"] == (
        "SELECT region, COALESCE(MEASURE(total_amount), 0) AS t FROM main.metric_views.sales_mv GROUP BY ALL "
        "HAVING COALESCE(MEASURE(total_amount), 0) > 10"
    )


def test_having_measures_are_not_reported_as_projected_measures():
    out = rewrite_example(HAVING_BASE + "COUNT(DISTINCT cust_id) > 3", MV, FIELD_MAP)
    assert out["measures"] == ["total_amount"]


def test_window_in_having_is_not_covered():
    assert "window function in HAVING" in _not_covered(HAVING_BASE + "SUM(amount) > SUM(SUM(amount)) OVER ()")


def test_having_mining_tokens_follow_the_having_aggregates():
    parsed = parse_query(HAVING_BASE + "COUNT(DISTINCT cust_id) > 3 AND MAX(amount) > 1")
    entries = outer_query_mining_tokens(parsed)["having_measures"]
    assert [e["feature"] for e in entries] == ["A:func(COUNT_DISTINCT,cust_id)", "A:func(MAX,amount)"]


def test_composed_projection_with_window_is_not_covered():
    reason = _not_covered("SELECT region, SUM(amount) / COUNT(*) OVER () AS aov FROM main.sales.orders GROUP BY region")
    assert "window" in reason


def test_projection_that_is_not_grouped_is_not_covered():
    reason = _not_covered("SELECT region, year, SUM(amount) AS t FROM main.sales.orders GROUP BY region")
    assert "not a GROUP BY expression" in reason


def test_unparseable_sql_is_not_covered():
    reason = _not_covered("SELECT FROM WHERE GROUP")
    assert "parse" in reason


def test_strip_order_and_limit_keeps_the_rest():
    stripped = strip_order_and_limit("SELECT region, SUM(amount) FROM t GROUP BY region ORDER BY 1 LIMIT 3")
    assert stripped == "SELECT region, SUM(amount) FROM t GROUP BY region"


def test_keyed_token_miss_names_the_token_key_hint_without_key_material():
    from src.mv_query_rewriter import NOT_COVERED, rewrite_example

    sql = "SELECT o_orderpriority, SUM(o_totalprice) / COUNT(*) AS aov FROM main.sales.orders GROUP BY o_orderpriority"
    field_map = {"o_orderpriority": {"kind": "dimension", "name": "o_orderpriority", "expr": "o_orderpriority"}}
    catalog = {"main.sales.orders": {"o_orderpriority", "o_totalprice"}}
    result = rewrite_example(sql, "cat.sch.mv", field_map, catalog)
    assert result["outcome"] == NOT_COVERED
    assert result["reason"].startswith(
        "measure token not found (if discovery and the app use different token keys, re-run discovery)"
    )
    assert "#" not in result["reason"]


# ---- filter and order dimensions, grouping labels ----------------------------------------------------------------

FILTER_FIELD_MAP = {
    "o_orderstatus": {"kind": "dimension", "name": "order_status", "expr": "o_orderstatus"},
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
}


def test_where_filter_on_a_column_mapped_to_a_filter_dimension_is_rewritten_onto_that_dimension():
    out = rewrite_example(
        "SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE o_orderstatus = 'F' GROUP BY region",
        MV,
        FILTER_FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert "WHERE order_status = 'F'" in out["sql"]


def test_where_filter_on_a_column_outside_the_view_stays_not_covered():
    out = rewrite_example(
        "SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE ship_mode = 'AIR' GROUP BY region",
        MV,
        FILTER_FIELD_MAP,
    )
    assert out["outcome"] == NOT_COVERED
    assert "filter column not exposed as a plain dimension" in out["reason"]


def test_order_by_a_qualified_grouped_filter_dimension_that_is_not_projected_maps_to_its_dimension_name():
    # The ORDER BY text (o.o_orderstatus) differs from the grouped expression, so it maps through the column's
    # filter dimension rather than the grouping text.
    out = rewrite_example(
        "SELECT SUM(amount) AS total FROM main.sales.orders o GROUP BY o_orderstatus ORDER BY o.o_orderstatus DESC",
        MV,
        FILTER_FIELD_MAP,
    )
    assert out["outcome"] == REWRITTEN
    assert "GROUP BY order_status ORDER BY order_status DESC" in out["sql"]


@pytest.mark.parametrize(
    "grouping, label",
    [
        ("GROUP BY ROLLUP(region)", "ROLLUP"),
        ("GROUP BY GROUPING SETS ((region), ())", "GROUPING SETS"),
        # The extension sits nested inside a GROUPING SETS list: the label names the nested ROLLUP.
        ("GROUP BY region, GROUPING SETS ((region), ROLLUP(year))", "ROLLUP"),
    ],
)
def test_grouping_extension_is_named_even_when_nested_inside_another_grouping_expression(grouping, label):
    out = rewrite_example(
        f"SELECT region, SUM(amount) AS total FROM main.sales.orders {grouping}",
        MV,
        FILTER_FIELD_MAP,
    )
    assert out["outcome"] == NOT_COVERED
    assert out["reason"].startswith(f"{label} is not rewritten")
