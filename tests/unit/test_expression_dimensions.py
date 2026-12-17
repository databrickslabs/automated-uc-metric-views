"""GROUP BY expression dimensions: tokens, mining to spine to YAML, downstream rules, rewriter and planner.

A deterministic scalar GROUP BY expression (date_trunc('MONTH', o_orderdate), a CASE bucket) is a dimension. Its token
is keyed like a derived measure token (leaf columns, then an HMAC digest of the normalized expression), so the same
expression gets the same token under any alias, case or spacing, and a literal never shows in clear. The generator
emits the expression, qualified to the view's join aliases. Non-deterministic, aggregate, window and subquery
expressions keep an EXPR(class) skeleton and stay downstream.

The TPC-H fixture catalog and the warehouse fake come from tests/test_fan_trap_grain.py.
"""

import pytest
from sqlglot import parse_one

from src.ast_parser import parse_query
from src.field_map import build_field_map
from src.join_cardinality import (
    MODE_STRICT,
    check_joins_against_warehouse,
    classify_joins_against_warehouse,
)
from src.materialization_planner import plan_grains, timestamp_dimension_tokens
from src.measure_grain import FAN_OUT_DIMENSION
from src.measure_tokens import (
    expression_dimension_token,
    is_expression_skeleton_token,
    is_keyed_expression_token,
    set_measure_token_key,
)
from src.metric_view_generator import (
    _doc_to_yaml,
    _prepare_bindable_skeleton,
    _resolve_best_example_sql_context,
)
from src.mv_query_rewriter import NOT_COVERED, REWRITTEN, rewrite_example
from src.pattern_merger import _filter_group_schema_compat
from src.spine_extractor import extract_spine
from src.spjg_extractor import extract_spjg, outer_query_mining_tokens
from tests.unit.test_fan_trap_grain import LINEITEM, ORDERS, TPCH, WarehouseFake

MV = "main.metric_views.orders_mv"
TEST_KEY = "test-measure-token-key-0123456789abcdef"  # the key tests/conftest.py installs for the whole session


@pytest.fixture(autouse=True)
def _restore_token_key():
    yield
    set_measure_token_key(TEST_KEY)


def _dim_token(sql: str) -> str:
    """Token of the first GROUP BY dimension of one example, as mining computes it."""
    return outer_query_mining_tokens(parse_query(sql))["dimensions"][0]["token"]


def _grouped(expr: str, select: str = "COUNT(*) AS n", table: str = ORDERS, alias: str = "o") -> str:
    return f"SELECT {expr}, {select} FROM {table} {alias} GROUP BY {expr}"


def _features(sql: str):
    return extract_spjg(parse_query(sql)).feature_vector


def _generate(sql: str):
    """Mining to spine to skeleton for one example, as the generator runs it (TPC-H catalog, strict joins)."""
    feats = _features(sql)
    group = {
        "source_tables": [f[len("J:table(") : -1] for f in feats if f.startswith("J:table(")],
        "join_features": [f for f in feats if f.startswith("J:join(")],
        "dimensions": [f[len("G:dim(") : -1] for f in feats if f.startswith("G:dim(")],
        "measures": [f[len("A:func(") : -1] for f in feats if f.startswith("A:func(")],
        "example_sql": sql,
    }
    spine = extract_spine(group)
    tables = spine["spine_tables"]
    ctx = _resolve_best_example_sql_context(
        [sql],
        tables,
        spine["spine_dimensions"],
        spine["spine_measures"],
        {},
        {},
    )
    warehouse = WarehouseFake(duplicate_tables=(LINEITEM,))
    cache: dict = {}

    def cardinality_check(joins, candidate=None):
        problems = check_joins_against_warehouse(
            joins,
            warehouse.execute_fetchall,
            mode=MODE_STRICT,
            cache=cache,
            primary_source=candidate,
        )
        return problems[0] if problems else None

    def hop_directions(joins, candidate):
        records = classify_joins_against_warehouse(
            joins,
            warehouse.execute_fetchall,
            primary_source=candidate,
            cache=cache,
        )
        return {r["join"]: r["direction"] for r in records if r["direction"]}

    skeleton, removed, chosen = _prepare_bindable_skeleton(
        spine_tables=tables,
        spine_joins=spine["spine_joins"],
        spine_dims=spine["spine_dimensions"],
        spine_measures=spine["spine_measures"],
        derived_expressions=ctx["derived_expressions"],
        expression_asts=ctx["expression_asts"],
        query_ast=ctx["query_ast"],
        lineage_graph=ctx["lineage_graph"],
        catalog_columns=TPCH,
        catalog_column_types=None,
        comment="expression dimensions",
        allow_unresolved_without_catalog=False,
        cardinality_check=cardinality_check,
        hop_directions=hop_directions,
        one_to_many_supported=lambda: True,
    )
    return skeleton, removed, chosen


def _dimension(skeleton, token_prefix: str):
    hits = [d for d in skeleton["dimensions"] if str(d.get("_token", "")).startswith(token_prefix)]
    assert len(hits) == 1, [d.get("_token") for d in skeleton["dimensions"]]
    return hits[0]


# ---- token stability and distinctness ----------------------------------------------------------------


def test_alias_case_and_spacing_do_not_change_the_token():
    base = _dim_token(_grouped("date_trunc('MONTH', o.o_orderdate)"))
    assert is_keyed_expression_token(base)
    assert base.startswith("o_orderdate#")
    variants = [
        _grouped("DATE_TRUNC('month', O.O_ORDERDATE)", alias="O"),
        _grouped("date_trunc( 'MONTH' ,o.o_orderdate )"),
        _grouped("date_trunc('MONTH', `o`.`o_orderdate`)"),
    ]
    for sql in variants:
        assert _dim_token(sql) == base, sql


def test_function_name_case_does_not_change_the_token():
    # DATE_PART is not a sqlglot class, so it stays an anonymous call and would keep its written case.
    lower = _dim_token(_grouped("date_part('month', o.o_orderdate)"))
    upper = _dim_token(_grouped("DATE_PART('month', o.o_orderdate)"))
    assert is_keyed_expression_token(lower)
    assert lower == upper


def test_the_projection_alias_is_not_part_of_the_token():
    named = (
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, COUNT(*) AS n FROM {ORDERS} o "
        f"GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    other = (
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS m, COUNT(*) AS n FROM {ORDERS} o "
        f"GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    assert _dim_token(named) == _dim_token(other) == _dim_token(_grouped("date_trunc('MONTH', o.o_orderdate)"))


def test_month_and_day_and_different_columns_get_different_tokens():
    month = _dim_token(_grouped("date_trunc('MONTH', o.o_orderdate)"))
    day = _dim_token(_grouped("date_trunc('DAY', o.o_orderdate)"))
    other_column = _dim_token(_grouped("date_trunc('MONTH', o.o_totalprice)"))
    assert len({month, day, other_column}) == 3
    assert day.startswith("o_orderdate#") and other_column.startswith("o_totalprice#")


def test_a_literal_change_gives_a_different_token_and_never_shows_in_clear():
    big = _dim_token(_grouped("CASE WHEN o.o_totalprice > 1000 THEN 'big' ELSE 'small' END"))
    huge = _dim_token(_grouped("CASE WHEN o.o_totalprice > 1000 THEN 'huge' ELSE 'small' END"))
    threshold = _dim_token(_grouped("CASE WHEN o.o_totalprice > 2000 THEN 'big' ELSE 'small' END"))
    assert len({big, huge, threshold}) == 3
    assert "big" not in big and "small" not in big and "1000" not in big


def test_the_digest_is_keyed_so_another_key_gives_another_token():
    sql = _grouped("date_trunc('MONTH', o.o_orderdate)")
    keyed = _dim_token(sql)
    set_measure_token_key("another-deployment-key-0123456789")
    assert _dim_token(sql) != keyed
    set_measure_token_key(TEST_KEY)
    assert _dim_token(sql) == keyed


def test_deterministic_expressions_are_keyed_and_the_others_are_skeletons():
    for expr in (
        "current_date()",
        "now()",
        "rand()",
        "uuid()",
        "date_trunc('DAY', now())",
        "monotonically_increasing_id()",
    ):
        token = _dim_token(_grouped(expr))
        assert is_expression_skeleton_token(token), (expr, token)
        assert not is_keyed_expression_token(token), (expr, token)
    keyed = _dim_token(_grouped("date_trunc('MONTH', o.o_orderdate)"))
    assert is_keyed_expression_token(keyed)


def test_expression_dimension_token_rejects_aggregates_windows_subqueries_and_udfs():
    for sql in (
        "SUM(o_totalprice)",
        "ROW_NUMBER() OVER (ORDER BY o_orderdate)",
        "(SELECT MAX(o_orderdate) FROM cat.sch.orders)",
        "my_udf(o_orderdate)",
        "1 + 1",
    ):
        node = parse_one(sql, read="databricks")
        assert expression_dimension_token(node) is None, sql


# ---- mining to spine to YAML ------------------------------------------------------------------------


def test_date_trunc_on_an_orders_source_is_emitted_as_a_named_dimension():
    skeleton, removed, chosen = _generate(
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    assert chosen == ORDERS and removed == []
    dim = _dimension(skeleton, "o_orderdate#")
    assert dim["name"] == "order_month"
    assert dim["expr"] == "DATE_TRUNC('MONTH', o_orderdate)"
    assert "expr: DATE_TRUNC('MONTH', o_orderdate)" in _doc_to_yaml(skeleton)


def test_unaliased_truncation_is_named_column_and_unit():
    skeleton, _removed, _chosen = _generate(
        f"SELECT date_trunc('MONTH', o.o_orderdate), SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    assert _dimension(skeleton, "o_orderdate#")["name"] == "o_orderdate_month"


def test_date_trunc_through_a_join_is_qualified_to_the_join_alias():
    # lineitem is the source (its SUM is a plain measure); orders is a many_to_one lookup that the dimension reads.
    skeleton, removed, chosen = _generate(
        f"SELECT date_trunc('MONTH', orders.o_orderdate) AS order_month, SUM(l.l_extendedprice) AS revenue "
        f"FROM {LINEITEM} l JOIN {ORDERS} orders ON l.l_orderkey = orders.o_orderkey "
        f"GROUP BY date_trunc('MONTH', orders.o_orderdate)"
    )
    assert chosen == LINEITEM and removed == []
    dim = _dimension(skeleton, "o_orderdate#")
    assert dim["expr"] == "DATE_TRUNC('MONTH', orders.o_orderdate)"
    field = build_field_map(skeleton)[dim["_token"]]
    assert field["owner_table"] == ORDERS
    assert field["grain"] == "orders"


def test_case_bucket_is_kept_and_round_trips():
    expr = "CASE WHEN o_totalprice > 1000 THEN 'big' ELSE 'small' END"
    skeleton, removed, _chosen = _generate(
        f"SELECT CASE WHEN o.o_totalprice > 1000 THEN 'big' ELSE 'small' END AS bucket, COUNT(*) AS n "
        f"FROM {ORDERS} o GROUP BY CASE WHEN o.o_totalprice > 1000 THEN 'big' ELSE 'small' END"
    )
    assert removed == []
    dim = _dimension(skeleton, "o_totalprice#")
    assert dim["name"] == "bucket"
    assert dim["expr"] == expr
    assert parse_one(dim["expr"], read="databricks").sql(dialect="databricks") == parse_one(
        expr, read="databricks"
    ).sql(dialect="databricks")


def test_non_deterministic_expression_stays_downstream():
    sql = _grouped("current_date()", select="SUM(o.o_totalprice) AS revenue")
    feats = _features(sql)
    group = {
        "source_tables": [ORDERS],
        "join_features": [],
        "dimensions": [f[len("G:dim(") : -1] for f in feats if f.startswith("G:dim(")],
        "measures": ["SUM,o_totalprice"],
        "example_sql": sql,
    }
    spine = extract_spine(group)
    assert spine["spine_dimensions"] == []
    assert is_expression_skeleton_token(spine["downstream_dimensions"][0])
    assert "GROUP BY expression" in spine["downstream_notes"]
    skeleton, _removed, _chosen = _generate(sql)
    assert skeleton["dimensions"] == []


def test_expression_dimension_on_a_one_to_many_table_is_refused_like_a_plain_dimension():
    # orders is the source (SUM of its price); lineitem repeats each order, so its dimension would fan out.
    skeleton, _removed, chosen = _generate(
        f"SELECT date_trunc('MONTH', l.l_shipdate) AS ship_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o JOIN {LINEITEM} l ON o.o_orderkey = l.l_orderkey "
        f"GROUP BY date_trunc('MONTH', l.l_shipdate)"
    )
    assert chosen == ORDERS
    assert not [d for d in skeleton["dimensions"] if str(d.get("_token", "")).startswith("l_shipdate#")]
    codes = [r["code"] for r in skeleton.get("_grain_refusals", [])]
    assert FAN_OUT_DIMENSION in codes


def test_a_keyed_dimension_passes_the_merge_filter_and_a_skeleton_stays_downstream():
    token = _dim_token(_grouped("date_trunc('MONTH', o.o_orderdate)"))
    kept = _filter_group_schema_compat(
        [ORDERS],
        [token, "EXPR(CURRENTDATE)"],
        [],
        catalog_columns={ORDERS: {"o_orderdate"}},
    )[0]
    assert token in kept and "EXPR(CURRENTDATE)" in kept
    dropped = _filter_group_schema_compat(
        [ORDERS],
        ["o_missing#0123abcd"],
        [],
        catalog_columns={ORDERS: {"o_orderdate"}},
    )[0]
    assert dropped == []


# ---- rewriter ----------------------------------------------------------------------------------------


def _generated_field_map(sql: str):
    skeleton, _removed, _chosen = _generate(sql)
    return build_field_map(skeleton)


def test_rewriter_maps_group_by_date_trunc_onto_the_dimension():
    example = (
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    field_map = _generated_field_map(example)
    out = rewrite_example(example, MV, field_map)
    assert out["outcome"] == REWRITTEN, out
    assert out["dimensions"] == ["order_month"]
    assert "GROUP BY ALL" in out["sql"] and "DATE_TRUNC" not in out["sql"]


def test_rewriter_maps_where_date_trunc_equality_onto_the_dimension():
    example = (
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o WHERE date_trunc('MONTH', o.o_orderdate) = DATE '1995-03-01' "
        f"GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    field_map = _generated_field_map(example)
    out = rewrite_example(example, MV, field_map)
    assert out["outcome"] == REWRITTEN, out
    assert "WHERE order_month = " in out["sql"]
    assert "1995-03-01" in out["sql"]
    assert "DATE_TRUNC" not in out["sql"]


def test_rewriter_refuses_a_raw_column_filter_when_only_the_truncated_dimension_exists():
    # The view is built from a GROUP BY alone, so it has the truncated dimension and no plain o_orderdate field.
    # (A view built from a query that filters on o_orderdate would also carry that plain filter dimension.)
    field_map = _generated_field_map(
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    example = (
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o WHERE o.o_orderdate >= DATE '1995-03-01' "
        f"GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    out = rewrite_example(example, MV, field_map)
    assert out["outcome"] == NOT_COVERED
    assert "plain dimension" in out["reason"]


def test_rewriter_refuses_a_group_by_on_a_non_deterministic_expression():
    example = _grouped("current_date()", select="SUM(o_totalprice) AS revenue")
    out = rewrite_example(
        example,
        MV,
        _generated_field_map(
            f"SELECT date_trunc('MONTH', o.o_orderdate) AS m, SUM(o.o_totalprice) AS revenue "
            f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
        ),
    )
    assert out["outcome"] == NOT_COVERED
    assert "GROUP BY dimension not in the metric view" in out["reason"]


def test_rewriter_maps_a_group_by_ordinal_and_a_group_by_alias_onto_the_expression_dimension():
    # The parser expands an ordinal or an alias to its projection before mining, so both reach the same token.
    field_map = _generated_field_map(
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    for group_by in ("GROUP BY 1", "GROUP BY order_month"):
        example = (
            f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
            f"FROM {ORDERS} o {group_by}"
        )
        out = rewrite_example(example, MV, field_map)
        assert out["outcome"] == REWRITTEN, (group_by, out)
        assert out["dimensions"] == ["order_month"]


# ---- planner and field map ---------------------------------------------------------------------------

_TRUNC_TOKEN = "o_orderdate#" + "0" * 8
_FIELD_MAP = {
    _TRUNC_TOKEN: {
        "kind": "dimension",
        "name": "order_month",
        "expr": "DATE_TRUNC('MONTH', o_orderdate)",
        "owner_table": ORDERS,
        "grain": "source",
    },
    "order_ts": {"kind": "dimension", "name": "order_ts", "expr": "order_ts", "owner_table": ORDERS, "grain": "source"},
    "SUM,o_totalprice": {
        "kind": "measure",
        "name": "revenue",
        "expr": "SUM(o_totalprice)",
        "owner_table": ORDERS,
        "grain": "source",
    },
}


def _member(pid, dims, measures):
    feats = [f"G:dim({d})" for d in dims] + [f"A:func({m})" for m in measures]
    return {"pattern_id": pid, "frequency": 10, "avg_duration_sec": 5.0, "features": feats}


def test_planner_plans_a_grain_with_the_expression_dimension():
    column_types = {ORDERS: {"o_orderdate": "DATE", "order_ts": "TIMESTAMP"}}
    excluded = timestamp_dimension_tokens(_FIELD_MAP, column_types)
    assert excluded == {"order_ts"}, "a truncated date is a valid grain; only the raw timestamp is excluded"
    out = plan_grains(
        [_member("p1", [_TRUNC_TOKEN], ["SUM,o_totalprice"])],
        _FIELD_MAP,
        excluded,
        exact_only_joins=False,
        max_materializations=3,
        coverage_target=0.9,
    )
    assert out["grains"], out
    assert "order_month" in out["grains"][0]["dimensions"]
    assert out["uncovered"] == []


def test_planner_keeps_a_raw_timestamp_grain_excluded_and_reports_it():
    out = plan_grains(
        [_member("p2", ["order_ts"], ["SUM,o_totalprice"])],
        _FIELD_MAP,
        {"order_ts"},
        exact_only_joins=False,
        max_materializations=3,
        coverage_target=0.9,
    )
    assert out["grains"] == []
    assert "timestamp" in out["uncovered"][0]["reason"]


def test_field_map_entry_of_an_expression_dimension_carries_owner_and_grain():
    skeleton, _removed, _chosen = _generate(
        f"SELECT date_trunc('MONTH', o.o_orderdate) AS order_month, SUM(o.o_totalprice) AS revenue "
        f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate)"
    )
    dim = _dimension(skeleton, "o_orderdate#")
    entry = build_field_map(skeleton)[dim["_token"]]
    assert entry == {
        "kind": "dimension",
        "name": "order_month",
        "expr": "DATE_TRUNC('MONTH', o_orderdate)",
        "owner_table": ORDERS,
        "grain": "source",
    }
