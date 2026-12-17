"""Expression measures, COUNT(DISTINCT) and nested-aggregate re-aggregation during mining.

Each case runs the offline chain used by mining and generation:
extract_spjg -> pattern_merger._parse_features -> spine_extractor.extract_spine
-> metric_view_generator._measure_to_expr, and asserts the final measure SQL.
"""

import hashlib
import re

import pytest
import yaml
from sqlglot import parse_one

from src import measure_tokens
from src.ast_parser import parse_query
from src.field_map import build_field_map
from src.measure_tokens import (
    composed_measure_token,
    derived_measure_token,
    display_measure_arg,
    is_derived_measure_arg,
    measure_arg_leaves,
    set_measure_token_key,
    strip_measure_hash,
)
from src.metric_view_generator import (
    _build_skeleton,
    _doc_to_yaml,
    _measure_to_expr,
    _merge_llm_labels,
    _validate_column_bindings,
    build_compile_probe_sql,
)
from src.pattern_merger import _parse_features, merge_patterns
from src.spine_extractor import _is_metric_view_atomic_measure, extract_spine
from src.spjg_extractor import (
    REASON_DISTINCT_NON_COUNT,
    REASON_MULTI_COLUMN_DISTINCT,
    REASON_NESTED_AGGREGATE,
    REASON_SUBQUERY,
    REASON_UNATTRIBUTABLE,
    REASON_WINDOW,
    extract_spjg,
    outer_query_mining_tokens,
)

DERIVED_FEATURE = re.compile(r"A:func\((SUM|COUNT|COUNT_DISTINCT|AVG|MIN|MAX),([a-z_][a-z0-9_.+]*#[0-9a-f]{8})\)")

ORDERS_CATALOG = {"cat.sch.orders": {"price", "k"}, "cat.sch.lineitem": {"disc", "k"}}


def _chain(sql, catalog_columns=None):
    prof = extract_spjg(parse_query(sql), catalog_columns=catalog_columns)
    parsed = _parse_features(prof.feature_vector)
    spine = extract_spine(
        {
            "measures": sorted(parsed["measures"]),
            "dimensions": sorted(parsed["dimensions"]),
            "source_tables": [],
            "join_features": [],
            "windows": [],
            "predicates": [],
        }
    )
    sqls = [
        _measure_to_expr(
            measure,
            prof.derived_expressions,
            prof.parsed_query.lineage_graph,
            prof.expression_asts,
            prof.parsed_query.ast,
        )
        for measure in spine["spine_measures"]
    ]
    return prof, spine["spine_measures"], sqls


def _a_feats(prof):
    return [f for f in prof.feature_vector if f.startswith("A:func(")]


def _skip_reasons(prof):
    return [reason for _snippet, reason in prof.skipped_measures]


# ---------------------------------------------------------------------------
# Derived expressions (rule A)
# ---------------------------------------------------------------------------


def test_inline_expression_sum_reaches_spine_with_derived_token():
    sql = (
        "SELECT o_orderpriority, SUM(l_extendedprice*(1-l_discount)) AS net "
        "FROM cat.sch.lineitem GROUP BY o_orderpriority"
    )
    prof, spine, sqls = _chain(sql)
    assert len(_a_feats(prof)) == 1
    assert DERIVED_FEATURE.fullmatch(_a_feats(prof)[0]), _a_feats(prof)
    assert spine == ["SUM," + _a_feats(prof)[0][len("A:func(SUM,") : -1]]
    assert sqls == ["SUM(l_extendedprice * (1 - l_discount))"]
    assert prof.skipped_measures == []


def test_inline_case_sum_keeps_literal_case():
    sql = (
        "SELECT o_orderpriority, SUM(CASE WHEN o_orderstatus='F' THEN o_totalprice ELSE 0 END) AS s "
        "FROM cat.sch.orders GROUP BY o_orderpriority"
    )
    prof, _spine, sqls = _chain(sql)
    assert sqls == ["SUM(CASE WHEN o_orderstatus = 'F' THEN o_totalprice ELSE 0 END)"]


def test_count_distinct_plain_column_emits_count_distinct():
    sql = "SELECT o_orderpriority, COUNT(DISTINCT o_custkey) AS c FROM cat.sch.orders GROUP BY o_orderpriority"
    prof, spine, sqls = _chain(sql)
    assert _a_feats(prof) == ["A:func(COUNT_DISTINCT,o_custkey)"]
    assert spine == ["COUNT_DISTINCT,o_custkey"]
    assert sqls == ["COUNT(DISTINCT o_custkey)"]


def test_count_distinct_expression_emits_count_distinct_of_expression():
    sql = (
        "SELECT o_orderpriority, COUNT(DISTINCT CASE WHEN o_orderstatus='F' THEN o_custkey END) AS c "
        "FROM cat.sch.orders GROUP BY o_orderpriority"
    )
    prof, _spine, sqls = _chain(sql)
    assert len(_a_feats(prof)) == 1
    assert _a_feats(prof)[0].startswith("A:func(COUNT_DISTINCT,o_custkey+o_orderstatus#")
    assert sqls == ["COUNT(DISTINCT CASE WHEN o_orderstatus = 'F' THEN o_custkey END)"]


def test_same_expression_inline_and_via_cte_gets_identical_token():
    inline = "SELECT l_orderkey, SUM(l_extendedprice*(1-l_discount)) AS r FROM cat.sch.lineitem GROUP BY l_orderkey"
    via_cte = (
        "WITH x AS (SELECT l_extendedprice*(1-l_discount) AS revenue_net, l_orderkey "
        "FROM cat.sch.lineitem) "
        "SELECT l_orderkey, SUM(revenue_net) AS r FROM x GROUP BY l_orderkey"
    )
    inline_prof, _, _ = _chain(inline)
    cte_prof, cte_spine, cte_sqls = _chain(via_cte)
    assert _a_feats(inline_prof) == _a_feats(cte_prof)
    # The CTE-defined expression measure reaches the spine and the YAML SQL.
    assert cte_spine == ["SUM," + _a_feats(cte_prof)[0][len("A:func(SUM,") : -1]]
    assert cte_sqls == ["SUM(l_extendedprice * (1 - l_discount))"]


def test_different_formulas_over_same_columns_get_different_tokens():
    net = _chain("SELECT k, SUM(price*(1-disc)) AS s FROM cat.sch.orders GROUP BY k")[0]
    gross = _chain("SELECT k, SUM(price*disc) AS s FROM cat.sch.orders GROUP BY k")[0]
    assert _a_feats(net) != _a_feats(gross)
    assert _a_feats(net)[0].split("#")[0] == _a_feats(gross)[0].split("#")[0]  # same readable prefix


def test_same_formula_on_different_tables_gets_different_tokens():
    orders = _chain("SELECT k, SUM(o.price*(1-o.disc)) AS s FROM cat.sch.orders o GROUP BY k")[0]
    lineitem = _chain("SELECT k, SUM(o.price*(1-o.disc)) AS s FROM cat.sch.lineitem o GROUP BY k")[0]
    assert _a_feats(orders) != _a_feats(lineitem)


def test_multi_table_expression_with_qualified_columns_is_kept():
    sql = (
        "SELECT o.k, SUM(o.price*(1-l.disc)) AS s FROM cat.sch.orders o "
        "JOIN cat.sch.lineitem l ON o.k = l.k GROUP BY o.k"
    )
    prof, _spine, sqls = _chain(sql)
    assert len(_a_feats(prof)) == 1
    assert sqls == ["SUM(price * (1 - disc))"]


def test_multi_table_unqualified_expression_skipped_without_catalog():
    sql = "SELECT o.k, SUM(price*disc) AS s FROM cat.sch.orders o JOIN cat.sch.lineitem l ON o.k = l.k GROUP BY o.k"
    prof, spine, _sqls = _chain(sql)
    assert _a_feats(prof) == []
    assert spine == []
    assert _skip_reasons(prof) == [REASON_UNATTRIBUTABLE]


def test_multi_table_unqualified_expression_kept_when_catalog_has_single_owner():
    sql = "SELECT o.k, SUM(price*disc) AS s FROM cat.sch.orders o JOIN cat.sch.lineitem l ON o.k = l.k GROUP BY o.k"
    prof, _spine, sqls = _chain(sql, catalog_columns=ORDERS_CATALOG)
    assert len(_a_feats(prof)) == 1
    assert sqls == ["SUM(price * disc)"]


def test_multi_table_unqualified_expression_skipped_when_catalog_is_ambiguous():
    catalog = {"cat.sch.orders": {"price", "k"}, "cat.sch.lineitem": {"price", "k", "disc"}}
    sql = "SELECT o.k, SUM(price*disc) AS s FROM cat.sch.orders o JOIN cat.sch.lineitem l ON o.k = l.k GROUP BY o.k"
    prof, _spine, _sqls = _chain(sql, catalog_columns=catalog)
    assert _a_feats(prof) == []
    assert _skip_reasons(prof) == [REASON_UNATTRIBUTABLE]


# ---------------------------------------------------------------------------
# Nested aggregates (rule D)
# ---------------------------------------------------------------------------


def test_sum_of_sum_collapses_to_single_sum():
    sql = (
        "WITH d AS (SELECT o_orderdate, o_orderpriority, SUM(o_totalprice) AS daily "
        "FROM cat.sch.orders GROUP BY 1, 2) "
        "SELECT o_orderpriority, SUM(daily) AS t FROM d GROUP BY 1"
    )
    prof, _spine, sqls = _chain(sql)
    assert _a_feats(prof) == ["A:func(SUM,o_totalprice)"]
    assert sqls == ["SUM(o_totalprice)"]
    assert prof.skipped_measures == []


def test_sum_of_count_star_collapses_to_count():
    sql = (
        "WITH d AS (SELECT o_orderpriority, COUNT(*) AS cnt FROM cat.sch.orders GROUP BY 1) SELECT SUM(cnt) AS t FROM d"
    )
    prof, _spine, sqls = _chain(sql)
    assert _a_feats(prof) == ["A:func(COUNT,*)"]
    assert sqls == ["COUNT(1)"]


def test_avg_of_sum_is_skipped_with_reason():
    sql = (
        "WITH d AS (SELECT o_orderdate, SUM(o_totalprice) AS daily FROM cat.sch.orders GROUP BY 1) "
        "SELECT AVG(daily) AS t FROM d"
    )
    prof, _spine, sqls = _chain(sql)
    assert not any(f.startswith("A:func(AVG,") for f in _a_feats(prof))
    assert REASON_NESTED_AGGREGATE in _skip_reasons(prof)
    assert "SUM(o_totalprice)" not in [s for s in sqls if s.startswith("AVG")]
    assert all("(SUM(" not in s and "(COUNT(" not in s for s in sqls)


def test_having_inside_cte_blocks_collapse():
    sql = (
        "WITH d AS (SELECT o_orderpriority, SUM(o_totalprice) AS daily FROM cat.sch.orders "
        "GROUP BY 1 HAVING SUM(o_totalprice) > 0) "
        "SELECT SUM(daily) AS t FROM d"
    )
    prof, _spine, sqls = _chain(sql)
    assert REASON_NESTED_AGGREGATE in _skip_reasons(prof)
    assert all("SUM(SUM(" not in s for s in sqls)


def test_limit_inside_cte_blocks_collapse():
    sql = (
        "WITH d AS (SELECT o_orderpriority, SUM(o_totalprice) AS daily FROM cat.sch.orders "
        "GROUP BY 1 LIMIT 5) "
        "SELECT SUM(daily) AS t FROM d"
    )
    prof, _spine, _sqls = _chain(sql)
    assert REASON_NESTED_AGGREGATE in _skip_reasons(prof)


def test_subquery_argument_skipped_with_reason():
    sql = "SELECT o_orderpriority, SUM((SELECT MAX(x) FROM cat.sch.t)) AS s FROM cat.sch.orders GROUP BY 1"
    prof, _spine, _sqls = _chain(sql)
    assert REASON_SUBQUERY in _skip_reasons(prof)
    assert not any(f.startswith("A:func(SUM,") for f in _a_feats(prof))


def test_window_argument_skipped_with_reason():
    sql = "SELECT o_orderpriority, SUM(o_totalprice - AVG(o_totalprice) OVER ()) AS s FROM cat.sch.orders GROUP BY 1"
    prof, _spine, _sqls = _chain(sql)
    assert REASON_WINDOW in _skip_reasons(prof)


def test_multi_column_count_distinct_skipped_with_reason():
    sql = "SELECT o_orderpriority, COUNT(DISTINCT o_custkey, o_orderstatus) AS c FROM cat.sch.orders GROUP BY 1"
    prof, _spine, _sqls = _chain(sql)
    assert _a_feats(prof) == []
    assert _skip_reasons(prof) == [REASON_MULTI_COLUMN_DISTINCT]


def test_sum_distinct_skipped_with_reason():
    sql = "SELECT o_orderpriority, SUM(DISTINCT o_totalprice) AS s FROM cat.sch.orders GROUP BY 1"
    prof, _spine, _sqls = _chain(sql)
    assert _a_feats(prof) == []
    assert _skip_reasons(prof) == [REASON_DISTINCT_NON_COUNT]


def test_generator_safety_net_drops_nested_aggregate_measure():
    skeleton = _build_skeleton(
        "cat.sch.orders",
        [],
        [],
        ["SUM,tok#abcdef12"],
        {},
        "comment",
        expression_asts={"tok#abcdef12": parse_one("SUM(x)", read="databricks")},
    )
    assert skeleton["measures"] == []


# ---------------------------------------------------------------------------
# Spine eligibility, naming and helpers
# ---------------------------------------------------------------------------


def test_spine_accepts_derived_tokens_only_for_eligible_funcs():
    assert _is_metric_view_atomic_measure("SUM,amount+tax#abcdef12")
    assert _is_metric_view_atomic_measure("COUNT_DISTINCT,amount+tax#abcdef12")
    assert not _is_metric_view_atomic_measure("COUNTIF,amount+tax#abcdef12")
    assert not _is_metric_view_atomic_measure("SUM,amount+tax")  # token without a hash is not an atomic measure
    assert not _is_metric_view_atomic_measure("SUM,amount,tax")  # fake multi-arg token


def test_measure_names_have_no_hash_and_collisions_are_suffixed():
    skeleton = _build_skeleton(
        "cat.sch.orders",
        [],
        [],
        ["SUM,o_totalprice", "SUM,o_totalprice#abcdef12"],
        {"o_totalprice#abcdef12": "o_totalprice * 2"},
        "comment",
        expression_asts={"o_totalprice#abcdef12": parse_one("o_totalprice * 2", read="databricks")},
    )
    names = [m["name"] for m in skeleton["measures"]]
    assert names == ["sum_o_totalprice", "sum_o_totalprice_2"]
    assert [m["expr"] for m in skeleton["measures"]] == ["SUM(o_totalprice)", "SUM(o_totalprice * 2)"]


def test_plain_sum_and_group_by_ordinal_regression():
    sql = "SELECT o_orderpriority, SUM(o_totalprice) AS s FROM cat.sch.orders GROUP BY 1"
    prof, _spine, sqls = _chain(sql)
    assert _a_feats(prof) == ["A:func(SUM,o_totalprice)"]
    assert prof.derived_expressions == {}
    assert sqls == ["SUM(o_totalprice)"]
    assert "G:dim(\"o_orderpriority\")" in prof.feature_vector


def test_join_and_cte_passthrough_regression():
    join_sql = "SELECT o.k, SUM(o.price) AS s FROM cat.sch.orders o JOIN cat.sch.lineitem l ON o.k = l.k GROUP BY o.k"
    prof, _spine, sqls = _chain(join_sql)
    assert "A:func(SUM,price)" in prof.feature_vector
    assert sqls == ["SUM(price)"]

    cte_sql = "WITH x AS (SELECT price, k FROM cat.sch.orders) SELECT k, SUM(price) AS s FROM x GROUP BY k"
    prof, _spine, sqls = _chain(cte_sql)
    assert _a_feats(prof) == ["A:func(SUM,price)"]
    assert sqls == ["SUM(price)"]


def test_outer_query_mining_tokens_match_extraction_features():
    sql = (
        "SELECT o_orderpriority, SUM(l_extendedprice*(1-l_discount)) AS net, "
        "COUNT(DISTINCT o_custkey) AS c, AVG(SUM(o_totalprice)) AS bad "
        "FROM cat.sch.lineitem GROUP BY o_orderpriority"
    )
    parsed = parse_query(sql)
    tokens = outer_query_mining_tokens(parsed)
    features = set(extract_spjg(parse_query(sql)).feature_vector)

    assert [d["feature"] for d in tokens["dimensions"]] == ["G:dim(o_orderpriority)"]
    mined = [m for m in tokens["measures"] if m["feature"]]
    assert {m["feature"] for m in mined} <= features
    assert any(m["feature"].startswith("A:func(COUNT_DISTINCT,o_custkey)") for m in mined)
    skipped = [m for m in tokens["measures"] if m["feature"] is None]
    assert skipped and all(m["reason"] for m in skipped)


def test_measure_token_helpers():
    token = derived_measure_token(["l_discount", "l_extendedprice"], "l_extendedprice * (1 - l_discount)")
    assert re.fullmatch(r"l_discount\+l_extendedprice#[0-9a-f]{8}", token)
    assert is_derived_measure_arg(token)
    assert not is_derived_measure_arg("l_discount")
    assert strip_measure_hash(token) == "l_discount+l_extendedprice"
    assert measure_arg_leaves(token) == ["l_discount", "l_extendedprice"]
    assert measure_arg_leaves("c.s.t.price") == ["c.s.t.price"]
    assert measure_arg_leaves("*") == ["*"]
    assert display_measure_arg(token) == "l_discount + l_extendedprice"
    # Same leaves, different expression text: different hash.
    assert token != derived_measure_token(["l_discount", "l_extendedprice"], "l_extendedprice * l_discount")


# ---- Aggregates outside the measure scope ----


def _a_features(sql):
    profile = extract_spjg(parse_query(sql))
    return [f for f in profile.feature_vector if f.startswith("A:func(")], profile


def test_scalar_subquery_aggregate_from_another_table_is_not_a_measure():
    feats, profile = _a_features(
        "SELECT o_orderpriority, SUM(o_totalprice) / (SELECT SUM(l_extendedprice) FROM c.s.lineitem) AS share "
        "FROM c.s.orders GROUP BY o_orderpriority"
    )
    assert feats == ["A:func(SUM,o_totalprice)"]
    assert any(reason == "AGGREGATE_IN_SCALAR_OR_FILTER_SUBQUERY" for _, reason in profile.skipped_measures)


def test_in_subquery_having_aggregate_is_not_a_measure():
    feats, profile = _a_features(
        "SELECT o_orderpriority, SUM(o_totalprice) FROM c.s.orders WHERE o_custkey IN "
        "(SELECT o_custkey FROM c.s.orders GROUP BY o_custkey HAVING MAX(o_totalprice) > 1000) "
        "GROUP BY o_orderpriority"
    )
    assert feats == ["A:func(SUM,o_totalprice)"]


def test_exists_subquery_aggregate_is_not_a_measure():
    feats, _ = _a_features(
        "SELECT o_orderpriority, COUNT(*) FROM c.s.orders o WHERE EXISTS "
        "(SELECT 1 FROM c.s.lineitem l WHERE l.l_orderkey = o.o_orderkey GROUP BY l.l_orderkey "
        "HAVING SUM(l.l_quantity) > 300) GROUP BY o_orderpriority"
    )
    assert feats == ["A:func(COUNT,*)"]


def test_window_function_aggregate_is_not_a_measure_but_nested_group_aggregate_is():
    feats, profile = _a_features(
        "SELECT o_orderpriority, AVG(SUM(o_totalprice)) OVER () AS avg_s FROM c.s.orders GROUP BY o_orderpriority"
    )
    assert feats == ["A:func(SUM,o_totalprice)"]
    assert any(reason == "WINDOW_FUNCTION_IS_NOT_A_MEASURE" for _, reason in profile.skipped_measures)
    pure, _ = _a_features("SELECT o_orderkey, SUM(o_totalprice) OVER (PARTITION BY o_custkey) FROM c.s.orders")
    assert pure == []


def test_cte_and_from_subquery_aggregates_stay_in_scope():
    cte, _ = _a_features(
        "WITH d AS (SELECT o_orderpriority, SUM(o_totalprice) AS daily FROM c.s.orders GROUP BY 1) "
        "SELECT o_orderpriority, SUM(daily) FROM d GROUP BY 1"
    )
    assert cte == ["A:func(SUM,o_totalprice)"]
    sub, _ = _a_features(
        "SELECT p, SUM(t) FROM (SELECT o_orderpriority AS p, SUM(o_totalprice) AS t FROM c.s.orders GROUP BY 1) x "
        "GROUP BY p"
    )
    assert sub == ["A:func(SUM,o_totalprice)"]


# ---------------------------------------------------------------------------
# Composed measures (ratios over mined aggregates)
# ---------------------------------------------------------------------------

AOV_SQL = "SELECT o_orderpriority, SUM(o_totalprice) / COUNT(*) AS aov FROM cat.sch.orders GROUP BY o_orderpriority"


def _composed_chain(sql, catalog_columns=None):
    """extract -> _parse_features -> extract_spine -> _build_skeleton, as the generator runs it."""
    prof = extract_spjg(parse_query(sql), catalog_columns=catalog_columns)
    parsed = _parse_features(prof.feature_vector)
    spine = extract_spine(
        {
            "measures": sorted(parsed["measures"]),
            "dimensions": sorted(parsed["dimensions"]),
            "source_tables": ["cat.sch.orders"],
            "join_features": [],
            "windows": [],
            "predicates": [],
            "composed_components": parsed["composed"],
        }
    )
    skeleton = _build_skeleton(
        "cat.sch.orders",
        [],
        spine["spine_dimensions"],
        spine["spine_measures"],
        prof.derived_expressions,
        "comment",
        expression_asts=prof.expression_asts,
        ast=prof.parsed_query.ast,
        composed_expressions=prof.composed_expressions,
    )
    return prof, parsed, spine, skeleton


def _composed_tokens(prof):
    return sorted(prof.composed_expressions)


def test_aov_ratio_is_mined_as_one_composed_feature_with_components():
    prof = extract_spjg(parse_query(AOV_SQL))
    composed = [f.canonical for f in prof.features if f.feature_type == "C"]
    assert len(composed) == 1
    assert composed[0].startswith("C:compose(compose#")
    assert composed[0].endswith("|SUM,o_totalprice|COUNT,*)")
    # Components are mined as atomic measures.
    assert set(_a_feats(prof)) == {"A:func(SUM,o_totalprice)", "A:func(COUNT,*)"}
    entry = prof.composed_expressions[_composed_tokens(prof)[0]]
    assert entry["alias"] == "aov"
    assert entry["ratio"] is True
    assert entry["formula"] == "SUM(`o_totalprice`) / COUNT(*)"


def test_aov_end_to_end_yaml_has_components_first_then_measure_refs():
    _prof, parsed, spine, skeleton = _composed_chain(AOV_SQL)
    assert set(spine["spine_measures"]) == {"SUM,o_totalprice", "COUNT,*", "COMPOSE," + _composed_tokens(_prof)[0]}
    names = [m["name"] for m in skeleton["measures"]]
    assert names == ["count", "sum_o_totalprice", "aov"]  # components first, ratio last
    aov = skeleton["measures"][-1]
    assert aov["expr"] == "MEASURE(sum_o_totalprice) / MEASURE(count)"

    doc = yaml.safe_load(_doc_to_yaml(skeleton))
    assert [m["name"] for m in doc["measures"]] == ["count", "sum_o_totalprice", "aov"]
    assert doc["measures"][2]["expr"] == "MEASURE(sum_o_totalprice) / MEASURE(count)"
    assert doc["measures"][0]["expr"] == "COUNT(1)"
    assert "_token" not in yaml.safe_dump(doc)

    token = _composed_tokens(_prof)[0]
    field_map = build_field_map(skeleton)
    assert field_map[token] == {
        "kind": "measure",
        "name": "aov",
        "expr": "MEASURE(sum_o_totalprice) / MEASURE(count)",
        "owner_table": "cat.sch.orders",
        "grain": "source",
    }


def test_fill_rate_case_inside_aggregate_is_kept_and_ratio_references_components():
    sql = (
        "SELECT o_orderpriority, SUM(CASE WHEN o_orderstatus = 'F' THEN 1 ELSE 0 END) / COUNT(*) AS fill_rate "
        "FROM cat.sch.orders GROUP BY o_orderpriority"
    )
    _prof, _parsed, _spine, skeleton = _composed_chain(sql)
    by_name = {m["name"]: m for m in skeleton["measures"]}
    assert "fill_rate" in by_name
    assert by_name["fill_rate"]["expr"] == "MEASURE(sum_o_orderstatus) / MEASURE(count)"
    assert by_name["sum_o_orderstatus"]["expr"].startswith("SUM(CASE WHEN")


def test_nullif_formula_is_preserved_without_added_guards():
    sql = "SELECT o_orderpriority, SUM(o_totalprice) / NULLIF(COUNT(*), 0) AS aov FROM cat.sch.orders GROUP BY o_orderpriority"
    _prof, _parsed, _spine, skeleton = _composed_chain(sql)
    assert skeleton["measures"][-1]["expr"] == "MEASURE(sum_o_totalprice) / NULLIF(MEASURE(count), 0)"


def test_same_ratio_in_two_queries_gets_the_same_token():
    other = AOV_SQL.replace("aov", "avg_order").replace("o_orderpriority", "o_orderstatus")
    first = extract_spjg(parse_query(AOV_SQL))
    second = extract_spjg(parse_query(other))
    assert _composed_tokens(first) == _composed_tokens(second)


def test_different_formulas_get_different_tokens():
    base = extract_spjg(parse_query(AOV_SQL))
    count_arg = extract_spjg(parse_query(AOV_SQL.replace("COUNT(*)", "COUNT(o_totalprice)")))
    reversed_order = extract_spjg(
        parse_query(AOV_SQL.replace("SUM(o_totalprice) / COUNT(*)", "COUNT(*) / SUM(o_totalprice)"))
    )
    tokens = {_composed_tokens(base)[0], _composed_tokens(count_arg)[0], _composed_tokens(reversed_order)[0]}
    assert len(tokens) == 3


def test_component_missing_from_spine_drops_the_composed_measure():
    _prof, parsed, _spine, _skeleton = _composed_chain(AOV_SQL)
    token = next(iter(parsed["composed"]))
    spine = extract_spine(
        {
            "measures": ["COMPOSE," + token, "SUM,o_totalprice"],  # COUNT,* was not selected
            "dimensions": ["o_orderpriority"],
            "source_tables": ["cat.sch.orders"],
            "join_features": [],
            "windows": [],
            "predicates": [],
            "composed_components": {token: ["SUM,o_totalprice", "COUNT,*"]},
        }
    )
    assert "COMPOSE," + token not in spine["spine_measures"]
    assert "COMPOSE," + token in spine["downstream_measures"]


def test_window_in_ratio_yields_no_composed_feature_with_reason():
    prof = extract_spjg(
        parse_query(
            "SELECT o_orderpriority, SUM(o_totalprice) / COUNT(*) OVER () AS r FROM cat.sch.orders GROUP BY o_orderpriority"
        )
    )
    assert not [f for f in prof.features if f.feature_type == "C"]
    assert not prof.composed_expressions
    assert REASON_WINDOW in _skip_reasons(prof)


def test_subquery_in_ratio_yields_no_composed_feature_with_reason():
    prof = extract_spjg(
        parse_query(
            "SELECT o_orderpriority, SUM(o_totalprice) / (SELECT COUNT(*) FROM cat.sch.customer) AS r "
            "FROM cat.sch.orders GROUP BY o_orderpriority"
        )
    )
    assert not [f for f in prof.features if f.feature_type == "C"]
    assert REASON_SUBQUERY in _skip_reasons(prof)


def test_non_aggregate_column_in_ratio_is_not_composed():
    prof = extract_spjg(
        parse_query(
            "SELECT o_orderpriority, SUM(o_totalprice) / COUNT(*) + o_orderpriority AS r "
            "FROM cat.sch.orders GROUP BY o_orderpriority"
        )
    )
    assert not [f for f in prof.features if f.feature_type == "C"]
    assert any(reason == "COMPOSED_COLUMN_OUTSIDE_AGGREGATE" for reason in _skip_reasons(prof))


def test_non_atomic_component_is_not_composed():
    prof = extract_spjg(
        parse_query(
            "SELECT o_orderpriority, STDDEV(o_totalprice) / COUNT(*) AS r FROM cat.sch.orders GROUP BY o_orderpriority"
        )
    )
    assert not [f for f in prof.features if f.feature_type == "C"]
    assert "COMPOSED_COMPONENT_NOT_ATOMIC" in _skip_reasons(prof)


def test_outer_query_mining_reports_one_composed_entry_for_the_projection():
    entries = outer_query_mining_tokens(parse_query(AOV_SQL))["measures"]
    assert len(entries) == 1
    assert entries[0]["token"] == _composed_tokens(extract_spjg(parse_query(AOV_SQL)))[0]
    assert entries[0]["feature"].startswith("C:compose(")
    assert entries[0]["reason"] is None


def test_merge_keeps_composed_measure_with_its_components():
    prof = extract_spjg(parse_query(AOV_SQL))
    groups = merge_patterns(
        [
            {
                "path": prof.feature_vector,
                "pattern_id": "p1",
                "frequency": 5,
                "effective_frequency": 5,
                "example_sql": AOV_SQL,
            }
        ]
    )
    group = groups[0]
    token = _composed_tokens(prof)[0]
    assert "COMPOSE," + token in group["measures"]
    assert group["composed_components"] == {token: ["SUM,o_totalprice", "COUNT,*"]}


def test_merge_drops_composed_measure_when_a_component_is_not_selected():
    prof = extract_spjg(parse_query(AOV_SQL))
    features = [f for f in prof.feature_vector if not f.startswith("A:func(COUNT,*)")]
    groups = merge_patterns(
        [
            {
                "path": features,
                "pattern_id": "p1",
                "frequency": 5,
                "effective_frequency": 5,
                "example_sql": AOV_SQL,
            }
        ]
    )
    assert not any(m.startswith("COMPOSE,") for m in groups[0]["measures"])


def test_binding_drops_composed_measure_when_its_component_is_unbound():
    _prof, _parsed, _spine, skeleton = _composed_chain(AOV_SQL)
    bound, removed = _validate_column_bindings(
        skeleton,
        None,
        None,
        ["cat.sch.orders"],
        {"cat.sch.orders": {"o_orderpriority"}},
        None,
        allow_unresolved_without_catalog=False,
    )
    assert "aov" not in [m["name"] for m in bound["measures"]]
    assert any("component removed" in item for item in removed)


def test_binding_keeps_composed_measure_when_components_bind():
    _prof, _parsed, _spine, skeleton = _composed_chain(AOV_SQL)
    bound, _removed = _validate_column_bindings(
        skeleton,
        None,
        None,
        ["cat.sch.orders"],
        {"cat.sch.orders": {"o_orderpriority", "o_totalprice"}},
        None,
        allow_unresolved_without_catalog=False,
    )
    assert [m["name"] for m in bound["measures"]] == ["count", "sum_o_totalprice", "aov"]


def test_compile_probe_inlines_component_expressions():
    _prof, _parsed, _spine, skeleton = _composed_chain(AOV_SQL)
    probe = build_compile_probe_sql(skeleton)
    assert probe is not None
    assert "MEASURE(" not in probe
    assert "((SUM(o_totalprice)) / (COUNT(1)))" in probe


def test_format_percentage_only_on_composed_ratio_measures():
    _prof, _parsed, _spine, skeleton = _composed_chain(AOV_SQL)
    labels = {
        "measures": [
            {"name": "sum_o_totalprice", "display_name": "Total price"},
            {"name": "count", "display_name": "Orders", "format": {"type": "percentage"}},
            {"name": "aov", "display_name": "Average order value", "format": {"type": "percentage"}},
        ]
    }
    merged = _merge_llm_labels(skeleton, labels)
    by_name = {m["name"]: m for m in merged["measures"]}
    assert by_name["aov"]["format"] == {"type": "percentage"}
    assert "format" not in by_name["count"]
    assert "format" not in by_name["sum_o_totalprice"]


def test_format_validation_drops_invalid_types_and_currency_without_code():
    _prof, _parsed, _spine, skeleton = _composed_chain(AOV_SQL)
    for fmt, expected in [
        ({"type": "bogus"}, None),
        ({"type": "currency"}, None),
        ({"type": "currency", "currency_code": "usd"}, {"type": "currency", "currency_code": "USD"}),
        ({"type": "number"}, {"type": "number"}),
    ]:
        labels = {"measures": [{"name": "sum_o_totalprice"}, {"name": "count"}, {"name": "aov", "format": fmt}]}
        merged = _merge_llm_labels(_composed_chain(AOV_SQL)[3], labels)
        assert merged["measures"][-1].get("format") == expected


# ---- Keyed measure tokens ----

_EXPR = "l_extendedprice * (1 - l_discount)"
_LEAVES = ["l_discount", "l_extendedprice"]


def test_same_key_gives_the_same_derived_token(monkeypatch):
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    assert derived_measure_token(_LEAVES, _EXPR) == derived_measure_token(_LEAVES, _EXPR)


def test_a_different_key_gives_a_different_derived_token(monkeypatch):
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    first = derived_measure_token(_LEAVES, _EXPR)
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-two")
    assert derived_measure_token(_LEAVES, _EXPR) != first
    # The shape is unchanged: readable prefix, then # and 8 lower-case hex characters.
    assert re.fullmatch(r"l_discount\+l_extendedprice#[0-9a-f]{8}", derived_measure_token(_LEAVES, _EXPR))


def test_unkeyed_sha1_of_the_expression_no_longer_reproduces_the_digest(monkeypatch):
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    digest = derived_measure_token(_LEAVES, _EXPR).split("#")[1]
    assert digest != hashlib.sha1(_EXPR.encode("utf-8")).hexdigest()[:8]


def test_composed_token_is_keyed_too(monkeypatch):
    template = "[SUM,price] / [COUNT,*]"
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    first = composed_measure_token(template)
    assert first == composed_measure_token(template)
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-two")
    assert composed_measure_token(template) != first
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    assert first.split("#")[1] != hashlib.sha1(template.encode("utf-8")).hexdigest()[:8]


def test_token_functions_refuse_to_run_without_the_key(monkeypatch):
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", None)
    with pytest.raises(RuntimeError, match="measure token key is not set"):
        derived_measure_token(_LEAVES, _EXPR)
    with pytest.raises(RuntimeError, match="measure token key is not set"):
        composed_measure_token("[SUM,price]")


def test_an_empty_token_key_is_refused_and_leaves_the_key_unchanged(monkeypatch):
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    with pytest.raises(ValueError):
        set_measure_token_key("")
    assert measure_tokens._TOKEN_KEY == b"deployment-key-one"


def test_mining_and_the_rewriter_derive_the_same_keyed_token(monkeypatch):
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", b"deployment-key-one")
    sql = "SELECT SUM(l_extendedprice * (1 - l_discount)) AS rev FROM main.sales.lineitem"
    mined = set(extract_spjg(parse_query(sql)).feature_vector)
    rewriter = [m["feature"] for m in outer_query_mining_tokens(parse_query(sql))["measures"] if m["feature"]]
    derived = [feature for feature in rewriter if "#" in feature]
    assert derived
    assert set(derived) <= mined
