import re

from src.ast_parser import parse_query
from src.spjg_extractor import UNION_QUERY_NOT_SUPPORTED_REASON, extract_spjg

SQL_BILLING_GROUP_BY_ALL = """
WITH prices AS (
    SELECT cloud, sku_name, pricing
    FROM system.billing.list_prices
)
SELECT
    w.workspace_name,
    u.billing_origin_product,
    COALESCE(j.name, 'Unknown') AS resource_name,
    CASE
        WHEN :param_time_key = 'Month' THEN DATE_FORMAT(u.usage_date, 'yyyy-MM')
        ELSE CAST(u.usage_date AS STRING)
    END AS time_key,
    SUM(u.usage_quantity) AS total_usage_quantity,
    SUM(p.pricing.default * u.usage_quantity) AS total_cost
FROM system.billing.usage u
LEFT JOIN prices p
    ON u.cloud = p.cloud
    AND u.sku_name = p.sku_name
LEFT JOIN system.lakeflow.jobs j
    ON u.workspace_id = j.workspace_id
    AND u.usage_metadata.job_id = j.job_id
LEFT JOIN system.access.workspaces_latest w
    ON u.workspace_id = w.workspace_id
GROUP BY ALL
"""


def test_same_cte_alias_different_definitions_differ():
    sql1 = """WITH a AS (SELECT x AS gk, v FROM cat.sch.t)
    SELECT gk, SUM(v) AS s FROM a GROUP BY gk"""
    sql2 = """WITH a AS (SELECT y AS gk, v FROM cat.sch.t)
    SELECT gk, SUM(v) AS s FROM a GROUP BY gk"""
    fv1 = extract_spjg(parse_query(sql1)).feature_vector
    fv2 = extract_spjg(parse_query(sql2)).feature_vector
    assert fv1 != fv2
    g_dims_1 = [f for f in fv1 if f.startswith("G:dim(")]
    g_dims_2 = [f for f in fv2 if f.startswith("G:dim(")]
    assert g_dims_1 != g_dims_2


def test_no_lineage_graceful():
    q = parse_query("SELECT 1")
    q.lineage_graph = None
    prof = extract_spjg(q)
    assert isinstance(prof.feature_vector, list)


def test_inner_cte_group_by_only_no_outer_g_dims():
    sql = """WITH x AS (SELECT a, SUM(b) AS s FROM cat.sch.t GROUP BY 1)
    SELECT a, s FROM x"""
    prof = extract_spjg(parse_query(sql))
    g_dims = [f for f in prof.feature_vector if f.startswith("G:dim(")]
    assert not g_dims


def test_outer_group_by_emits_g_dim():
    sql = "SELECT region, SUM(amount) AS t FROM cat.sch.orders GROUP BY region"
    prof = extract_spjg(parse_query(sql))
    g_dims = [f for f in prof.feature_vector if f.startswith("G:dim(")]
    assert len(g_dims) == 1
    assert "region" in g_dims[0]


def test_cte_passthrough_produces_source_level_token():
    sql = """WITH a AS (SELECT workspace_id AS wid FROM cat.sch.workspaces)
    SELECT wid, COUNT(*) AS c FROM a GROUP BY wid"""
    prof = extract_spjg(parse_query(sql))
    g_dims = [f for f in prof.feature_vector if f.startswith("G:dim(")]
    # Should NOT contain the CTE alias 'a' as a prefix
    for dim in g_dims:
        assert "a.wid" not in dim


def test_derived_expression_populates_derived_expressions_map():
    sql = """WITH q AS (SELECT CONCAT(x, '_', y) AS gk, v FROM cat.sch.t)
    SELECT gk, SUM(v) AS s FROM q GROUP BY gk"""
    prof = extract_spjg(parse_query(sql))
    assert prof.derived_expressions
    for token, expr in prof.derived_expressions.items():
        assert expr
    # CONCAT lineage must map a composite token to the SQL expression (not only passthrough raw->fqn)
    assert any(("+" in k or "." in k) and v for k, v in prof.derived_expressions.items()), (
        f"Expected composite derived key: {prof.derived_expressions}"
    )


def test_agg_through_cte_resolves():
    sql = """WITH q AS (SELECT region, amount FROM cat.sch.orders)
    SELECT region, SUM(amount) AS total FROM q GROUP BY region"""
    prof = extract_spjg(parse_query(sql))
    a_feats = [f for f in prof.feature_vector if f.startswith("A:func(")]
    assert a_feats  # should have at least one aggregation
    # Should not contain bare CTE alias 'q' in the aggregation token
    for feat in a_feats:
        assert "q.amount" not in feat or "cat.sch" in feat


def test_complex_sum_expression_not_encoded_as_multi_arg_measure():
    sql = "SELECT region, SUM(amount + tax) AS total FROM cat.sch.orders GROUP BY region"
    prof = extract_spjg(parse_query(sql))
    a_feats = [f for f in prof.feature_vector if f.startswith("A:func(")]
    # No fake multi-arg token: exactly one SUM measure, with a single derived token.
    assert len(a_feats) == 1, a_feats
    assert re.fullmatch(r"A:func\(SUM,amount\+tax#[0-9a-f]{8}\)", a_feats[0]), a_feats
    assert list(prof.derived_expressions.values()) == ["amount + tax"]


def test_atomic_sum_expression_still_emits_aggregate_feature():
    sql = "SELECT region, SUM(amount) AS total FROM cat.sch.orders GROUP BY region"
    prof = extract_spjg(parse_query(sql))
    a_feats = [f for f in prof.feature_vector if f.startswith("A:func(")]
    assert any("A:func(SUM" in f for f in a_feats), a_feats


def test_window_through_cte():
    sql = """WITH q AS (SELECT id, score FROM cat.sch.students)
    SELECT id, RANK() OVER (ORDER BY score DESC) AS rk FROM q"""
    prof = extract_spjg(parse_query(sql))
    w_feats = [f for f in prof.feature_vector if f.startswith("W:func(")]
    assert w_feats  # should detect the window function


def test_group_by_all_emits_outer_projection_dims_and_derived_mappings():
    prof = extract_spjg(parse_query(SQL_BILLING_GROUP_BY_ALL))
    feats = set(prof.feature_vector)

    assert "G:dim(workspace_name)" in feats
    assert "G:dim(billing_origin_product)" in feats
    assert "A:func(SUM,usage_quantity)" in feats

    # Projection expressions are named by their expression, not their alias: COALESCE(j.name, ...) is keyed
    # (leaf column + hash) and the CASE reads a query parameter, so it is an unsupported skeleton.
    keyed_dims = [f for f in feats if f.startswith("G:dim(name#")]
    assert len(keyed_dims) == 1, feats
    assert "G:dim(EXPR(CASE))" in feats
    assert "resource_name" not in {f[len("G:dim(") : -1] for f in feats}
    assert prof.expression_asts[keyed_dims[0][len("G:dim(") : -1]] is not None

    assert "G:dim(total_usage_quantity)" not in feats
    assert "G:dim(total_cost)" not in feats


def test_union_query_is_marked_incompatible_for_metric_view_mining():
    sql = """
    WITH combined AS (
        SELECT id, amount FROM cat.sch.orders
        UNION ALL
        SELECT id, amount FROM cat.sch.returns
    )
    SELECT id, SUM(amount) AS total FROM combined GROUP BY id
    """
    prof = extract_spjg(parse_query(sql))

    assert prof.feature_vector
    assert prof.metric_view_compatible is False
    assert prof.unsupported_reason == UNION_QUERY_NOT_SUPPORTED_REASON


def test_cte_join_alias_resolves_to_physical_table_and_preserves_side():
    prof = extract_spjg(parse_query(SQL_BILLING_GROUP_BY_ALL))
    join_feats = [f for f in prof.feature_vector if f.startswith("J:join(")]

    assert any(feat.startswith("J:join(LEFT,system.billing.list_prices,") for feat in join_feats), join_feats
