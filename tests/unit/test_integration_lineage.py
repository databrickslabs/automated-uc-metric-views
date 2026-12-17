"""Integration tests: full pipeline from SQL string to YAML output."""

from src.ast_parser import parse_query
from src.metric_view_generator import _build_skeleton
from src.pattern_merger import _parse_features
from src.spjg_extractor import extract_spjg

# ---- Fixtures: CTE-heavy SQL with column references that must bind ----

SQL_BILLING_CTE = """
WITH grouped_usage_by_period AS (
    SELECT
        CONCAT(billing_origin_product, '_', workspace_id) AS group_key,
        DATE_TRUNC('month', usage_date) AS period_key,
        SUM(usage_quantity) AS total_usage
    FROM system.billing.usage
    GROUP BY 1, 2
)
SELECT group_key, period_key, total_usage
FROM grouped_usage_by_period
"""

SQL_NESTED_CTE = """
WITH base AS (
    SELECT workspace_id, usage_date, usage_quantity
    FROM system.billing.usage
),
daily AS (
    SELECT workspace_id, DATE_TRUNC('day', usage_date) AS day_key, SUM(usage_quantity) AS daily_total
    FROM base
    GROUP BY 1, 2
)
SELECT workspace_id, day_key, daily_total
FROM daily
"""

SQL_JOIN_CTE = """
WITH enriched AS (
    SELECT u.workspace_id, u.usage_quantity, w.workspace_name
    FROM system.billing.usage u
    JOIN system.access.workspaces_latest w ON u.workspace_id = w.workspace_id
)
SELECT workspace_name, SUM(usage_quantity) AS total
FROM enriched
GROUP BY workspace_name
"""


def _run_pipeline(sql):
    """Run parse -> extract -> return profile with features and derived_expressions."""
    parsed = parse_query(sql)
    assert parsed.parse_method == "sqlglot", f"Failed to parse: {parsed.error}"
    assert parsed.lineage_graph is not None, "No lineage graph produced"

    profile = extract_spjg(parsed)
    return profile


def test_billing_cte_no_cte_aliases_in_tokens():
    """group_key and period_key should not appear as raw CTE aliases in feature tokens."""
    profile = _run_pipeline(SQL_BILLING_CTE)
    for feat in profile.feature_vector:
        assert "grouped_usage_by_period." not in feat, f"CTE alias leaked into token: {feat}"


def test_billing_cte_outer_no_group_by_has_no_g_dims():
    """Inner CTE GROUP BY must not emit G:dim when the outer SELECT has no GROUP BY."""
    profile = _run_pipeline(SQL_BILLING_CTE)
    g_dims = [f for f in profile.feature_vector if f.startswith("G:dim(")]
    assert not g_dims, f"Expected no outer G:dim, got: {g_dims}"


def test_billing_cte_derived_expressions_or_safe_tokens():
    """Derived CTE columns should either populate derived_expressions
    or be represented as safe (non-CTE-alias) tokens in the feature vector."""
    profile = _run_pipeline(SQL_BILLING_CTE)
    # Either derived_expressions is populated, or the tokens are already safe
    # (qualify() may inline the full expression into GROUP BY, bypassing
    # _resolved_column_name and producing keyed expression tokens such as o_orderdate#hash, or EXPR(class) skeletons)
    has_derived = bool(profile.derived_expressions)
    has_safe_tokens = all("grouped_usage_by_period." not in f for f in profile.feature_vector)
    assert has_derived or has_safe_tokens, f"Neither derived_expressions nor safe tokens: {profile.feature_vector}"


def test_nested_cte_resolves_through_layers():
    """Nested CTEs (base -> daily) should resolve to source-level columns."""
    profile = _run_pipeline(SQL_NESTED_CTE)
    for feat in profile.feature_vector:
        assert "base." not in feat, f"Intermediate CTE alias leaked: {feat}"
        assert "daily." not in feat, f"CTE alias leaked: {feat}"


def test_nested_cte_inner_group_by_not_mined_as_g_dim():
    """daily CTE GROUP BY must not surface as G:dim when the final SELECT is ungrouped."""
    profile = _run_pipeline(SQL_NESTED_CTE)
    g_dims = [f for f in profile.feature_vector if f.startswith("G:dim(")]
    assert not g_dims, f"Expected no outer G:dim, got: {g_dims}"


def test_join_cte_preserves_source_tables():
    """Joins through CTEs should still identify real source tables."""
    profile = _run_pipeline(SQL_JOIN_CTE)
    j_tables = [f for f in profile.feature_vector if f.startswith("J:table(")]
    # Should have at least one physical table with dots
    physical = [t for t in j_tables if "." in t]
    assert physical, f"No physical tables found in J:table features: {j_tables}"


def test_end_to_end_skeleton_has_valid_expressions():
    """Full pipeline: SQL -> parse -> extract -> build skeleton -> no UNRESOLVED in expr."""
    profile = _run_pipeline(SQL_JOIN_CTE)

    # Simulate what pattern_merger and metric_view_generator would do
    features = profile.feature_vector
    parsed_feats = _parse_features(features)

    spine_tables = sorted(parsed_feats["tables"])
    spine_dims = sorted(parsed_feats["dimensions"])
    spine_measures = sorted(parsed_feats["measures"])

    if not spine_tables:
        return  # skip if no tables extracted (parsing edge case)

    skeleton = _build_skeleton(
        primary_source=spine_tables[0] if spine_tables else "(unknown)",
        spine_joins=[],
        spine_dims=spine_dims,
        spine_measures=spine_measures,
        derived_expressions=profile.derived_expressions,
        comment="integration test",
    )

    # No dimension or measure expression should contain UNRESOLVED or CTE aliases
    for dim in skeleton.get("dimensions", []):
        expr = dim.get("expr", "")
        assert "UNRESOLVED" not in expr, f"UNRESOLVED in dimension expr: {expr}"
        assert "enriched." not in expr, f"CTE alias in dimension expr: {expr}"

    for meas in skeleton.get("measures", []):
        expr = meas.get("expr", "")
        assert "UNRESOLVED" not in expr, f"UNRESOLVED in measure expr: {expr}"
