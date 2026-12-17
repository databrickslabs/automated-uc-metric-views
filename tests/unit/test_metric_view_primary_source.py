"""Primary source selection for MV YAML when multiple spine tables exist."""

from src.ast_parser import parse_query
from src.metric_view_generator import (
    _build_skeleton,
    _ranked_primary_source_candidates,
    build_compile_probe_sql,
)


def _chosen_primary_source(*args, **kwargs):
    """The primary source is the first entry of the ranked candidates."""
    return _ranked_primary_source_candidates(*args, **kwargs)[0]


SQL_TWO_TABLES_UNQUALIFIED = """
SELECT u.usage_date, SUM(u.usage_usd) AS s
FROM system.billing.usage u
JOIN system.access.workspaces_latest w ON u.workspace_id = w.workspace_id
GROUP BY u.usage_date
"""


def test_choose_primary_prefers_lineage_fact_when_fqn_scores_zero():
    """Unqualified measure tokens must vote via lineage + alias->physical mapping."""
    tables = [
        "system.access.workspaces_latest",
        "system.billing.usage",
    ]
    pq = parse_query(SQL_TWO_TABLES_UNQUALIFIED)
    assert pq.lineage_graph is not None
    assert pq.ast is not None
    chosen = _chosen_primary_source(
        tables,
        ["MAX,usage_date", "MIN,usage_date"],
        [],
        [],
        pq.lineage_graph,
        pq.ast,
    )
    assert chosen == "system.billing.usage"


def test_choose_primary_from_fqn_prefix_in_measures():
    """Alphabetical first table loses when measures cite another spine FQN."""
    tables = ["analytics.customers", "analytics.orders"]
    assert (
        _chosen_primary_source(
            tables,
            spine_measures=["SUM,analytics.orders.revenue"],
            spine_dimensions=[],
            spine_joins=[],
        )
        == "analytics.orders"
    )


def test_choose_primary_fact_not_join_rhs_when_no_fqn_in_measures():
    """Dimensions on the right of J:join; fact is never RIGHT - no system-table names."""
    tables = [
        "lake.workspaces",
        "lake.list_prices",
        "lake.usage",
    ]
    joins = [
        "J:join(INNER,lake.workspaces,ON:workspace_id)",
        "J:join(INNER,lake.list_prices,ON:cloud)",
    ]
    # Aliased measures (no FQN): join-RHS heuristic picks lake.usage
    assert (
        _chosen_primary_source(
            tables,
            spine_measures=["MAX,u.usage_date", "SUM,usage_usd"],
            spine_dimensions=["group_key"],
            spine_joins=joins,
        )
        == "lake.usage"
    )


def test_choose_primary_single_table_unchanged():
    assert _chosen_primary_source(["lake.usage"], [], [], []) == "lake.usage"


def test_list_prices_join_on_cloud_requires_usage_as_source():
    sk = _build_skeleton(
        primary_source="lake.usage",
        spine_joins=[
            "J:join(INNER,lake.workspaces,ON:workspace_id)",
            "J:join(INNER,lake.list_prices,ON:cloud)",
        ],
        spine_dims=["group_key", "record_id"],
        spine_measures=["MAX,u.usage_date", "MIN,u.usage_date", "SUM,usage_usd"],
        derived_expressions={},
        comment="tag cost",
    )
    assert sk["source"] == "lake.usage"
    lp = next(j for j in sk["joins"] if j["name"] == "list_prices")
    assert "source.cloud = list_prices.cloud" in lp["on"]
    ws = next(j for j in sk["joins"] if j["name"] == "workspaces")
    assert "source.workspace_id = workspaces.workspace_id" in ws["on"]

    probe = build_compile_probe_sql(sk)
    assert probe is not None
    assert "lake.usage AS source" in probe
    assert "source.cloud = list_prices.cloud" in probe
