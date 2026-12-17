import src.pattern_merger as pattern_merger_module
from src.pattern_merger import merge_patterns


def test_merge_patterns_skips_out_of_scope_groups_when_funnel_is_set():
    pattern = {
        "pattern_id": "p1",
        "path": [
            "J:table(main.sales.orders)",
            "G:dim(main.sales.orders.region)",
            "A:func(SUM,main.sales.orders.amount)",
        ],
        "full_features": [
            "J:table(main.sales.orders)",
            "G:dim(main.sales.orders.region)",
            "A:func(SUM,main.sales.orders.amount)",
        ],
        "frequency": 12,
        "impact_score": 345.0,
        "compute_waste_sec": 678.0,
        "example_sql": ("SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region"),
        "lineage_resolution_quality": 1.0,
    }

    merged = merge_patterns(
        [pattern],
        catalog_columns={
            "main.sales.orders": {"region", "amount"},
        },
        catalog_column_types={
            "main.sales.orders": {"amount": "double"},
        },
        catalog_table_types={
            "main.sales.orders": "MANAGED",
        },
        allowed_catalog="demo_catalog",
        allowed_schema="racing",
    )

    assert merged == []


def test_merge_patterns_uses_weighted_support_for_billing_dims_and_measures():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(system.billing.usage)",
                "J:table(system.access.workspaces_latest)",
                "J:join(LEFT,system.access.workspaces_latest,ON:workspace_id)",
                "G:dim(workspace_name)",
                "G:dim(time_key)",
                "A:func(SUM,usage_quantity)",
            ],
            "frequency": 5000,
            "impact_score": 1000.0,
            "compute_waste_sec": 1000.0,
        },
        {
            "pattern_id": "p2",
            "full_features": [
                "J:table(system.billing.usage)",
                "J:table(system.access.workspaces_latest)",
                "J:join(LEFT,system.access.workspaces_latest,ON:workspace_id)",
                "G:dim(group_key)",
                "A:func(SUM,usage_usd)",
            ],
            "frequency": 5,
            "impact_score": 10.0,
            "compute_waste_sec": 10.0,
        },
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={
            "system.billing.usage": {"usage_quantity", "usage_usd", "workspace_id", "usage_date"},
            "system.access.workspaces_latest": {"workspace_id", "workspace_name"},
        },
        catalog_column_types={
            "system.billing.usage": {
                "usage_quantity": "double",
                "usage_usd": "double",
                "workspace_id": "bigint",
                "usage_date": "date",
            },
            "system.access.workspaces_latest": {"workspace_id": "bigint", "workspace_name": "string"},
        },
        catalog_table_types={
            "system.billing.usage": "MANAGED",
            "system.access.workspaces_latest": "MANAGED",
        },
    )

    assert merged
    group = merged[0]
    assert "workspace_name" in group["dimensions"]
    assert "SUM,usage_quantity" in group["measures"]
    assert "SUM,usage_usd" not in group["measures"]


def test_merge_patterns_keeps_nested_system_alias_dims_via_derived_expressions():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(system.billing.usage)",
                "G:dim(owner)",
                "A:func(SUM,usage_quantity)",
            ],
            "derived_expressions": {
                "owner": "u.custom_tags.owner",
            },
            "frequency": 10,
            "impact_score": 10.0,
            "compute_waste_sec": 10.0,
        }
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={
            "system.billing.usage": {"custom_tags", "usage_quantity"},
        },
        catalog_column_types={
            "system.billing.usage": {"usage_quantity": "double", "custom_tags": "struct"},
        },
        catalog_table_types={
            "system.billing.usage": "MANAGED",
        },
    )

    assert merged
    assert "owner" in merged[0]["dimensions"]


def test_merge_patterns_allows_system_measures_when_metadata_is_partial():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(system.billing.usage)",
                "G:dim(workspace_id)",
                "A:func(SUM,usage_quantity)",
            ],
            "frequency": 10,
            "impact_score": 10.0,
            "compute_waste_sec": 10.0,
        }
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={
            "system.access.workspaces_latest": {"workspace_id"},
        },
        catalog_column_types={
            "system.access.workspaces_latest": {"workspace_id": "bigint"},
        },
        catalog_table_types={
            "system.billing.usage": "MANAGED",
        },
    )

    assert merged
    assert merged[0]["measures"] == ["SUM,usage_quantity"]


def test_merge_patterns_keeps_selected_quoted_dimensions():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(tpcds.sf_10000.catalog_sales)",
                "J:table(tpcds.sf_10000.item)",
                'G:dim("i_item_id")',
                'A:func(SUM,"cs_ext_sales_price")',
            ],
            "frequency": 25,
            "impact_score": 100.0,
            "compute_waste_sec": 100.0,
        }
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={
            "tpcds.sf_10000.catalog_sales": {"cs_ext_sales_price", "cs_item_sk"},
            "tpcds.sf_10000.item": {"i_item_id", "i_item_sk"},
        },
        catalog_column_types={
            "tpcds.sf_10000.catalog_sales": {"cs_ext_sales_price": "double", "cs_item_sk": "bigint"},
            "tpcds.sf_10000.item": {"i_item_id": "string", "i_item_sk": "bigint"},
        },
        catalog_table_types={
            "tpcds.sf_10000.catalog_sales": "MANAGED",
            "tpcds.sf_10000.item": "MANAGED",
        },
    )

    assert merged
    assert merged[0]["dimensions"] == ["i_item_id"]
    assert merged[0]["measures"] == ["SUM,cs_ext_sales_price"]


def test_merge_patterns_keeps_quoted_tpcds_customer_dimensions():
    patterns = [
        {
            "pattern_id": "tpcds_demo",
            "full_features": [
                "J:table(tpcds.sf_10000.customer)",
                "J:table(tpcds.sf_10000.customer_address)",
                "J:table(tpcds.sf_10000.customer_demographics)",
                'G:dim("cd_gender")',
                'G:dim("cd_marital_status")',
                'G:dim("cd_education_status")',
                'G:dim("cd_purchase_estimate")',
                'G:dim("cd_credit_rating")',
                "A:func(COUNT,*)",
            ],
            "frequency": 12,
            "impact_score": 120.0,
            "compute_waste_sec": 120.0,
            "example_sql": (
                "SELECT cd_gender, cd_marital_status, cd_education_status, "
                "cd_purchase_estimate, cd_credit_rating, COUNT(*) "
                "FROM tpcds.sf_10000.customer c, tpcds.sf_10000.customer_address ca, "
                "tpcds.sf_10000.customer_demographics "
                "WHERE c.c_current_addr_sk = ca.ca_address_sk "
                "AND cd_demo_sk = c.c_current_cdemo_sk "
                "GROUP BY cd_gender, cd_marital_status, cd_education_status, "
                "cd_purchase_estimate, cd_credit_rating"
            ),
        }
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={
            "tpcds.sf_10000.customer": {"c_current_addr_sk", "c_current_cdemo_sk"},
            "tpcds.sf_10000.customer_address": {"ca_address_sk", "ca_state"},
            "tpcds.sf_10000.customer_demographics": {
                "cd_demo_sk",
                "cd_gender",
                "cd_marital_status",
                "cd_education_status",
                "cd_purchase_estimate",
                "cd_credit_rating",
            },
        },
        catalog_column_types={
            "tpcds.sf_10000.customer": {"c_current_addr_sk": "bigint", "c_current_cdemo_sk": "bigint"},
            "tpcds.sf_10000.customer_address": {"ca_address_sk": "bigint", "ca_state": "string"},
            "tpcds.sf_10000.customer_demographics": {
                "cd_demo_sk": "bigint",
                "cd_gender": "string",
                "cd_marital_status": "string",
                "cd_education_status": "string",
                "cd_purchase_estimate": "int",
                "cd_credit_rating": "string",
            },
        },
        catalog_table_types={
            "tpcds.sf_10000.customer": "MANAGED",
            "tpcds.sf_10000.customer_address": "MANAGED",
            "tpcds.sf_10000.customer_demographics": "MANAGED",
        },
    )

    assert merged
    assert set(merged[0]["dimensions"]) == {
        "cd_gender",
        "cd_marital_status",
        "cd_education_status",
        "cd_purchase_estimate",
        "cd_credit_rating",
    }


def test_merge_patterns_can_drop_unstable_borderline_measures_with_adaptive_support(monkeypatch):
    def _fake_stability(_vectors, item_type, **_kwargs):
        if item_type == "A":
            return {
                "SUM,amount": 1.0,
                "SUM,marginal_amount": 0.05,
            }
        return {}

    monkeypatch.setattr(
        pattern_merger_module,
        "build_bootstrap_feature_stability",
        _fake_stability,
    )

    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(main.sales.orders)",
                "G:dim(common_region)",
                "A:func(SUM,amount)",
                "A:func(SUM,marginal_amount)",
            ],
            "effective_frequency": 1.1,
            "frequency": 1,
            "impact_score": 50.0,
            "compute_waste_sec": 50.0,
        },
        {
            "pattern_id": "p2",
            "full_features": [
                "J:table(main.sales.orders)",
                "G:dim(common_region)",
                "A:func(SUM,amount)",
            ],
            "effective_frequency": 1.0,
            "frequency": 1,
            "impact_score": 40.0,
            "compute_waste_sec": 40.0,
        },
        {
            "pattern_id": "p3",
            "full_features": [
                "J:table(main.sales.orders)",
                "G:dim(common_region)",
                "A:func(SUM,amount)",
            ],
            "effective_frequency": 1.0,
            "frequency": 1,
            "impact_score": 40.0,
            "compute_waste_sec": 40.0,
        },
        {
            "pattern_id": "p4",
            "full_features": [
                "J:table(main.sales.orders)",
                "G:dim(common_region)",
                "A:func(SUM,amount)",
            ],
            "effective_frequency": 1.0,
            "frequency": 1,
            "impact_score": 40.0,
            "compute_waste_sec": 40.0,
        },
        {
            "pattern_id": "p5",
            "full_features": [
                "J:table(main.sales.orders)",
                "G:dim(common_region)",
                "A:func(SUM,amount)",
            ],
            "effective_frequency": 1.0,
            "frequency": 1,
            "impact_score": 40.0,
            "compute_waste_sec": 40.0,
        },
    ]

    legacy = merge_patterns(
        patterns,
        catalog_columns={
            "main.sales.orders": {"common_region", "amount", "marginal_amount"},
        },
        catalog_column_types={
            "main.sales.orders": {"amount": "double", "marginal_amount": "double"},
        },
        catalog_table_types={
            "main.sales.orders": "MANAGED",
        },
    )
    adaptive = merge_patterns(
        patterns,
        catalog_columns={
            "main.sales.orders": {"common_region", "amount", "marginal_amount"},
        },
        catalog_column_types={
            "main.sales.orders": {"amount": "double", "marginal_amount": "double"},
        },
        catalog_table_types={
            "main.sales.orders": "MANAGED",
        },
        feature_support_bootstrap_n=256,
        feature_support_stability_weight=0.5,
        feature_support_adaptive_types=("A",),
    )

    assert legacy
    assert adaptive
    assert "common_region" in legacy[0]["dimensions"]
    assert "common_region" in adaptive[0]["dimensions"]
    assert "SUM,amount" in legacy[0]["measures"]
    assert "SUM,marginal_amount" in legacy[0]["measures"]
    assert "SUM,amount" in adaptive[0]["measures"]
    assert "SUM,marginal_amount" not in adaptive[0]["measures"]
    assert "bootstrap_stability" in adaptive[0]["measure_support"]["A:func(SUM,amount)"]


def test_merge_patterns_recovers_missing_source_tables_from_example_sql():
    patterns = [
        {
            "pattern_id": "recover-demo",
            "full_features": [
                "J:table(tpcds.sf_10000.customer)",
                "J:table(tpcds.sf_10000.date_dim)",
                "J:table(tpcds.sf_10000.store_sales)",
                "J:join(CROSS,tpcds.sf_10000.date_dim,ON:?)",
                "G:dim(cd_gender)",
                "G:dim(cd_marital_status)",
                "A:func(COUNT,*)",
                "A:func(SUM,ss_net_profit)",
            ],
            "frequency": 100,
            "impact_score": 1000.0,
            "compute_waste_sec": 1000.0,
            "example_sql": (
                "SELECT cd_gender, cd_marital_status, COUNT(*), SUM(ss_net_profit) "
                "FROM tpcds.sf_10000.customer c, tpcds.sf_10000.customer_demographics cd, "
                "tpcds.sf_10000.store_sales ss, tpcds.sf_10000.date_dim d "
                "WHERE c.c_customer_sk = ss.ss_customer_sk "
                "AND c.c_current_cdemo_sk = cd.cd_demo_sk "
                "AND ss.ss_sold_date_sk = d.d_date_sk "
                "GROUP BY cd_gender, cd_marital_status"
            ),
        }
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={
            "tpcds.sf_10000.customer": {"c_customer_sk", "c_current_cdemo_sk"},
            "tpcds.sf_10000.customer_demographics": {"cd_demo_sk", "cd_gender", "cd_marital_status"},
            "tpcds.sf_10000.store_sales": {"ss_customer_sk", "ss_sold_date_sk", "ss_net_profit"},
            "tpcds.sf_10000.date_dim": {"d_date_sk"},
        },
        catalog_column_types={
            "tpcds.sf_10000.store_sales": {"ss_net_profit": "double"},
        },
        catalog_table_types={
            "tpcds.sf_10000.customer": "MANAGED",
            "tpcds.sf_10000.customer_demographics": "MANAGED",
            "tpcds.sf_10000.store_sales": "MANAGED",
            "tpcds.sf_10000.date_dim": "MANAGED",
        },
    )

    assert merged
    group = merged[0]
    assert "tpcds.sf_10000.customer_demographics" in group["source_tables"]
    assert set(group["dimensions"]) == {"cd_gender", "cd_marital_status"}
    assert group.get("group_state", "ACTIVE") == "ACTIVE"


def test_merge_patterns_marks_no_grain_groups_invalid():
    patterns = [
        {
            "pattern_id": "no-grain",
            "full_features": [
                "J:table(main.sales.orders)",
                "A:func(COUNT,*)",
                "A:func(SUM,amount)",
            ],
            "frequency": 20,
            "impact_score": 200.0,
            "compute_waste_sec": 200.0,
            "example_sql": "SELECT COUNT(*), SUM(amount) FROM main.sales.orders",
        }
    ]

    merged = merge_patterns(
        patterns,
        catalog_columns={"main.sales.orders": {"amount"}},
        catalog_column_types={"main.sales.orders": {"amount": "double"}},
        catalog_table_types={"main.sales.orders": "MANAGED"},
    )

    assert merged
    group = merged[0]
    assert group["dimensions"] == []
    assert group["group_state"] == "INVALID"
    assert group["suppression_reason"] == "no mined grouping dimensions for metric view candidate"


COMPOSE_TOKEN = "compose#abcdef12"


def _composed_pattern(pattern_id, frequency):
    return {
        "pattern_id": pattern_id,
        "full_features": [
            "J:table(main.sales.orders)",
            "G:dim(region)",
            "A:func(SUM,amount)",
            "A:func(COUNT,amount)",
            f"C:compose({COMPOSE_TOKEN}|SUM,amount|COUNT,amount)",
        ],
        "frequency": frequency,
        "impact_score": 100.0,
        "compute_waste_sec": 100.0,
    }


def test_composed_measure_survives_consensus_with_its_components():
    patterns = [_composed_pattern("p1", 10), _composed_pattern("p2", 10)]
    merged = merge_patterns(
        patterns,
        catalog_columns={"main.sales.orders": {"region", "amount"}},
        catalog_column_types={"main.sales.orders": {"amount": "double", "region": "string"}},
        catalog_table_types={"main.sales.orders": "MANAGED"},
    )
    assert merged
    group = merged[0]
    assert group["composed_components"] == {COMPOSE_TOKEN: ["SUM,amount", "COUNT,amount"]}
    assert "COMPOSE," + COMPOSE_TOKEN in group["measures"]


def test_consensus_kinds_cover_every_kind_pattern_merger_consumes():
    import re
    from pathlib import Path

    from src.discovery_constants import CONSENSUS_FEATURE_KINDS

    source = Path(pattern_merger_module.__file__).read_text(encoding="utf-8")
    consumed = set(re.findall(r'startswith\("([A-Z]):', source))
    assert {"J", "G", "A", "W", "P", "C"} <= consumed
    assert consumed <= set(CONSENSUS_FEATURE_KINDS)
    assert "C" in CONSENSUS_FEATURE_KINDS
