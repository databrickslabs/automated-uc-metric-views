from copy import deepcopy

from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.backend.routes.workflow as workflow_module
from src.zero_dim_diagnostics import (
    NO_MINED_GRAIN,
    SCHEMA_COMPAT_STRIPPED,
    SOURCE_TABLE_OR_SCOPE_MISMATCH,
    classify_zero_dimension_group,
)


def test_classify_zero_dimension_group_no_mined_grain():
    result = classify_zero_dimension_group(
        {
            "group_id": "g1",
            "display_name": "No grain",
            "dimensions": [],
            "source_tables": ["main.sales.orders"],
            "dimension_support": {},
            "derived_expressions": {},
            "group_state": "ACTIVE",
        },
        member_patterns=[],
        cached_columns={"main.sales.orders": {"amount"}},
    )

    assert result["category"] == NO_MINED_GRAIN
    assert result["evidence"]["dimension_support_count"] == 0


def test_classify_zero_dimension_group_source_table_mismatch():
    result = classify_zero_dimension_group(
        {
            "group_id": "g2",
            "display_name": "Missing source table",
            "dimensions": [],
            "source_tables": ["tpcds.sf_10000.customer", "tpcds.sf_10000.store_sales"],
            "dimension_support": {
                "G:dim(cd_gender)": {
                    "selected": False,
                    "weighted_support": 10.0,
                    "support_ratio": 1.0,
                }
            },
            "derived_expressions": {},
            "group_state": "ACTIVE",
        },
        member_patterns=[
            {
                "pattern_id": "p1",
                "full_features": [
                    "J:table(tpcds.sf_10000.customer)",
                    "J:table(tpcds.sf_10000.customer_demographics)",
                    "J:table(tpcds.sf_10000.store_sales)",
                    "G:dim(cd_gender)",
                    "A:func(COUNT,*)",
                ],
            }
        ],
        cached_columns={
            "tpcds.sf_10000.customer": {"c_customer_sk"},
            "tpcds.sf_10000.store_sales": {"ss_customer_sk"},
        },
    )

    assert result["category"] == SOURCE_TABLE_OR_SCOPE_MISMATCH
    assert "tpcds.sf_10000.customer_demographics" in result["evidence"]["member_pattern_table_gap"]


def test_classify_zero_dimension_group_schema_compat_stripped():
    result = classify_zero_dimension_group(
        {
            "group_id": "g3",
            "display_name": "Compat stripped",
            "dimensions": [],
            "source_tables": ["main.sales.orders"],
            "dimension_support": {
                "G:dim(customer_segment)": {
                    "selected": False,
                    "weighted_support": 11.0,
                    "support_ratio": 1.0,
                }
            },
            "derived_expressions": {},
            "group_state": "ACTIVE",
        },
        member_patterns=[
            {
                "pattern_id": "p2",
                "full_features": [
                    "J:table(main.sales.orders)",
                    "G:dim(customer_segment)",
                    "A:func(SUM,amount)",
                ],
            }
        ],
        cached_columns={"main.sales.orders": {"amount"}},
    )

    assert result["category"] == SCHEMA_COMPAT_STRIPPED
    assert result["evidence"]["schema_compatible_dimension_tokens"] == []


def test_classify_zero_dimension_group_recovered_group_is_clean():
    result = classify_zero_dimension_group(
        {
            "group_id": "g4",
            "display_name": "Recovered dims",
            "dimensions": ["cd_gender", "cd_marital_status"],
            "source_tables": [
                "tpcds.sf_10000.customer",
                "tpcds.sf_10000.customer_demographics",
                "tpcds.sf_10000.store_sales",
            ],
            "dimension_support": {
                "G:dim(cd_gender)": {
                    "selected": True,
                    "weighted_support": 10.0,
                    "support_ratio": 1.0,
                }
            },
            "derived_expressions": {},
            "group_state": "ACTIVE",
        },
        member_patterns=[],
        cached_columns={
            "tpcds.sf_10000.customer_demographics": {"cd_gender", "cd_marital_status"},
        },
    )

    assert result["category"] == ""


def test_zero_dimension_route_returns_classification(monkeypatch):
    app = FastAPI()
    app.include_router(workflow_module.router)

    group_row = {
        "run_id": "run-1",
        "group_id": "g3",
        "display_name": "Compat stripped",
        "dimensions": [],
        "source_tables": ["main.sales.orders"],
        "join_features": [],
        "member_pattern_ids": ["p2"],
        "dimension_support": {
            "G:dim(customer_segment)": {
                "selected": False,
                "weighted_support": 11.0,
                "support_ratio": 1.0,
            }
        },
        "derived_expressions": {},
        "group_state": "ACTIVE",
        "status": "SUGGESTED",
        "suppression_reason": None,
        "total_impact": 77.0,
        "total_frequency": 9,
    }
    pattern_row = {
        "pattern_id": "p2",
        "full_features": [
            "J:table(main.sales.orders)",
            "G:dim(customer_segment)",
            "A:func(SUM,amount)",
        ],
        "feature_path": [],
        "feature_support": {},
        "example_sql": "SELECT customer_segment, SUM(amount) FROM main.sales.orders GROUP BY customer_segment",
    }

    def fake_fetch_val(query, params=None):
        if "SELECT run_id FROM automated_uc_metric_views.pipeline_runs" in query:
            return "run-1"
        if "SELECT COUNT(*) FROM automated_uc_metric_views.metric_view_candidates" in query:
            return 1
        raise AssertionError(query)

    def fake_fetch_all(query, params=None):
        if "FROM automated_uc_metric_views.metric_view_candidates" in query:
            return [deepcopy(group_row)]
        if "FROM automated_uc_metric_views.mv_candidates" in query:
            return [deepcopy(pattern_row)]
        if "FROM automated_uc_metric_views.mv_generation_diagnostics" in query:
            return []
        raise AssertionError(query)

    monkeypatch.setattr(workflow_module, "fetch_val", fake_fetch_val)
    monkeypatch.setattr(workflow_module, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(
        workflow_module,
        "_fetch_cached_spine_columns",
        lambda source_tables, preferred_run_id=None: ({"main.sales.orders": {"amount"}}, {}, {}),
    )

    client = TestClient(app)
    response = client.get("/metric-views/diagnostics/empty-dimensions")

    assert response.status_code == 200
    payload = response.json()
    assert payload["run_id"] == "run-1"
    assert payload["total"] == 1
    assert payload["category_counts"] == {SCHEMA_COMPAT_STRIPPED: 1}
    assert payload["groups"][0]["category"] == SCHEMA_COMPAT_STRIPPED
