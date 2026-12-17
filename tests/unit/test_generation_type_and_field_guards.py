"""Security checks: refusal of the MATERIALIZED_VIEW generation type, field visibility, identifier and YAML guards, threadpool.

Route tests run through FastAPI's
TestClient with the database and warehouse seams patched, so no workspace is contacted.
"""

from __future__ import annotations

import inspect
import json
from copy import deepcopy
from datetime import timedelta
from pathlib import Path

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import app.backend.routes.dashboard as dashboard_module
import app.backend.routes.management as management_module
import app.backend.routes.pipeline as pipeline_module
import app.backend.routes.settings as settings_module
import app.backend.routes.workflow as workflow_module
from app.backend.auth import CallerContext
from src.adoption import fleet_distinct_users, normalize_read_rows, summarize_reads
from src.ddl_guard import DDLRejected, metric_view_doc_tables, parse_metric_view_ddl
from src.metric_view_generator import _alias_for_table, build_compile_probe_sql, create_sql_with_materialization
from tests.unit.identity_helpers import auth_headers, make_request
from tests.unit.test_adoption import MV, NOW, _read

ROOT = Path(__file__).resolve().parents[2]
GOOD_DDL = (
    "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
    "version: 1.1\nsource: main.sales.orders\n$$"
)
FIELD_MAP = {"region": {"kind": "dimension", "name": "region", "expr": "region"}}
SECRET = "SECRET-warehouse-text-xyz"


def _mv_row(**overrides):
    row = {
        "id": 7,
        "status": "CREATED",
        "mv_name": "main.metric_views.sales_mv",
        "generation_type": "METRIC_VIEW",
        "group_id": None,
        "candidate_id": None,
        "validation_status": "VALIDATED",
        "created_by": "owner@example.com",
        "field_map": json.dumps(FIELD_MAP),
        "approved_ddl": GOOD_DDL,
        "materialization_plan": json.dumps({"materialization": None, "eligibility_reason": SECRET}),
        "linked_pattern_ids": json.dumps([]),
        "ddl": GOOD_DDL,
        "compile_probe_sql": f"SELECT {SECRET}",
        "uc_tags": {},
        "mv_description": "",
        "error_message": f"failed near {SECRET}",
    }
    row.update(overrides)
    return row


def _ctx(admin=False, *identities):
    return CallerContext(
        user_name=(identities[0] if identities else "nobody@example.com"),
        identities=frozenset(identities),
        groups=frozenset(),
        is_admin=admin,
    )


# --- the MATERIALIZED_VIEW generation type is removed --------------------------------


def test_generation_type_accepts_only_metric_view():
    assert workflow_module._normalize_generation_type("METRIC_VIEW") == "METRIC_VIEW"
    assert workflow_module._normalize_generation_type(None) == "METRIC_VIEW"
    assert workflow_module._normalize_generation_type("") == "METRIC_VIEW"
    with pytest.raises(HTTPException) as legacy:
        workflow_module._normalize_generation_type("MATERIALIZED_VIEW")
    assert legacy.value.status_code == 400
    assert legacy.value.detail == "generation_type MATERIALIZED_VIEW is not supported"
    with pytest.raises(HTTPException) as other:
        workflow_module._normalize_generation_type("TABLE")
    assert other.value.status_code == 400


def test_generate_route_refuses_the_legacy_type(monkeypatch, identities):
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "sp-token")
    monkeypatch.setattr(workflow_module, "fetch_all", lambda *a, **k: [])
    client = TestClient(_app(workflow_module.router))
    resp = client.post(
        "/mv/generate",
        json={"candidate_id": 1, "generation_type": "MATERIALIZED_VIEW"},
        headers=auth_headers("tok-owner"),
    )
    assert resp.status_code == 400
    assert "MATERIALIZED_VIEW is not supported" in resp.text


def _app(router):
    app = FastAPI()
    app.include_router(router)
    return app


@pytest.fixture
def legacy(monkeypatch, identities):
    """A MATERIALIZED_VIEW row owned by owner@example.com, with every SQL seam recorded."""
    row = _mv_row(generation_type="MATERIALIZED_VIEW", mv_name="main.metric_views.grain_mv", status="CREATED")
    state = {"row": row, "executed": [], "ran": []}

    class Exec:
        def __init__(self, *args, **kwargs):
            pass

        def execute(self, sql, **kwargs):
            state["ran"].append(sql)
            return {"statement_id": "s", "result": {"data_array": []}, "status": {"state": "SUCCEEDED"}}

    monkeypatch.setattr(
        workflow_module, "fetch_one", lambda sql, params=None: dict(state["row"]) if "mv_status" in sql else None
    )
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "execute", lambda sql, params=None: state["executed"].append(sql))
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "sp-token")
    monkeypatch.setattr(workflow_module, "get_workspace_host", lambda: "https://host")
    monkeypatch.setattr(workflow_module, "get_warehouse_id", lambda: "wh")
    monkeypatch.setattr("src.sql_executor.SQLExecutor", Exec)
    state["client"] = TestClient(_app(workflow_module.router))
    return state


def test_legacy_rows_cannot_be_created(legacy):
    resp = legacy["client"].post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 409
    assert resp.json()["detail"] == "only metric views are supported; regenerate as a metric view"
    assert legacy["ran"] == []


def test_legacy_rollback_is_admin_only_and_drops_the_legacy_kind(legacy):
    owner = legacy["client"].post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert owner.status_code == 409
    assert legacy["ran"] == []

    admin = legacy["client"].post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-admin"))
    assert admin.status_code == 200
    assert legacy["ran"] == ["DROP MATERIALIZED VIEW IF EXISTS `main`.`metric_views`.`grain_mv`"]


def test_legacy_rows_cannot_be_regenerated_as_ddl_edits(legacy):
    resp = legacy["client"].put("/mv/7/ddl", json={"ddl": GOOD_DDL}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 409
    assert resp.json()["detail"] == "only metric views are supported; regenerate as a metric view"


def test_frontend_offers_no_materialized_view_generation():
    src = ROOT / "app" / "frontend" / "src"
    hits = [p for p in src.rglob("*") if p.is_file() and "MATERIALIZED_VIEW" in p.read_text(errors="ignore")]
    assert hits == []


# --- field visibility on the MV list and detail ------------------------------------------


def test_owner_keeps_internals_and_others_lose_them():
    owner = management_module._mv_row_for_caller(_mv_row(), _ctx(False, "owner@example.com"))
    assert owner["approved_ddl"] == GOOD_DDL
    assert owner["field_map"] == json.dumps(FIELD_MAP)
    assert owner["ddl"] == GOOD_DDL

    other = management_module._mv_row_for_caller(_mv_row(), _ctx(False, "other@example.com"))
    assert other["approved_ddl"] is None
    assert other["field_map"] == {}
    assert other["ddl"] == ""
    assert other["created_by"] is None
    assert other["is_owner"] is False
    assert "compile_probe_sql" not in other
    assert SECRET not in json.dumps(other)

    admin = management_module._mv_row_for_caller(_mv_row(), _ctx(True, "admin@example.com"))
    assert admin["approved_ddl"] == GOOD_DDL
    assert admin["field_map"] == json.dumps(FIELD_MAP)
    assert admin["materialization_plan"]["eligibility_reason"] == SECRET
    assert admin["error_message"] == f"failed near {SECRET}"


def test_eligibility_reason_is_dropped_for_non_admins_only():
    row = _mv_row()
    owner = management_module._mv_row_for_caller(row, _ctx(False, "owner@example.com"))
    assert "eligibility_reason" not in owner["materialization_plan"]
    assert owner["materialization_plan"]["materialization"] is None


def _detail_fakes(monkeypatch, validations):
    row = _mv_row()

    def fake_one(sql, params=None):
        return dict(row) if "mv_status" in sql else None

    monkeypatch.setattr(management_module, "fetch_one", fake_one)
    monkeypatch.setattr(management_module, "fetch_all", lambda sql, params=None: deepcopy(validations))


def test_detail_generic_reasons_and_no_internals_for_other_users(monkeypatch, identities):
    validations = [
        {
            "id": 1,
            "outcome": "NOT_COVERED",
            "reason": f"rewriter saw {SECRET}",
            "original_sql": "SELECT 1",
            "rewritten_sql": None,
            "sample_diff": [{"v": SECRET}],
        }
    ]
    _detail_fakes(monkeypatch, validations)
    other = management_module.get_mv_detail(7, make_request("tok-other"))
    assert other["mv"]["approved_ddl"] is None
    assert other["mv"]["field_map"] == {}
    assert "eligibility_reason" not in other["mv"]["materialization_plan"]
    assert other["validations"][0]["reason"] == "The operation failed. Ask an app admin for the details."
    assert SECRET not in json.dumps(other)

    _detail_fakes(monkeypatch, validations)
    admin = management_module.get_mv_detail(7, make_request("tok-admin"))
    assert admin["validations"][0]["reason"] == f"rewriter saw {SECRET}"
    assert admin["mv"]["approved_ddl"] == GOOD_DDL


# --- reader identities are not stored or returned ----------------------------------------


def test_summaries_carry_counts_not_user_keys():
    reads = normalize_read_rows(
        [
            _read(at=NOW - timedelta(days=1), statement="s-a", user="alice@example.com"),
            _read(at=NOW - timedelta(days=2), statement="s-b", user="bob@example.com"),
            _read(
                mv="main.metric_views.other_mv", at=NOW - timedelta(days=3), statement="s-c", user="alice@example.com"
            ),
        ]
    )
    summary = summarize_reads(reads, now=NOW)[MV.lower()]
    assert "user_keys" not in summary
    assert summary["distinct_users_30d"] == 2
    assert "alice@example.com" not in json.dumps(summarize_reads(reads, now=NOW))


def test_fleet_count_is_distinct_across_views_inside_the_window():
    reads = normalize_read_rows(
        [
            _read(at=NOW - timedelta(days=1), user="alice@example.com"),
            _read(mv="main.metric_views.other_mv", at=NOW - timedelta(days=2), user="alice@example.com"),
            _read(mv="main.metric_views.other_mv", at=NOW - timedelta(days=5), user="carol@example.com"),
            _read(at=NOW - timedelta(days=45), user="old@example.com"),
        ]
    )
    assert fleet_distinct_users(reads, now=NOW) == 2


def test_detail_response_drops_stored_user_keys_for_every_caller(monkeypatch, identities):
    row = _mv_row(adoption_summary={"usage": {"reads_30d": 3, "user_keys": ["aaaa", "bbbb"], "distinct_users_30d": 2}})
    monkeypatch.setattr(
        management_module, "fetch_one", lambda sql, params=None: dict(row) if "mv_status" in sql else None
    )
    monkeypatch.setattr(management_module, "fetch_all", lambda *a, **k: [])
    for token in ("tok-admin", "tok-other"):
        out = management_module.get_mv_detail(7, make_request(token))
        usage = out["mv"]["adoption_summary"]["usage"]
        assert "user_keys" not in usage
        assert usage["distinct_users_30d"] == 2


def test_refresh_notebook_no_longer_stores_reader_identities():
    text = (ROOT / "app" / "notebooks" / "refresh_mv_adoption.py").read_text()
    assert '"user_keys": []' not in text  # the empty default carries no identity list
    assert "fleet_distinct_users_30d" in text


# --- synchronous work is off the event loop ----------------------------------------------


def test_generate_non_stream_path_runs_in_the_threadpool(monkeypatch, identities):
    calls = []

    ran = []

    def fake_execute(request, body, on_progress=None):
        ran.append(len(calls))
        return {"ran": True}

    real = workflow_module.run_in_threadpool

    async def spy(func, *args, **kwargs):
        calls.append(func.__name__)
        return await real(func, *args, **kwargs)

    monkeypatch.setattr(workflow_module, "_execute_generate_mv", fake_execute)
    monkeypatch.setattr(workflow_module, "run_in_threadpool", spy)
    resp = TestClient(_app(workflow_module.router)).post(
        "/mv/generate",
        json={"candidate_id": 1},
        headers=auth_headers("tok-owner"),
    )
    assert resp.status_code == 200 and resp.json() == {"ran": True}
    # The execute function runs inside the single threadpool call, wrapped so the thread releases its slot.
    assert calls == ["_run_and_release"] and ran == [1]


def test_create_and_validate_non_stream_paths_run_in_the_threadpool(monkeypatch, identities):
    seen = []

    ran = []

    async def spy(func, *args, **kwargs):
        seen.append(func.__name__)
        return func(*args, **kwargs)

    monkeypatch.setattr(workflow_module, "run_in_threadpool", spy)

    def fake_create(request, body, on_progress=None):
        ran.append("fake_create")
        return {"status": "CREATED"}

    def fake_validate(request, body, on_progress=None, cancel_event=None):
        ran.append("fake_validate")
        return {"status": "VALIDATED"}

    monkeypatch.setattr(workflow_module, "_execute_create_mv", fake_create)
    monkeypatch.setattr(workflow_module, "_execute_validate_mv", fake_validate)
    client = TestClient(_app(workflow_module.router))
    assert client.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner")).status_code == 200
    assert client.post("/mv/validate", json={"mv_status_id": 7}, headers=auth_headers("tok-owner")).status_code == 200
    assert seen == ["_run_and_release", "_run_and_release"]
    assert ran == ["fake_create", "fake_validate"]


@pytest.mark.parametrize(
    "module,names",
    [
        (
            workflow_module,
            [
                "list_metric_view_candidates",
                "get_metric_view_detail",
                "get_metric_view_examples",
                "list_zero_dimension_groups",
                "list_mv_diagnostics",
            ],
        ),
        (management_module, ["list_mvs", "get_mv_detail"]),
        (dashboard_module, ["get_dashboard"]),
        (pipeline_module, ["list_pipeline_runs", "get_pipeline_steps", "get_job_status", "trigger_pipeline"]),
        (settings_module, ["get_config", "update_config", "get_adoption_schedule", "update_adoption_schedule"]),
    ],
)
def test_blocking_handlers_are_sync_so_fastapi_uses_the_threadpool(module, names):
    for name in names:
        assert not inspect.iscoroutinefunction(getattr(module, name)), name


def test_mutations_keep_async_only_to_read_the_body():
    for name in ("finalize_mv", "update_ddl", "rollback_mv", "update_materialization_schedule"):
        handler = getattr(workflow_module, name)
        assert inspect.iscoroutinefunction(handler), name
        assert not inspect.iscoroutinefunction(getattr(workflow_module, "_" + name)), name


# --- non-admin activity messages are generic ---------------------------------------------


def test_non_admin_activity_is_event_and_object_name_only(monkeypatch, identities):
    activity = [
        {
            "event_type": "MV_MATERIALIZATION_DROPPED",
            "entity_type": "mv_status",
            "entity_id": 7,
            "message": f"Created without materialization: {SECRET}",
            "user_email": "owner@example.com",
            "created_at": None,
        },
        {
            "event_type": "MV_VALIDATED",
            "entity_type": "mv_status",
            "entity_id": 7,
            "message": f"Validation VALIDATED: mismatch {SECRET}",
            "user_email": "owner@example.com",
            "created_at": None,
        },
    ]

    def fake_all(sql, params=None):
        if "activity_log" in sql:
            return deepcopy(activity)
        if "mv_status" in sql and "mv_name" in sql:
            return [{"id": 7, "mv_name": "main.metric_views.sales_mv"}]
        return []

    monkeypatch.setattr(dashboard_module, "fetch_val", lambda *a, **k: 0)
    monkeypatch.setattr(dashboard_module, "fetch_one", lambda *a, **k: {})
    monkeypatch.setattr(dashboard_module, "fetch_all", fake_all)
    client = TestClient(_app(dashboard_module.router))

    non_admin = client.get("/dashboard", headers=auth_headers("tok-other")).json()
    messages = [row["message"] for row in non_admin["activity"]]
    assert messages == [
        "MV_MATERIALIZATION_DROPPED: main.metric_views.sales_mv",
        "MV_VALIDATED: main.metric_views.sales_mv",
    ]
    assert SECRET not in json.dumps(non_admin)

    admin = client.get("/dashboard", headers=auth_headers("tok-admin")).json()
    assert SECRET in json.dumps(admin)


# --- join names are simple identifiers --------------------------------------------------


@pytest.mark.parametrize("name", ["bad-name", "two words", "a.b", "1leading", "", None])
def test_join_names_must_be_simple_identifiers(name):
    doc = {
        "source": "main.sales.orders",
        "joins": [{"name": name, "source": "main.sales.customers", "on": "source.id = bad.id"}],
    }
    with pytest.raises(DDLRejected):
        metric_view_doc_tables(doc)


def test_valid_join_name_is_accepted():
    doc = {
        "source": "main.sales.orders",
        "joins": [{"name": "customers", "source": "main.sales.customers", "on": "source.id = customers.id"}],
    }
    assert metric_view_doc_tables(doc) == ["main.sales.orders", "main.sales.customers"]


def test_generator_aliases_are_identifiers_and_probe_skips_bad_names():
    alias = _alias_for_table("main.sales.my-table", set())
    assert alias == "my_table"
    assert _alias_for_table("main.sales.2024", set()) == "t_2024"
    doc = {
        "source": "main.sales.orders",
        "joins": [{"name": "bad name", "source": "main.sales.customers", "on": "source.id = `bad name`.id"}],
        "dimensions": [{"name": "d", "expr": "source.id"}],
    }
    probe = build_compile_probe_sql(doc) or ""
    assert "LEFT JOIN" not in probe


# --- stored YAML is read strictly, and the rewritten DDL is re-validated ------------------

JOINED_DDL = (
    "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
    "version: 1.1\n"
    "source: main.sales.orders\n"
    "joins:\n"
    "  - name: customers\n"
    "    source: main.sales.customers\n"
    "    on: source.cust_id = customers.id\n"
    "dimensions:\n"
    "  - name: region\n"
    "    expr: customers.region\n"
    "measures:\n"
    "  - name: total\n"
    "    expr: SUM(source.amount)\n"
    "$$"
)


def test_rewrite_keeps_the_join_condition_and_quotes_on_keys():
    out = create_sql_with_materialization(JOINED_DDL, None)
    assert "'on': source.cust_id = customers.id" in out
    assert "\n    on:" not in out and "true:" not in out
    doc = parse_metric_view_ddl(out).doc
    assert doc["joins"][0]["on"] == "source.cust_id = customers.id"


def test_rewrite_refuses_duplicate_keys_and_bad_join_names():
    duplicated = JOINED_DDL.replace("version: 1.1\n", "version: 1.1\nversion: 1.1\n")
    with pytest.raises(DDLRejected):
        create_sql_with_materialization(duplicated, None)
    bad = JOINED_DDL.replace("name: customers", "name: cust-omers")
    with pytest.raises(DDLRejected):
        create_sql_with_materialization(bad, None)


def test_rewrite_applies_the_same_document_checks_as_an_edit():
    unsafe = JOINED_DDL.replace("expr: SUM(source.amount)", "expr: (SELECT 1 FROM main.hr.secret)")
    with pytest.raises(DDLRejected):
        create_sql_with_materialization(unsafe, None)


# --- a schedule change resets validation like a DDL edit ---------------------------------


def test_schedule_update_resets_validation_and_status(monkeypatch, identities):
    row = _mv_row(
        status="FINALIZED",
        materialization_plan=json.dumps(
            {
                "materialization": {"schedule": "every 6 hours", "mode": "relaxed", "materialized_views": []},
                "schedule": "every 6 hours",
            }
        ),
    )
    executed = []
    monkeypatch.setattr(
        workflow_module, "fetch_one", lambda sql, params=None: dict(row) if "mv_status" in sql else None
    )
    monkeypatch.setattr(workflow_module, "fetch_all", lambda *a, **k: [])
    monkeypatch.setattr(workflow_module, "execute", lambda sql, params=None: executed.append(sql))
    import src.metric_view_generator as gen_module

    monkeypatch.setattr(gen_module, "create_sql_with_materialization", lambda ddl, block, **kw: GOOD_DDL)
    resp = TestClient(_app(workflow_module.router)).put(
        "/mv/7/schedule",
        json={"schedule": "every 2 hours"},
        headers=auth_headers("tok-admin"),
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["revalidation_required"] is True
    sql = executed[-1]
    assert "validation_status = NULL" in sql and "validated_at = NULL" in sql
    assert "'PREVIEWING'" in sql


# --- non-string values are refused, not skipped ------------------------------------------


@pytest.mark.parametrize(
    "doc",
    [
        {"source": "main.s.t", "dimensions": [{"name": "d", "expr": ["x"]}]},
        {"source": "main.s.t", "measures": [{"name": "m", "expr": 5}]},
        {"source": "main.s.t", "filter": ["a = 1"]},
        {"source": "main.s.t", "joins": [{"name": "u", "source": "main.s.u", "on": {"a": 1}}]},
    ],
)
def test_non_string_expression_values_are_refused(doc):
    with pytest.raises(DDLRejected):
        metric_view_doc_tables(doc)


# --- sqlglot is pinned to the tested version ---------------------------------------------


def test_sqlglot_is_pinned_to_the_tested_version():
    pins = [
        line.strip()
        for line in (ROOT / "app" / "requirements.txt").read_text().splitlines()
        if line.strip().startswith("sqlglot")
    ]
    assert pins == ["sqlglot==30.23.0"]
    import sqlglot

    assert sqlglot.__version__ == "30.23.0"


# --- infrastructure config keys are admin-only ------------------------------------------


def test_non_admins_do_not_see_infrastructure_config(monkeypatch, identities):
    rows = [
        {"key": "output_catalog", "value": "main", "updated_at": None, "updated_by": "admin@example.com"},
        {"key": "discovery_existing_cluster_id", "value": "0123-456789-abcdef", "updated_at": None, "updated_by": None},
        {"key": "discovery_cluster_node_type_id", "value": "i3.xlarge", "updated_at": None, "updated_by": None},
        {"key": "consumer_principals", "value": "grp-analysts", "updated_at": None, "updated_by": None},
    ]
    monkeypatch.setattr(settings_module, "fetch_all", lambda sql, params=None: deepcopy(rows))
    client = TestClient(_app(settings_module.router))
    other = client.get("/config", headers=auth_headers("tok-other")).json()
    keys = {item["key"] for item in other["items"]}
    assert "output_catalog" in keys
    assert keys.isdisjoint({"discovery_existing_cluster_id", "discovery_cluster_node_type_id", "consumer_principals"})
    admin = client.get("/config", headers=auth_headers("tok-admin")).json()
    assert {"discovery_existing_cluster_id", "consumer_principals"} <= {item["key"] for item in admin["items"]}


# --- pipeline run reads never write -----------------------------------------------------


def test_non_admin_pipeline_reads_do_not_repair_or_poll(monkeypatch, identities):
    rows = [
        {"id": 1, "run_id": "r1", "status": "FAILED", "databricks_run_id": 11, "triggered_by": "x@example.com"},
        {"id": 2, "run_id": "r2", "status": "RUNNING", "databricks_run_id": 22, "triggered_by": "x@example.com"},
    ]
    repaired = []
    monkeypatch.setattr(pipeline_module, "fetch_all", lambda sql, params=None: deepcopy(rows))
    monkeypatch.setattr(pipeline_module, "_repair_false_failed_run", lambda run_id: repaired.append(run_id))

    def no_sdk():
        raise AssertionError("non-admin reads must not poll or write run state")

    monkeypatch.setattr(pipeline_module, "_get_sdk_client", no_sdk)
    other = pipeline_module.list_pipeline_runs(make_request("tok-other"))
    assert repaired == []
    assert [r["status"] for r in other["runs"]] == ["FAILED", "RUNNING"]

    monkeypatch.setattr(pipeline_module, "_get_sdk_client", lambda: _FakeSdk())
    pipeline_module.list_pipeline_runs(make_request("tok-admin"))
    assert repaired == ["r1"]


class _FakeSdk:
    class jobs:  # mirrors the SDK attribute path
        @staticmethod
        def get_run(run_id):
            raise RuntimeError("no workspace in tests")


def test_generate_style_payload_drops_planner_eligibility_reason_for_non_admins():
    from app.backend.redact import redact_payload

    payload = {"materialization_plan": {"eligible": False, "eligibility_reason": "CREATE failed: [ERR] at host"}}
    assert "eligibility_reason" not in redact_payload(payload)["materialization_plan"]
    assert redact_payload(payload)["materialization_plan"]["eligible"] is False
