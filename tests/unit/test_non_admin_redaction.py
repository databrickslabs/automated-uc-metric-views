"""Non-admin leaks of error text, probe SQL, derived SQL, meta errors,
consumer principals, job run links and read-side writes. Every test checks that a non-admin does
not see the sensitive value and that an admin still does.
"""

import json
from copy import deepcopy
from types import SimpleNamespace

from fastapi import BackgroundTasks, FastAPI
from fastapi.testclient import TestClient

import app.backend.routes.adoption as adoption_module
import app.backend.routes.cost as cost_module
import app.backend.routes.dashboard as dashboard_module
import app.backend.routes.impact as impact_module
import app.backend.routes.management as management_module
import app.backend.routes.pipeline as pipeline_module
import app.backend.routes.workflow as workflow_module
from app.backend.redact import GENERIC_FAILURE_TEXT
from tests.unit.identity_helpers import auth_headers, make_request, run_handler
from tests.unit.test_identity_authorization import GROUP_ROW, MV_ROW, Rec

SECRET = "acme-secret"


def _client(*routers):
    app = FastAPI()
    for router in routers:
        app.include_router(router)
    return TestClient(app)


def _ndjson(text: str) -> list:
    return [json.loads(line) for line in text.splitlines() if line.strip()]


# --- NDJSON error events -------------------------------------------------------------


def test_1_ndjson_error_events_are_generic_for_non_admins(monkeypatch, identities):
    def boom(request, body, on_progress=None, cancel_event=None):
        raise RuntimeError(f"warehouse rejected statement with literal '{SECRET}'")

    monkeypatch.setattr(workflow_module, "_execute_generate_mv", boom)
    client = _client(workflow_module.router)
    body = {"group_id": "g1", "stream": True}

    non_admin = _ndjson(client.post("/mv/generate", json=body, headers=auth_headers("tok-other")).text)
    err = [e for e in non_admin if e.get("type") == "error"][0]
    assert SECRET not in json.dumps(non_admin)
    assert err["detail"] == GENERIC_FAILURE_TEXT
    assert len(err["error_id"]) == 32  # uuid4 hex

    admin = _ndjson(client.post("/mv/generate", json=body, headers=auth_headers("tok-admin")).text)
    admin_err = [e for e in admin if e.get("type") == "error"][0]
    assert SECRET in admin_err["detail"]
    assert admin_err["error_id"]


# --- mv_status.error_message on list and detail --------------------------------------


def _stored_failure_row():
    return dict(
        MV_ROW,
        status="FAILED",
        error_message=f"CREATE VIEW failed near '{SECRET}' on warehouse wh-123",
        compile_probe_sql=f"SELECT '{SECRET}' FROM main.sales.orders",
        created_at=None,
    )


def test_2_mv_error_message_is_generic_on_list_and_detail(monkeypatch, identities):
    row = _stored_failure_row()
    monkeypatch.setattr(management_module, "fetch_val", lambda *a, **k: 1)
    monkeypatch.setattr(
        management_module,
        "fetch_all",
        lambda sql, params=None: [dict(row)] if "mv_status WHERE" in sql else [],
    )
    monkeypatch.setattr(
        management_module,
        "fetch_one",
        lambda sql, params=None: dict(row) if "mv_status" in sql else None,
    )
    client = _client(management_module.router)

    listed = client.get("/mv/list", headers=auth_headers("tok-other")).json()
    assert SECRET not in json.dumps(listed)
    assert listed["items"][0]["error_message"] == "The operation failed. Ask an app admin for the details."

    detail = client.get("/mv/7", headers=auth_headers("tok-other")).json()
    assert SECRET not in json.dumps(detail)
    assert detail["mv"]["error_message"] != row["error_message"]

    admin_detail = client.get("/mv/7", headers=auth_headers("tok-admin")).json()
    assert SECRET in admin_detail["mv"]["error_message"]


# --- compile_probe_sql is omitted from generate responses and /mv/{id} ------------------


def test_3_compile_probe_sql_is_dropped_for_non_admins_on_generate_and_detail(monkeypatch, identities):
    probe = f"SELECT '{SECRET}' AS probe"
    generated = {"mv_name": "main.metric_views.sales_mv", "compile_probe_sql": probe, "status": "PREVIEWING"}
    assert SECRET not in json.dumps(workflow_module._for_caller(make_request("tok-other"), deepcopy(generated)))
    assert workflow_module._for_caller(make_request("tok-admin"), deepcopy(generated))["compile_probe_sql"] == probe

    row = _stored_failure_row()
    monkeypatch.setattr(
        management_module, "fetch_one", lambda sql, params=None: dict(row) if "mv_status" in sql else None
    )
    monkeypatch.setattr(management_module, "fetch_all", lambda sql, params=None: [])
    client = _client(management_module.router)
    assert "compile_probe_sql" not in client.get("/mv/7", headers=auth_headers("tok-other")).json()["mv"]
    admin_mv = client.get("/mv/7", headers=auth_headers("tok-admin")).json()["mv"]
    assert admin_mv["compile_probe_sql"] == row["compile_probe_sql"]


# --- meta.last_error on cost overview and mv-impact ----------------------------------


def test_4_meta_last_error_is_generic_on_cost_overview_and_impact(monkeypatch, identities):
    raw = f"refresh failed: warehouse text {SECRET}"
    cost_doc = {"payload": {"totals": {}}, "meta": {"has_data": True, "last_error": raw}}
    monkeypatch.setattr(cost_module, "_get_cost_overview_document", lambda days: deepcopy(cost_doc))
    monkeypatch.setattr(cost_module, "should_refresh_document", lambda document, force=False: False)

    def cost(token):
        return run_handler(cost_module.get_cost_overview(BackgroundTasks(), make_request(token), days=30))

    assert SECRET not in json.dumps(cost("tok-other"))
    assert cost("tok-other")["meta"]["last_error"]
    assert cost("tok-admin")["meta"]["last_error"] == raw

    impact_doc = {"payload": {"details": []}, "meta": {"has_data": True, "last_error": raw}}
    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: deepcopy(impact_doc))
    monkeypatch.setattr(impact_module, "should_refresh_document", lambda document, force=False: False)

    def impact(token):
        return run_handler(impact_module.get_mv_impact(BackgroundTasks(), make_request(token), force=False))

    assert SECRET not in json.dumps(impact("tok-other"))
    assert impact("tok-admin")["meta"]["last_error"] == raw


# --- derived_expressions masked for non-admins ---------------------------------------


def test_5_derived_expressions_are_masked_for_non_admins(monkeypatch, identities):
    group = dict(
        GROUP_ROW,
        derived_expressions={"big_region": f"SUM(amount) FILTER (WHERE region = '{SECRET}')"},
    )
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: deepcopy(group) if "metric_view_candidates" in sql else None,
    )
    monkeypatch.setattr(workflow_module, "schedule_group_naming", lambda *a, **k: [])
    client = _client(workflow_module.router)

    non_admin = client.get("/metric-views/g1", headers=auth_headers("tok-other")).json()
    assert SECRET not in json.dumps(non_admin)
    assert non_admin["derived_expressions"]["big_region"].startswith("SUM(amount)")

    admin = client.get("/metric-views/g1", headers=auth_headers("tok-admin")).json()
    assert admin["derived_expressions"]["big_region"] == group["derived_expressions"]["big_region"]


def test_5_derived_expressions_masked_in_empty_dimension_payloads(identities):
    payload = {"groups": [{"derived_expressions": {"d": f"CAST(amount AS INT) + {SECRET!r}"}}]}
    masked = workflow_module._for_caller(make_request("tok-other"), deepcopy(payload))
    assert SECRET not in json.dumps(masked)
    assert workflow_module._for_caller(make_request("tok-admin"), deepcopy(payload)) == payload


# --- generic error text (dashboard activity, rollback 502, adoption, job-status) -----


def test_6_dashboard_failure_activity_is_generic_for_non_admins(monkeypatch, identities):
    activity = [
        {
            "event_type": "MV_FAILED",
            "entity_type": "mv_status",
            "entity_id": 7,
            "message": f"Creation failed: near '{SECRET}'",
            "user_email": "owner@example.com",
            "created_at": None,
        }
    ]
    monkeypatch.setattr(dashboard_module, "fetch_val", lambda *a, **k: 0)
    monkeypatch.setattr(dashboard_module, "fetch_one", lambda *a, **k: {})
    monkeypatch.setattr(
        dashboard_module,
        "fetch_all",
        lambda sql, params=None: deepcopy(activity) if "activity_log" in sql else [],
    )
    client = _client(dashboard_module.router)

    non_admin = client.get("/dashboard", headers=auth_headers("tok-other")).json()
    assert SECRET not in json.dumps(non_admin)
    admin = client.get("/dashboard", headers=auth_headers("tok-admin")).json()
    assert SECRET in json.dumps(admin)


def test_6_rollback_502_is_generic_for_non_admins(monkeypatch, identities):
    class Boom:
        def __init__(self, host, warehouse, token):
            pass

        def execute(self, sql, **kwargs):
            raise RuntimeError(f"DROP refused: {SECRET} is not a view")

    rec = Rec(deepcopy(MV_ROW))
    monkeypatch.setattr(workflow_module, "fetch_one", rec.fetch_one)
    # No other live row uses the name, so the created object is the one the DROP targets.
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(workflow_module, "execute", rec.execute)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "sp-token")
    monkeypatch.setattr(workflow_module, "get_workspace_host", lambda: "https://host")
    monkeypatch.setattr(workflow_module, "get_warehouse_id", lambda: "wh")
    monkeypatch.setattr("src.sql_executor.SQLExecutor", Boom)
    client = _client(workflow_module.router)

    resp = client.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 502
    assert SECRET not in resp.text
    assert "error_id" in resp.text

    admin = client.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-admin"))
    assert admin.status_code == 502
    assert SECRET in admin.json()["detail"]


def test_6_adoption_status_502_is_generic_for_non_admins(monkeypatch, identities):
    class Jobs:
        def get_run(self, run_id):
            raise RuntimeError(f"jobs API said {SECRET}")

    monkeypatch.setattr(adoption_module, "resolve_adoption_job_id", lambda: 1)
    monkeypatch.setattr(
        adoption_module,
        "_config_value",
        lambda key: "77" if key == adoption_module.LAST_RUN_KEY else None,
    )
    monkeypatch.setattr(adoption_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr(adoption_module, "_get_sdk_client", lambda: SimpleNamespace(jobs=Jobs()))
    client = _client(adoption_module.router)

    non_admin = client.get("/adoption/status", headers=auth_headers("tok-other"))
    assert non_admin.status_code == 502
    assert SECRET not in non_admin.text

    admin = client.get("/adoption/status", headers=auth_headers("tok-admin"))
    assert admin.status_code == 502
    assert SECRET in admin.json()["detail"]


def test_6_adoption_trigger_500_is_generic_for_non_admins(monkeypatch, identities):
    class Jobs:
        def run_now(self, job_id, notebook_params):
            raise RuntimeError(f"run_now refused {SECRET}")

    monkeypatch.setattr(adoption_module, "resolve_adoption_job_id", lambda: 1)
    monkeypatch.setattr(adoption_module, "_config_value", lambda key: None)
    # Win the refresh slot without a database; the failed run_now gives it back.
    monkeypatch.setattr(adoption_module, "_claim_refresh_slot", lambda claimed_at, user: "")
    monkeypatch.setattr(adoption_module, "_release_refresh_slot", lambda claimed_at, previous: None)
    monkeypatch.setattr(adoption_module, "_get_sdk_client", lambda: SimpleNamespace(jobs=Jobs()))
    monkeypatch.setattr(adoption_module, "adoption_notebook_params", lambda **kwargs: {})
    client = _client(adoption_module.router)

    non_admin = client.post("/adoption/refresh", headers=auth_headers("tok-other"))
    assert non_admin.status_code == 500
    assert SECRET not in non_admin.text

    admin = client.post("/adoption/refresh", headers=auth_headers("tok-admin"))
    assert admin.status_code == 500
    assert SECRET in admin.json()["detail"]


def test_6_pipeline_job_status_500_is_generic_for_non_admins(monkeypatch, identities):
    class Jobs:
        def get_run(self, run_id):
            raise RuntimeError(f"jobs API said {SECRET}")

    monkeypatch.setattr(
        pipeline_module,
        "fetch_one",
        lambda sql, params=None: {"databricks_run_id": 5} if "pipeline_runs" in sql else None,
    )
    monkeypatch.setattr(pipeline_module, "_get_sdk_client", lambda: SimpleNamespace(jobs=Jobs()))
    client = _client(pipeline_module.router)

    non_admin = client.get("/pipeline/r1/job-status", headers=auth_headers("tok-other"))
    assert non_admin.status_code == 500
    assert SECRET not in non_admin.text

    admin = client.get("/pipeline/r1/job-status", headers=auth_headers("tok-admin"))
    assert admin.status_code == 500
    assert SECRET in admin.json()["detail"]


# --- pipeline steps and job-status redaction, read-only GET for non-admins ------------


def _pipeline_fakes(monkeypatch, *, db_status="RUNNING", writes: list):
    steps = [
        {
            "id": 1,
            "run_id": "r1",
            "step_key": "SAVING_RESULTS",
            "label": "Save",
            "status": "COMPLETED",
            "detail": f"wrote rows for {SECRET}",
            "started_at": None,
            "completed_at": None,
            "duration_sec": 3,
            "metrics": {"rows": 10},
        },
    ]
    run = {
        "run_id": "r1",
        "status": db_status,
        "queries_analyzed": 1,
        "patterns_found": 0,
        "elapsed_sec": 1,
        "databricks_run_id": 5,
    }
    job_run = SimpleNamespace(
        run_page_url="https://ws.example/#job/1/run/5",
        state=SimpleNamespace(life_cycle_state="TERMINATED", result_state="SUCCESS", state_message=""),
        tasks=[],
    )

    class Jobs:
        def get_run(self, run_id):
            return job_run

    def fetch_all(sql, params=None):
        return deepcopy(steps) if "pipeline_steps" in sql else []

    def fetch_one(sql, params=None):
        if "SELECT status FROM" in sql:
            return {"status": db_status}
        if "pipeline_runs" in sql:
            return dict(run)
        return None

    monkeypatch.setattr(pipeline_module, "fetch_all", fetch_all)
    monkeypatch.setattr(pipeline_module, "fetch_one", fetch_one)
    monkeypatch.setattr(pipeline_module, "execute", lambda sql, params=None: writes.append(sql))
    monkeypatch.setattr(pipeline_module, "_get_sdk_client", lambda: SimpleNamespace(jobs=Jobs()))


def test_7_pipeline_steps_redact_detail_and_run_link_and_skip_writes_for_non_admins(monkeypatch, identities):
    writes: list = []
    _pipeline_fakes(monkeypatch, writes=writes)
    client = _client(pipeline_module.router)

    non_admin = client.get("/pipeline/r1/steps", headers=auth_headers("tok-other")).json()
    assert SECRET not in json.dumps(non_admin)
    assert non_admin["run_page_url"] is None
    assert non_admin["steps"][0]["status"] == "COMPLETED" and non_admin["steps"][0]["label"] == "Save"
    assert non_admin["run"]["status"] == "COMPLETED"  # reconciled for this response only
    assert writes == []

    writes.clear()
    admin = client.get("/pipeline/r1/steps", headers=auth_headers("tok-admin")).json()
    assert SECRET in admin["steps"][0]["detail"]
    assert admin["run_page_url"] == "https://ws.example/#job/1/run/5"
    assert writes  # admins still reconcile the stored run state


def test_7_consumer_grants_list_only_the_callers_principal_for_non_admins(monkeypatch, identities):
    class Executor:
        def execute(self, sql, **kwargs):
            if "grp" in sql or "other@example.com" in sql:
                raise RuntimeError("GRANT refused by warehouse")

    mv = dict(MV_ROW)
    monkeypatch.setattr(
        workflow_module,
        "_consumer_principals",
        lambda creator: [creator, "other@example.com", "grp"],
    )
    monkeypatch.setattr(workflow_module, "_insert_mv_generation_diagnostic", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)

    non_admin = workflow_module._grant_consumer_access(
        Executor(),
        mv,
        creator="owner@example.com",
        include_error_detail=False,
    )
    assert non_admin["granted"] == ["owner@example.com"]
    assert non_admin["failed"] == []
    assert "other@example.com" not in json.dumps(non_admin) and "grp" not in json.dumps(non_admin)

    admin = workflow_module._grant_consumer_access(
        Executor(),
        mv,
        creator="owner@example.com",
        include_error_detail=True,
    )
    assert admin["granted"] == ["owner@example.com"]
    assert {f["principal"] for f in admin["failed"]} == {"other@example.com", "grp"}
