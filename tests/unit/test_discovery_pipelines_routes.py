"""Discovery pipeline routes and the job operations behind them, with fake Lakebase and Jobs API."""

import inspect
import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.backend.discovery_pipelines as service
import app.backend.routes.pipelines as routes
from app.backend.discovery_job_params import PIPELINE_SETTING_KEYS
from src import pipeline_lifecycle as lc
from src.pipeline_jobs import TemplateRunsAsUser
from tests.unit.identity_helpers import auth_headers

SP = "11111111-2222-4333-8444-555555555555"
TEMPLATE = {
    "name": "Automated UC Metric Views - discovery",
    "run_as": {"service_principal_name": SP},
    "schedule": {"quartz_cron_expression": "0 0 3 * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"},
    "tasks": [
        {
            "task_key": "discovery_notebook",
            "environment_key": "default",
            "notebook_task": {"notebook_path": "/n", "base_parameters": {"self_job_id": "{{job.id}}"}},
        }
    ],
}
DEFAULT = {
    "id": 1,
    "name": "Default",
    "job_id": 42,
    "is_default": True,
    "status": "READY",
    "settings": {"default_schema": "sales"},
    "schedule_cron": "0 0 3 * * ?",
    "paused": True,
    "created_by": "bootstrap",
    "updated_by": None,
    "error": None,
    "template_fingerprint": "x",
}


# ---------------------------------------------------------------------------
# Routes (service stubbed)
# ---------------------------------------------------------------------------


class _Service:
    def __init__(self):
        self.rows = {1: dict(DEFAULT)}
        self.created = []
        self.updated = []
        self.deleted = []
        self.blocked = None
        self.create_error = None

    def list_pipelines(self):
        return list(self.rows.values())

    def get_pipeline(self, pid):
        return self.rows.get(pid)

    def config_map(self):
        return {"default_schema": "finance", "min_frequency": "4", "output_schema": "mv"}

    def pipelines_supported(self, ws):
        return self.blocked

    def create_pipeline(self, ws, **kwargs):
        if self.create_error:
            raise self.create_error
        self.created.append(kwargs)
        row = {**DEFAULT, "id": 2, "name": kwargs["name"], "is_default": False, "job_id": 77, **kwargs}
        self.rows[2] = row
        return row

    def update_pipeline(self, ws, row, changes, user):
        self.updated.append(changes)
        fresh = {**row, **changes}
        self.rows[row["id"]] = fresh
        return fresh

    def delete_pipeline(self, ws, row):
        self.deleted.append(row["id"])


@pytest.fixture
def client(monkeypatch, identities):
    fake = _Service()
    for name in ("list_pipelines", "get_pipeline", "config_map", "pipelines_supported", "create_pipeline"):
        monkeypatch.setattr(routes.service, name, getattr(fake, name))
    monkeypatch.setattr(routes.service, "update_pipeline", fake.update_pipeline)
    monkeypatch.setattr(routes.service, "delete_pipeline", fake.delete_pipeline)
    monkeypatch.setattr(routes, "fetch_all", lambda *a, **k: [])
    monkeypatch.setattr(routes, "_ws", lambda: SimpleNamespace())
    app = FastAPI()
    app.include_router(routes.router)
    c = TestClient(app)
    c.fake = fake
    return c


def test_list_hides_job_details_from_non_admins(client):
    other = client.get("/pipelines", headers=auth_headers("tok-other")).json()
    row = other["pipelines"][0]
    assert row["name"] == "Default" and row["job_id"] is None and row["created_by"] is None
    admin = client.get("/pipelines", headers=auth_headers("tok-admin")).json()
    assert admin["pipelines"][0]["job_id"] == 42


@pytest.mark.parametrize(
    "method,path,body",
    [
        ("post", "/pipelines", {"name": "sales"}),
        ("put", "/pipelines/1", {"paused": False}),
        ("post", "/pipelines/1/pause", {"paused": True}),
        ("delete", "/pipelines/2", None),
        ("get", "/pipelines/1/diff", None),
    ],
)
def test_mutations_and_the_diff_are_admin_only(client, method, path, body):
    kwargs = {"headers": auth_headers("tok-other")}
    if body is not None:
        kwargs["json"] = body
    assert getattr(client, method)(path, **kwargs).status_code == 403


def test_create_takes_the_current_settings_and_the_requested_overrides(client):
    resp = client.post(
        "/pipelines",
        json={"name": " sales  team ", "settings": {"min_frequency": "6"}, "schedule_cron": "0 30 2 * * ?"},
        headers=auth_headers("tok-admin"),
    )
    assert resp.status_code == 200, resp.text
    created = client.fake.created[0]
    assert created["name"] == "sales team"
    assert created["settings"]["default_schema"] == "finance"
    assert created["settings"]["min_frequency"] == "6"
    assert set(created["settings"]) == set(PIPELINE_SETTING_KEYS)
    assert created["cron"] == "0 30 2 * * ?" and created["paused"] is True


@pytest.mark.parametrize(
    "body,status,text",
    [
        ({"name": "-bad"}, 400, "name must be"),
        ({"name": "default"}, 409, "already exists"),
        ({"name": "x", "settings": {"output_schema": "other"}}, 400, "Not a pipeline setting: output_schema"),
        ({"name": "x", "schedule_cron": "manual"}, 400, "Pause the pipeline"),
        ({"name": "x", "schedule_cron": "* * * * *"}, 400, "Quartz"),
        ({"name": "x", "settings": {"default_catalog": "a.b"}}, 400, "plain identifier"),
        ({"name": "x", "settings": {"analysis_start_date": "2026-01-01", "analysis_end_date": "bad"}}, 400, ""),
    ],
)
def test_create_refuses_bad_input(client, body, status, text):
    resp = client.post("/pipelines", json=body, headers=auth_headers("tok-admin"))
    assert resp.status_code == status, resp.text
    assert text in resp.json()["detail"]
    assert client.fake.created == []


def test_create_on_a_template_that_runs_as_a_user_is_a_conflict(client):
    client.fake.create_error = TemplateRunsAsUser("the discovery job runs as a user")
    resp = client.post("/pipelines", json={"name": "sales"}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 409 and "runs as a user" in resp.json()["detail"]


def test_a_failed_job_creation_is_reported(client, monkeypatch):
    monkeypatch.setattr(
        routes.service, "create_pipeline", lambda ws, **k: {**DEFAULT, "id": 3, "status": "ERROR", "error": "boom"}
    )
    resp = client.post("/pipelines", json={"name": "sales"}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 502 and "boom" in resp.json()["detail"]


def test_default_keeps_its_name_and_cannot_be_deleted(client):
    assert client.put("/pipelines/1", json={"name": "Other"}, headers=auth_headers("tok-admin")).status_code == 400
    assert client.delete("/pipelines/1", headers=auth_headers("tok-admin")).status_code == 409
    assert client.delete("/pipelines/9", headers=auth_headers("tok-admin")).status_code == 404
    assert client.fake.deleted == []


def test_update_merges_the_snapshot_and_checks_it(client):
    resp = client.put("/pipelines/1", json={"settings": {"min_frequency": "8"}}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200
    settings = client.fake.updated[0]["settings"]
    assert settings["min_frequency"] == "8" and settings["default_schema"] == "sales"


def test_delete_runs_for_another_pipeline(client):
    client.post("/pipelines", json={"name": "sales"}, headers=auth_headers("tok-admin"))
    assert client.delete("/pipelines/2", headers=auth_headers("tok-admin")).json() == {"deleted": 2}
    assert client.fake.deleted == [2]


def test_diff_lists_the_settings_that_differ(client):
    body = client.get("/pipelines/1/diff", headers=auth_headers("tok-admin")).json()
    changed = {c["key"]: c for c in body["changed"]}
    assert set(changed) == {"default_schema", "min_frequency"}
    assert changed["default_schema"] == {"key": "default_schema", "settings": "finance", "pipeline": "sales"}


def test_handlers_are_synchronous():
    for name in ("list_pipelines", "create_pipeline", "update_pipeline", "pause_pipeline", "delete_pipeline"):
        assert not inspect.iscoroutinefunction(getattr(routes, name))


# ---------------------------------------------------------------------------
# Job operations (Lakebase and Jobs API faked)
# ---------------------------------------------------------------------------


class _Api:
    def __init__(self, fail_create=False):
        self.calls = []
        self.fail_create = fail_create

    def do(self, method, path, body=None):
        self.calls.append((method, path, body))
        if path.endswith("/jobs/create"):
            if self.fail_create:
                raise RuntimeError("quota exceeded")
            return {"job_id": 77}
        return {}


class _Jobs:
    def __init__(self, current=None):
        self.current = current or {}
        self.deleted = []
        self.cancelled = []

    def get(self, job_id):
        settings = TEMPLATE if job_id == 42 else self.current
        return SimpleNamespace(
            settings=SimpleNamespace(as_dict=lambda: json.loads(json.dumps(settings))), run_as_user_name=SP
        )

    def delete(self, job_id):
        self.deleted.append(job_id)

    def cancel_all_runs(self, job_id):
        self.cancelled.append(job_id)

    def list_runs(self, job_id, active_only):
        return []


def _ws(api=None, jobs=None):
    acl = {
        "access_control_list": [
            {"user_name": "deployer@example.com", "all_permissions": [{"permission_level": "IS_OWNER"}]},
            {"group_name": "admins", "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": False}]},
        ]
    }
    return SimpleNamespace(
        api_client=api or _Api(),
        jobs=jobs or _Jobs(),
        permissions=SimpleNamespace(get=lambda kind, oid: SimpleNamespace(as_dict=lambda: acl)),
    )


class _Store:
    def __init__(self):
        self.rows = {}
        self.executed = []

    def insert(self, table, sql, params=None, fetch="none"):
        name, settings, cron, paused, user = params
        self.rows[2] = {
            "id": 2,
            "name": name,
            "is_default": False,
            "status": "PROVISIONING",
            "settings": json.loads(settings),
            "schedule_cron": cron,
            "paused": paused,
            "job_id": None,
        }
        return 2

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "SET job_id = %s, status = 'READY'" in sql:
            self.rows[params[3]].update(job_id=params[0], status="READY", template_fingerprint=params[1])
        elif "SET status = 'ERROR'" in sql:
            self.rows[params[1]].update(status="ERROR", error=params[0])

    def get(self, pid):
        return self.rows.get(pid)


@pytest.fixture
def store(monkeypatch):
    s = _Store()
    monkeypatch.setenv("DISCOVERY_JOB_ID", "42")
    monkeypatch.setenv("DATABRICKS_APP_NAME", "aumv")
    monkeypatch.setenv("PGDATABASE", "db1")
    monkeypatch.setattr(service, "insert_with_generated_id", s.insert)
    monkeypatch.setattr(service, "execute", s.execute)
    monkeypatch.setattr(service, "get_pipeline", s.get)
    monkeypatch.setattr(service, "config_map", lambda: {})
    return s


def test_create_makes_the_job_from_the_template_and_marks_the_row_ready(store):
    api = _Api()
    row = service.create_pipeline(
        _ws(api), name="sales", settings={"default_schema": "sales"}, cron="0 30 2 * * ?", paused=False, user="a"
    )
    assert row["status"] == "READY" and row["job_id"] == 77
    create = next(body for method, path, body in api.calls if path.endswith("/jobs/create"))
    assert create["tags"] == {"aumv_app": "aumv/db1", "aumv_pipeline_id": "2"}
    assert create["schedule"]["pause_status"] == "UNPAUSED"
    assert create["tasks"][0]["notebook_task"]["base_parameters"]["pipeline_id"] == "2"
    acl = next(body for method, path, body in api.calls if path == "/api/2.0/permissions/jobs/77")
    assert acl == {
        "access_control_list": [
            {"user_name": "deployer@example.com", "permission_level": "CAN_MANAGE"},
            {"group_name": "admins", "permission_level": "CAN_MANAGE"},
        ]
    }
    stored_ids = [p for sql, p in store.executed if p and p[0] == "discovery_job_ids"]
    assert stored_ids and json.loads(stored_ids[0][1]) == ["42", "77"]


def test_the_pipeline_job_acl_never_names_the_app_principal_that_owns_it():
    acl = [
        {
            "service_principal_name": "APP-SP",
            "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": False}],
        },
        {
            "user_name": "deployer@example.com",
            "all_permissions": [{"permission_level": "IS_OWNER", "inherited": False}],
        },
        {"group_name": "admins", "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": True}]},
        {"group_name": "viewers", "all_permissions": [{"permission_level": "CAN_VIEW", "inherited": False}]},
    ]
    assert service.template_acl_for_pipeline_job(acl, "")[1:] == service.template_acl_for_pipeline_job(acl, "app-sp")
    assert service.template_acl_for_pipeline_job(acl, "app-sp") == [
        {"user_name": "deployer@example.com", "permission_level": "CAN_MANAGE"},
        {"group_name": "viewers", "permission_level": "CAN_VIEW"},
    ]


def test_a_failed_create_leaves_the_row_in_error_and_no_job(store):
    row = service.create_pipeline(
        _ws(_Api(fail_create=True)), name="s", settings={}, cron="0 0 3 * * ?", paused=True, user="a"
    )
    assert row["status"] == "ERROR" and "quota exceeded" in row["error"]


def test_create_refuses_a_template_that_runs_as_a_user(store):
    jobs = _Jobs()
    jobs.get = lambda job_id: SimpleNamespace(
        settings=SimpleNamespace(as_dict=lambda: {**TEMPLATE, "run_as": None}), run_as_user_name="a@b.c"
    )
    with pytest.raises(TemplateRunsAsUser):
        service.create_pipeline(_ws(jobs=jobs), name="s", settings={}, cron="0 0 3 * * ?", paused=True, user="a")
    assert store.rows == {}


def test_sync_resets_the_job_and_keeps_its_compute(store):
    api = _Api()
    jobs = _Jobs(current={"tasks": [{"task_key": "discovery_notebook", "existing_cluster_id": "c-1"}]})
    row = {"id": 2, "name": "sales", "job_id": 77, "schedule_cron": "0 0 4 * * ?", "paused": True}
    service.sync_pipeline_job(_ws(api, jobs), row)
    reset = next(body for method, path, body in api.calls if path.endswith("/jobs/reset"))
    assert reset["job_id"] == 77
    task = reset["new_settings"]["tasks"][0]
    assert task["existing_cluster_id"] == "c-1" and "environment_key" not in task
    assert reset["new_settings"]["schedule"]["pause_status"] == "PAUSED"


class _Cursor:
    def __init__(self, log, keys):
        self.log = log
        self.keys = keys

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.log.append((sql, params))

    def fetchall(self):
        return self.keys


class _Conn:
    def __init__(self, log, keys):
        self.log = log
        self.keys = keys
        self.committed = False

    def cursor(self):
        return _Cursor(self.log, self.keys)

    def commit(self):
        self.committed = True


def test_delete_stops_runs_deletes_the_job_then_forgets_candidates_under_the_lock(monkeypatch, store):
    log = []
    conn = _Conn(log, [("pattern", "p1"), ("group", "g1")])

    class _Ctx:
        def __enter__(self):
            return conn

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(service, "get_conn", lambda: _Ctx())
    jobs = _Jobs()
    service.delete_pipeline(_ws(jobs=jobs), {"id": 2, "job_id": 77})
    assert jobs.cancelled == [77] and jobs.deleted == [77]
    sqls = [sql for sql, _ in log]
    assert sqls[1] == lc.XACT_LOCK_SQL and log[1][1] == lc.WRITE_LOCK
    assert sqls.index(lc.DELETE_PIPELINE_MEMBERSHIPS) > sqls.index(lc.PIPELINE_MEMBERSHIP_KEYS)
    assert lc.recompute_sql(lc.PATTERN, by_keys=True) in sqls and lc.archive_orphans_sql(lc.GROUP) in sqls
    assert sqls[-1].startswith("DELETE FROM automated_uc_metric_views.discovery_pipelines")
    assert conn.committed


def test_a_job_already_gone_does_not_block_the_delete(monkeypatch, store):
    monkeypatch.setattr(service, "forget_pipeline_candidates", lambda pid: None)
    jobs = _Jobs()

    def gone(job_id):
        raise RuntimeError("Job 77 does not exist.")

    jobs.cancel_all_runs = gone
    service.delete_pipeline(_ws(jobs=jobs), {"id": 2, "job_id": 77})


def test_schedules_are_applied_with_an_explicit_pause_status():
    calls = []
    ws = SimpleNamespace(jobs=SimpleNamespace(update=lambda **k: calls.append(k)))
    service.apply_job_schedule(ws, 42, "0 0 6 * * ?", False)
    schedule = calls[0]["new_settings"].schedule
    assert schedule.quartz_cron_expression == "0 0 6 * * ?" and schedule.pause_status.value == "UNPAUSED"


# ---------------------------------------------------------------------------
# Run now of a pipeline
# ---------------------------------------------------------------------------


def test_run_now_uses_the_pipelines_job_snapshot_and_id(monkeypatch, identities):
    import app.backend.routes.pipeline as run_routes

    sales = {
        **DEFAULT,
        "id": 2,
        "name": "sales",
        "job_id": 77,
        "is_default": False,
        "settings": {"default_schema": "s"},
    }
    inserted, runs, patched = [], [], []
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/p/branches/b/endpoints/e")
    monkeypatch.setattr(run_routes, "fetch_all", lambda *a, **k: [{"key": "default_schema", "value": "global"}])
    monkeypatch.setattr(run_routes, "fetch_one", lambda *a, **k: {"run_id": "r", "status": "RUNNING"})
    monkeypatch.setattr(run_routes, "execute", lambda *a, **k: None)
    monkeypatch.setattr(
        run_routes, "insert_with_generated_id", lambda table, sql, params=None, **k: inserted.append((sql, params))
    )
    monkeypatch.setattr(run_routes, "update_discovery_job_compute", lambda w, job_id, **k: patched.append(job_id))
    monkeypatch.setattr(run_routes.pipelines_service, "get_pipeline", lambda pid: sales if pid == 2 else None)
    monkeypatch.setattr(run_routes.pipelines_service, "template_job", lambda w: (TEMPLATE, SP))
    monkeypatch.setattr(run_routes.pipelines_service, "sync_pipeline_job", lambda *a, **k: None)
    fake_ws = SimpleNamespace(
        jobs=SimpleNamespace(
            run_now=lambda job_id, notebook_params: runs.append((job_id, notebook_params)) or SimpleNamespace(run_id=9)
        )
    )
    monkeypatch.setattr(run_routes, "_get_sdk_client", lambda: fake_ws)
    app = FastAPI()
    app.include_router(run_routes.router)
    c = TestClient(app)
    resp = c.post(
        "/pipeline/run", json={"pipeline_id": 2, "compute_mode": "serverless"}, headers=auth_headers("tok-admin")
    )
    assert resp.status_code == 200, resp.text
    run_row = next(params for sql, params in inserted if "pipeline_runs" in sql)
    assert run_row[1] == 77 and run_row[3] == 2
    assert patched == [77]
    job_id, params = runs[0]
    assert job_id == 77 and params["pipeline_id"] == "2" and params["default_schema"] == "s"
    assert c.post("/pipeline/run", json={"pipeline_id": 5}, headers=auth_headers("tok-admin")).status_code == 404


# ---------------------------------------------------------------------------
# Explorer filter
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "query,expected_params,needles",
    [
        ("?pipeline_id=3", (3, 100, 0), ["m.pipeline_id = %s", "m.state != 'ARCHIVED'", "ORDER BY m.total_impact"]),
        ("?pipeline_id=3&include_covered=true", (3, 100, 0), ["m.pipeline_id = %s"]),
        ("?run_id=abc", ("abc", 100, 0), ["m.last_seen_run_id = %s"]),
    ],
)
def test_explorer_lists_one_pipelines_groups(monkeypatch, query, expected_params, needles):
    import app.backend.routes.workflow as workflow_module

    seen = []
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: seen.append((sql, params)) or [])
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: 0)
    app = FastAPI()
    app.include_router(workflow_module.router)
    assert TestClient(app).get("/metric-views" + query).status_code == 200
    sql, params = seen[0]
    assert params == expected_params
    assert "JOIN automated_uc_metric_views.pipeline_candidates m ON m.kind = 'group'" in sql
    for needle in needles:
        assert needle in sql
    if "include_covered" in query:
        assert "m.state != 'ARCHIVED'" not in sql


# ---------------------------------------------------------------------------
# Start-time sync, update, run wait
# ---------------------------------------------------------------------------


def _sync_env(monkeypatch, rows, template=None):
    calls = {"schedule": [], "sync": [], "executed": []}
    monkeypatch.setattr(service, "list_pipelines", lambda: rows)
    monkeypatch.setattr(service, "template_job", lambda ws: (template or TEMPLATE, SP))
    monkeypatch.setattr(
        service, "apply_job_schedule", lambda ws, job_id, cron, paused: calls["schedule"].append((job_id, cron, paused))
    )
    monkeypatch.setattr(service, "sync_pipeline_job", lambda ws, row, t=None, e="": calls["sync"].append(row["id"]))
    monkeypatch.setattr(service, "execute", lambda sql, params=None: calls["executed"].append((sql, params)))
    return calls


def test_start_sync_reapplies_a_drifted_default_schedule_only(monkeypatch):
    drifted = {**DEFAULT, "schedule_cron": "0 0 6 * * ?", "paused": False}
    calls = _sync_env(monkeypatch, [drifted])
    service.sync_all(SimpleNamespace())
    assert calls["schedule"] == [(42, "0 0 6 * * ?", False)]
    calls = _sync_env(monkeypatch, [{**DEFAULT, "schedule_cron": "0 0 3 * * ?", "paused": True}])
    service.sync_all(SimpleNamespace())
    assert calls["schedule"] == []


def test_start_sync_resyncs_ready_pipeline_jobs_whose_template_changed(monkeypatch):
    from src.pipeline_jobs import template_fingerprint

    fp = template_fingerprint(TEMPLATE)
    rows = [
        {"id": 2, "job_id": 77, "status": "READY", "template_fingerprint": "old", "is_default": False},
        {"id": 3, "job_id": 78, "status": "READY", "template_fingerprint": fp, "is_default": False},
        {"id": 4, "job_id": 79, "status": "ERROR", "template_fingerprint": "old", "is_default": False},
        {"id": 5, "job_id": None, "status": "READY", "template_fingerprint": "old", "is_default": False},
    ]
    calls = _sync_env(monkeypatch, rows)
    service.sync_all(SimpleNamespace())
    assert calls["sync"] == [2]


def test_a_failed_sync_marks_the_pipeline_in_error_with_a_short_reason(monkeypatch):
    row = {"id": 2, "job_id": 77, "status": "READY", "template_fingerprint": "old", "is_default": False}
    calls = _sync_env(monkeypatch, [row, {**DEFAULT, "schedule_cron": "0 0 6 * * ?"}])

    def boom(*a, **k):
        raise RuntimeError("x" * 900)

    monkeypatch.setattr(service, "sync_pipeline_job", boom)
    monkeypatch.setattr(service, "apply_job_schedule", boom)
    service.sync_all(SimpleNamespace())
    errors = [params for sql, params in calls["executed"] if "status = 'ERROR'" in sql]
    assert len(errors) == 1 and errors[0][1] == 2 and len(errors[0][0]) == 500


def test_update_sends_the_default_schedule_to_the_bundle_job_and_resyncs_others(monkeypatch):
    rows = {1: dict(DEFAULT), 2: {**DEFAULT, "id": 2, "name": "s", "job_id": 77, "is_default": False}}
    executed, scheduled, synced = [], [], []

    def store(sql, params=None):
        executed.append(params)
        name, settings, cron, paused, _user, pid = params
        rows[pid].update(name=name, settings=json.loads(settings), schedule_cron=cron, paused=paused)

    monkeypatch.setattr(service, "execute", store)
    monkeypatch.setattr(service, "get_pipeline", lambda pid: rows[pid])
    monkeypatch.setattr(
        service, "apply_job_schedule", lambda ws, job_id, cron, paused: scheduled.append((job_id, cron, paused))
    )
    monkeypatch.setattr(service, "sync_pipeline_job", lambda ws, row: synced.append(row["id"]))
    service.update_pipeline(SimpleNamespace(), rows[1], {"paused": False, "settings": {"min_frequency": "9"}}, "a")
    assert scheduled == [(42, "0 0 3 * * ?", False)]
    stored_settings = json.loads(executed[0][1])
    assert stored_settings["min_frequency"] == "9" and set(stored_settings) == set(PIPELINE_SETTING_KEYS)
    assert executed[0][3] is False
    service.update_pipeline(SimpleNamespace(), rows[2], {"schedule_cron": "0 0 5 * * ?"}, "a")
    assert synced == [2]


def test_delete_waits_for_runs_to_stop_and_gives_up_after_the_timeout(monkeypatch):
    monkeypatch.setattr(service.time, "sleep", lambda s: None)
    jobs = _Jobs()
    states = [[1], [1], []]
    jobs.list_runs = lambda job_id, active_only: states.pop(0) if states else []
    service._cancel_and_wait(SimpleNamespace(jobs=jobs), 77, timeout_sec=60)
    assert states == []
    jobs.list_runs = lambda job_id, active_only: [1]
    clock = iter(range(0, 1000, 30))
    monkeypatch.setattr(service.time, "monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError):
        service._cancel_and_wait(SimpleNamespace(jobs=jobs), 77, timeout_sec=60)


def test_the_bootstrap_runs_in_a_daemon_thread(monkeypatch):
    monkeypatch.setattr(service, "bootstrap_pipelines", lambda ws=None: None)
    thread = service.start_bootstrap_thread()
    thread.join(5)
    assert thread.daemon and thread.name == "aumv-pipelines-bootstrap"


def test_a_create_that_fails_after_the_job_exists_deletes_the_job(store):
    class _AclFails(_Api):
        def do(self, method, path, body=None):
            if path.startswith("/api/2.0/permissions/"):
                raise RuntimeError("acl " + "y" * 900)
            return super().do(method, path, body)

    jobs = _Jobs()
    row = service.create_pipeline(
        _ws(_AclFails(), jobs), name="s", settings={}, cron="0 0 3 * * ?", paused=True, user="a"
    )
    assert jobs.deleted == [77]
    assert row["status"] == "ERROR" and len(row["error"]) == 500


def test_delete_recomputes_each_kind_with_its_own_keys(monkeypatch, store):
    log = []
    conn = _Conn(log, [("pattern", "p1"), ("group", "g1"), ("pattern", "p2")])

    class _Ctx:
        def __enter__(self):
            return conn

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(service, "get_conn", lambda: _Ctx())
    service.forget_pipeline_candidates(2)
    params = {sql: p for sql, p in log}
    assert params[lc.recompute_sql(lc.PATTERN, by_keys=True)] == (["p1", "p2"],)
    assert params[lc.recompute_sql(lc.GROUP, by_keys=True)] == (["g1"],)


def test_an_unexpected_job_error_stops_the_delete(monkeypatch, store):
    forgotten = []
    monkeypatch.setattr(service, "forget_pipeline_candidates", lambda pid: forgotten.append(pid))
    jobs = _Jobs()

    def denied(job_id):
        raise RuntimeError("PERMISSION_DENIED: not allowed")

    jobs.cancel_all_runs = denied
    with pytest.raises(RuntimeError):
        service.delete_pipeline(_ws(jobs=jobs), {"id": 2, "job_id": 77})
    assert forgotten == []

    def gone(job_id):
        raise RuntimeError("RESOURCE_DOES_NOT_EXIST: Job 77 not found")

    jobs.cancel_all_runs = gone
    service.delete_pipeline(_ws(jobs=jobs), {"id": 2, "job_id": 77})
    assert forgotten == [2]


def test_pipeline_support_follows_the_template_identity(monkeypatch):
    monkeypatch.setenv("DISCOVERY_JOB_ID", "42")
    assert service.pipelines_supported(_ws()) is None
    jobs = _Jobs()
    jobs.get = lambda job_id: SimpleNamespace(
        settings=SimpleNamespace(as_dict=lambda: {**TEMPLATE, "run_as": None}), run_as_user_name="a@b.c"
    )
    reason = service.pipelines_supported(_ws(jobs=jobs))
    assert reason and "runs as a user" in reason


def test_zero_dimension_diagnostic_takes_the_pipelines_latest_run_and_its_memberships(monkeypatch):
    import app.backend.routes.workflow as workflow_module

    vals, alls = [], []

    def fetch_val(sql, params=None):
        vals.append((sql, params))
        return "run-b" if "FROM automated_uc_metric_views.pipeline_runs" in sql else 0

    monkeypatch.setattr(workflow_module, "fetch_val", fetch_val)
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: alls.append((sql, params)) or [])
    app = FastAPI()
    app.include_router(workflow_module.router)
    assert TestClient(app).get("/metric-views/diagnostics/empty-dimensions?pipeline_id=3").status_code == 200
    assert "AND pipeline_id = %s" in vals[0][0] and vals[0][1] == (3,)
    assert "m.last_seen_run_id = %s" in alls[0][0] and alls[0][1][0] == "run-b"


def test_patterns_trie_comes_from_the_pipelines_latest_run(monkeypatch):
    import app.backend.routes.patterns as patterns_module

    seen = []
    monkeypatch.setattr(patterns_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(patterns_module, "fetch_val", lambda sql, params=None: seen.append((sql, params)) or None)
    app = FastAPI()
    app.include_router(patterns_module.router)
    assert TestClient(app).get("/patterns?pipeline_id=4").status_code == 200
    trie = [p for sql, p in seen if "trie_json" in sql]
    assert trie == [(4,)]
