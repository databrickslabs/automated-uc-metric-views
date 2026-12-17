"""Identifier and endpoint validation, schedule shape, generic error text, stream teardown,
discovery listing identity, and the adoption refresh claim."""

import asyncio
import importlib
import inspect
import json
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import app.backend.routes.adoption as adoption_module
import app.backend.routes.cost as cost_module
import app.backend.routes.pipeline as pipeline_module
import app.backend.routes.settings as settings_module
import app.backend.routes.workflow as workflow_module
from app.backend import discovery_compute
from src.ddl_guard import DDLRejected, quote_string_literal
from src.join_cardinality import fetch_unique_constraints, probe_has_duplicates
from tests.unit.identity_helpers import auth_headers, make_request, run_handler


def _main_module():
    app_dir = str(Path(__file__).resolve().parents[2] / "app")
    if app_dir not in sys.path:
        sys.path.insert(0, app_dir)
    return importlib.import_module("main")


# ---------------------------------------------------------------------------
# llm_endpoint names are validated and quoted before they reach billing SQL
# ---------------------------------------------------------------------------


def test_llm_endpoint_settings_are_filtered_and_quoted_in_the_billing_predicate(monkeypatch):
    monkeypatch.delenv("LLM_ENDPOINT", raising=False)
    monkeypatch.delenv("LLM_GATEWAY_MODEL", raising=False)
    rows = [{"value": "Good-Endpoint.v1"}, {"value": "x'); DROP TABLE t; --"}, {"value": "a\\b"}]
    monkeypatch.setattr(cost_module, "fetch_all", lambda sql, params=None: rows)

    targets, _ = cost_module._llm_targets()
    assert targets == ["good-endpoint.v1"]

    captured = []

    class Executor:
        def execute(self, sql, **kwargs):
            captured.append(sql)
            return {"result": {"data_array": []}}

    cost_module._load_build_llm_spend(Executor(), 30)
    sql = captured[-1]
    assert "IN ('good-endpoint.v1')" in sql
    assert "DROP TABLE" not in sql
    assert "\\b" not in sql


def test_llm_endpoint_regex_accepts_plain_names_only():
    ok = ["gpt-4o", "databricks-meta.llama_3", "e5"]
    bad = ["", "-leading", "has space", "quote'x", "semi;colon", "a" * 129]
    assert all(cost_module._LLM_ENDPOINT_RE.match(v) for v in ok)
    assert not any(cost_module._LLM_ENDPOINT_RE.match(v) for v in bad)


# ---------------------------------------------------------------------------
# Join cardinality SQL quotes identifiers and escapes literals
# ---------------------------------------------------------------------------


class _SqlRecorder:
    def __init__(self, rows=None):
        self.sql = []
        self.rows = rows or []

    def __call__(self, sql):
        self.sql.append(sql)
        return self.rows


def test_constraint_lookup_uses_quoted_identifiers_and_escaped_literals():
    rec = _SqlRecorder()
    fetch_unique_constraints(rec, "demo.tpch.customer")
    sql = rec.sql[-1]
    assert "FROM `demo`.information_schema.table_constraints tc" in sql
    assert "WHERE tc.table_catalog = 'demo' AND tc.table_schema = 'tpch' AND tc.table_name = 'customer'" in sql


def test_backticked_catalog_with_a_hyphen_is_quoted_and_passed_as_a_literal():
    rec = _SqlRecorder()
    fetch_unique_constraints(rec, "`my-cat`.tpch.customer")
    sql = rec.sql[-1]
    assert "FROM `my-cat`.information_schema.table_constraints tc" in sql
    assert "tc.table_catalog = 'my-cat'" in sql


@pytest.mark.parametrize("table", ["demo.tpch.cust'omer", "demo.tpch.x; DROP", "demo.tpch", "a.b.c.d"])
def test_hostile_or_malformed_table_names_never_reach_sql(table):
    rec = _SqlRecorder()
    with pytest.raises(ValueError):
        fetch_unique_constraints(rec, table)
    with pytest.raises(ValueError):
        probe_has_duplicates(rec, table, ["id"])
    assert rec.sql == []


def test_probe_quotes_each_key_column_and_refuses_a_dotted_column():
    rec = _SqlRecorder()
    probe_has_duplicates(rec, "demo.tpch.lineitem", ["l_orderkey"])
    assert "GROUP BY `l_orderkey` HAVING COUNT(*) > 1" in rec.sql[-1]
    with pytest.raises(ValueError):
        probe_has_duplicates(_SqlRecorder(), "demo.tpch.lineitem", ["a.b"])
    with pytest.raises(ValueError):
        probe_has_duplicates(_SqlRecorder(), "demo.tpch.lineitem", ["a`; DROP"])


# ---------------------------------------------------------------------------
# Catalog/schema/table settings use the UC identifier rule (no hyphens)
# ---------------------------------------------------------------------------


class _Settings:
    def __init__(self):
        self.writes = []


@pytest.fixture
def settings_client(monkeypatch, identities):
    state = _Settings()
    monkeypatch.setattr(settings_module, "execute", lambda *a, **k: state.writes.append(a))
    monkeypatch.setattr(settings_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(settings_module, "fetch_val", lambda *a, **k: None)
    app = FastAPI()
    app.include_router(settings_module.router)
    client = TestClient(app)
    client.state = state
    return client


@pytest.mark.parametrize("value", ["sales-catalog", "main.x", "a b", "x'y", "a`b", "a" * 256])
def test_identifier_settings_reject_hyphens_dots_quotes_and_long_names(settings_client, value):
    body = {"items": [{"key": "output_catalog", "value": value}]}
    resp = settings_client.put("/config", json=body, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert settings_client.state.writes == []


def test_identifier_settings_accept_underscored_names_and_empty(settings_client):
    for value in ("sales_catalog", "Main_1", ""):
        body = {"items": [{"key": "staging_schema", "value": value}]}
        resp = settings_client.put("/config", json=body, headers=auth_headers("tok-admin"))
        assert resp.status_code == 200, value


# ---------------------------------------------------------------------------
# The job schedule is checked against the Quartz shape before any write or SDK call
# ---------------------------------------------------------------------------


class _FakeJobs:
    """The JobsAPI.update contract of the SDK: new_settings is a JobSettings, serialized with as_dict()."""

    def __init__(self):
        self.updates = []

    def update(self, job_id, *, fields_to_remove=None, new_settings=None):
        body = {"job_id": job_id}
        if fields_to_remove is not None:
            body["fields_to_remove"] = list(fields_to_remove)
        if new_settings is not None:
            body["new_settings"] = new_settings.as_dict()
        self.updates.append(body)


@pytest.fixture
def schedule_client(monkeypatch, identities):
    writes = []
    jobs = _FakeJobs()
    constructed = []

    class _FakeWorkspace:
        def __init__(self, *a, **k):
            constructed.append(1)
            self.jobs = jobs

    monkeypatch.setenv("DISCOVERY_JOB_ID", "42")
    monkeypatch.setattr(settings_module, "execute", lambda *a, **k: writes.append(a))
    monkeypatch.setattr(settings_module, "fetch_all", lambda *a, **k: [])
    monkeypatch.setattr(pipeline_module, "execute", lambda *a, **k: writes.append(a))
    monkeypatch.setattr(settings_module, "resolve_adoption_job_id", lambda: 7)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", _FakeWorkspace)
    app = FastAPI()
    app.include_router(settings_module.router)
    client = TestClient(app)
    client.writes, client.jobs, client.constructed = writes, jobs, constructed
    return client


@pytest.mark.parametrize(
    "cron",
    [
        "* * * * *",  # 5-field unix cron
        "0 0 6 * * ?; rm -rf",  # injected text
        "'0 0 6 * * ?'",  # quoted
        "",  # empty
        "0 0 6 * * ? * * *",  # too many fields
    ],
)
@pytest.mark.parametrize("path", ["/config/adoption-schedule"])
def test_bad_quartz_shape_is_refused_before_storage_or_the_jobs_api(schedule_client, path, cron):
    resp = schedule_client.post(path, json={"cron_expression": cron}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert schedule_client.writes == []
    assert schedule_client.constructed == []
    assert schedule_client.jobs.updates == []


@pytest.mark.parametrize("cron", ["0 0 6 * * ?", "0 0 3 * * ? *", "0 15 */2 ? * MON-FRI"])
def test_quartz_shapes_pass_to_the_jobs_api(schedule_client, cron):
    resp = schedule_client.post(
        "/config/adoption-schedule", json={"cron_expression": cron}, headers=auth_headers("tok-admin")
    )
    assert resp.status_code == 200
    assert schedule_client.jobs.updates[-1]["new_settings"]["schedule"]["quartz_cron_expression"] == cron


# ---------------------------------------------------------------------------
# Error text to clients is generic; detail goes to the server log
# ---------------------------------------------------------------------------


def test_lakebase_config_error_returns_generic_text_and_logs_the_detail(caplog):
    main = _main_module()
    from backend.db import LakebaseConfigError

    request = SimpleNamespace(method="GET", url=SimpleNamespace(path="/api/x"))
    exc = LakebaseConfigError("Lakebase configuration is partial. Missing PGPASSWORD for host ep-secret.example")
    with caplog.at_level("ERROR"):
        resp = run_handler(main.lakebase_config_error_handler(request, exc))
    body = json.loads(resp.body)
    assert resp.status_code == 503
    assert body["detail"].startswith("An internal error occurred. Reference: ")
    assert body["error_id"] in body["detail"]
    assert "ep-secret" not in json.dumps(body) and "PGPASSWORD" not in json.dumps(body)
    assert "ep-secret" in caplog.text


def test_unhandled_error_text_is_generic_with_a_reference(caplog):
    main = _main_module()
    request = SimpleNamespace(method="POST", url=SimpleNamespace(path="/api/y"))
    with caplog.at_level("ERROR"):
        resp = run_handler(main.unhandled_exception_handler(request, RuntimeError("boom internal-xyz")))
    body = json.loads(resp.body)
    assert resp.status_code == 500
    assert "internal-xyz" not in json.dumps(body)
    assert body["detail"] == f"An internal error occurred. Reference: {body['error_id']}"


def test_startup_fallback_body_is_generic():
    main = _main_module()
    body = main._generic_error_body("abc123")
    assert body == {"detail": "An internal error occurred. Reference: abc123", "error_id": "abc123"}


# ---------------------------------------------------------------------------
# The NDJSON generator tears down without waiting for (or parking a thread on) its worker
# ---------------------------------------------------------------------------


def test_ndjson_stream_teardown_does_not_block_a_concurrent_coroutine():
    def execute_fn(request, body, on_progress=None):
        on_progress("warm", "started")
        # Still running when the client goes away: teardown must not wait for this thread.
        threading.Event().wait(0.6)
        return {}

    async def scenario():
        stream = workflow_module._mv_ndjson_stream(SimpleNamespace(), {}, "test_op", execute_fn)
        init = await stream.__anext__()
        first = await stream.__anext__()
        ticks = 0
        done = asyncio.Event()

        async def ticker():
            nonlocal ticks
            while not done.is_set():
                ticks += 1
                await asyncio.sleep(0.01)

        async def close_stream():
            started = time.monotonic()
            await stream.aclose()
            done.set()
            return time.monotonic() - started

        _, closed_in = await asyncio.gather(ticker(), close_stream())
        return init, first, closed_in

    init, first, closed_in = run_handler(scenario())
    assert json.loads(init)["type"] == "init"
    assert json.loads(first)["stage"] == "warm"
    # The worker runs for another ~0.6s; closing the stream returns at once instead of joining it.
    assert closed_in < 0.3


# ---------------------------------------------------------------------------
# The discovery listings run as the app service principal only
# ---------------------------------------------------------------------------


def test_listing_helpers_have_no_caller_token_path(monkeypatch):
    assert list(inspect.signature(discovery_compute.list_node_types).parameters) == []
    assert list(inspect.signature(discovery_compute.list_clusters).parameters) == []
    assert not hasattr(discovery_compute, "_workspace_client_user_optional")

    calls = []

    class _FakeClusters:
        def list(self, **kwargs):
            return []

        def list_node_types(self):
            return SimpleNamespace(node_types=[])

    class _FakeWorkspace:
        def __init__(self, *args, **kwargs):
            calls.append((args, kwargs))
            self.clusters = _FakeClusters()

    monkeypatch.setattr(discovery_compute, "WorkspaceClient", _FakeWorkspace)
    monkeypatch.setattr(discovery_compute, "_NODE_TYPES_CACHE", None)
    assert discovery_compute.list_clusters()["source"] == "service_principal"
    discovery_compute.list_node_types()
    assert calls and all(args == () and kwargs == {} for args, kwargs in calls)


# ---------------------------------------------------------------------------
# A join whose right side cannot be resolved fails closed
# ---------------------------------------------------------------------------


def _stored_group(join_features):
    return {
        "source_tables": ["main.sales.orders"],
        "join_features": join_features,
        "example_sql": "",
        "member_pattern_ids": [],
    }


@pytest.mark.parametrize(
    "join",
    [
        "J:join(inner,?,ON:region_id)",  # placeholder right side
        "J:join(inner,regions,ON:id)",  # two-part name with no default catalog/schema
        "J:join(inner,main.sales.regions",  # malformed feature
    ],
)
def test_unresolvable_join_right_side_is_refused_as_a_403(monkeypatch, join):
    monkeypatch.setattr(workflow_module, "_default_catalog_schema", lambda: ("", ""))
    monkeypatch.setattr(workflow_module, "fetch_one", lambda sql, params=None: _stored_group([join]))
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    with pytest.raises(HTTPException) as info:
        workflow_module._generation_source_tables(1, None)
    assert info.value.status_code == 403
    assert info.value.detail["tables"] == []


def test_resolvable_join_right_side_is_gated_as_a_source(monkeypatch):
    monkeypatch.setattr(workflow_module, "_default_catalog_schema", lambda: ("", ""))
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: _stored_group(["J:join(inner,main.sales.regions,ON:region_id)"]),
    )
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    tables = workflow_module._stored_source_tables(1, None)
    assert "main.sales.regions" in tables
    assert "main.sales.orders" in tables


def test_unresolvable_join_is_a_ddl_rejection_at_the_helper_level(monkeypatch):
    monkeypatch.setattr(workflow_module, "_default_catalog_schema", lambda: ("", ""))
    monkeypatch.setattr(workflow_module, "fetch_one", lambda sql, params=None: _stored_group(["J:join(inner,?,ON:x)"]))
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    with pytest.raises(DDLRejected):
        workflow_module._stored_source_tables(1, None)


def test_quote_string_literal_doubles_quotes_and_backslashes():
    assert quote_string_literal("o'brien\\x") == "'o''brien\\\\x'"


# ---------------------------------------------------------------------------
# The adoption refresh cooldown is an atomic claim before run_now
# ---------------------------------------------------------------------------


class _FakeLakebase:
    """Serializes the claim the way Postgres does: one conditional upsert under a row lock."""

    def __init__(self, *, barrier=None, last_run=None):
        self.config = {}
        if last_run is not None:
            self.config[adoption_module.LAST_RUN_KEY] = str(last_run)
        self.lock = threading.Lock()
        self.barrier = barrier

    def fetch_val(self, sql, params=None):
        with self.lock:
            if "FROM automated_uc_metric_views.discovery_config" in sql:
                return self.config.get(params[0])
            return None

    def fetch_one(self, sql, params=None):
        if self.barrier is not None:
            self.barrier.wait()
        key, _, claimed, _user, cutoff = params
        with self.lock:
            prev = self.config.get(key)
            if prev not in (None, "") and datetime.fromisoformat(prev) > datetime.fromisoformat(cutoff):
                return None
            self.config[key] = claimed
            return {"previous_value": prev}

    def execute(self, sql, params=None):
        with self.lock:
            if "INSERT INTO automated_uc_metric_views.discovery_config" in sql:
                self.config[params[0]] = params[1]
            elif "UPDATE automated_uc_metric_views.discovery_config" in sql:
                previous, key, claimed = params
                if self.config.get(key) == claimed:
                    self.config[key] = previous


class _FakeJobsRuns:
    def __init__(self, *, fail=False, life="TERMINATED"):
        self.fail = fail
        self.life = life
        self.run_calls = 0
        self._lock = threading.Lock()

    def run_now(self, job_id, notebook_params):
        with self._lock:
            self.run_calls += 1
            run_no = self.run_calls
        if self.fail:
            raise RuntimeError("jobs API down")
        threading.Event().wait(0.05)
        return SimpleNamespace(run_id=900 + run_no)

    def get_run(self, run_id):
        state = SimpleNamespace(
            life_cycle_state=SimpleNamespace(value=self.life), result_state=None, state_message=None
        )
        return SimpleNamespace(state=state, run_page_url=None)


def _wire_refresh(monkeypatch, store, jobs):
    monkeypatch.setattr(adoption_module, "resolve_adoption_job_id", lambda: 42)
    monkeypatch.setattr(adoption_module, "fetch_val", store.fetch_val)
    monkeypatch.setattr(adoption_module, "fetch_one", store.fetch_one)
    monkeypatch.setattr(adoption_module, "execute", store.execute)
    monkeypatch.setattr(adoption_module, "adoption_notebook_params", lambda **kwargs: {})
    monkeypatch.setattr(adoption_module, "_get_sdk_client", lambda: SimpleNamespace(jobs=jobs))


def _post_refresh():
    return run_handler(adoption_module.trigger_adoption_refresh(make_request(None)))


def test_two_concurrent_refreshes_produce_exactly_one_winner(monkeypatch):
    barrier = threading.Barrier(2, timeout=5)
    store = _FakeLakebase(barrier=barrier)
    jobs = _FakeJobsRuns()
    _wire_refresh(monkeypatch, store, jobs)

    outcomes = []
    outcome_lock = threading.Lock()

    def attempt():
        try:
            result = _post_refresh()
            outcome = ("ok", result["status"])
        except HTTPException as exc:
            outcome = ("http", exc.status_code)
        with outcome_lock:
            outcomes.append(outcome)

    threads = [threading.Thread(target=attempt) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert sorted(outcomes) == [("http", 429), ("ok", "TRIGGERED")]
    assert jobs.run_calls == 1


def test_a_failed_run_now_gives_the_slot_back(monkeypatch):
    store = _FakeLakebase()
    store.config[adoption_module.LAST_TRIGGER_KEY] = "2026-10-01T00:00:00+00:00"
    failing = _FakeJobsRuns(fail=True)
    _wire_refresh(monkeypatch, store, failing)

    with pytest.raises(HTTPException) as info:
        _post_refresh()
    assert info.value.status_code == 500
    # The previous trigger value is restored, so the cooldown does not hold a refresh that never ran.
    assert store.config[adoption_module.LAST_TRIGGER_KEY] == "2026-10-01T00:00:00+00:00"

    _wire_refresh(monkeypatch, store, _FakeJobsRuns())
    assert _post_refresh()["status"] == "TRIGGERED"


def test_a_refresh_refused_while_running_releases_the_slot(monkeypatch):
    store = _FakeLakebase(last_run=777)
    jobs = _FakeJobsRuns(life="RUNNING")
    _wire_refresh(monkeypatch, store, jobs)

    with pytest.raises(HTTPException) as info:
        _post_refresh()
    assert info.value.status_code == 409
    assert jobs.run_calls == 0
    assert not store.config.get(adoption_module.LAST_TRIGGER_KEY)


def test_claim_itself_enforces_the_ten_minute_cooldown(monkeypatch):
    store = _FakeLakebase()
    monkeypatch.setattr(adoption_module, "fetch_one", store.fetch_one)
    now = datetime.now(timezone.utc)
    store.config[adoption_module.LAST_TRIGGER_KEY] = (now - timedelta(seconds=60)).isoformat()
    assert adoption_module._claim_refresh_slot(now.isoformat(), "u") is None

    old = (now - timedelta(minutes=11)).isoformat()
    store.config[adoption_module.LAST_TRIGGER_KEY] = old
    assert adoption_module._claim_refresh_slot(now.isoformat(), "u") == old
    assert store.config[adoption_module.LAST_TRIGGER_KEY] == now.isoformat()
