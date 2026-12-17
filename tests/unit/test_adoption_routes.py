"""Adoption routes, impact payload, dashboard KPIs, adoption schedule and cost pipeline-id match."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.backend.cache_refresh as cache_refresh
import app.backend.routes.adoption as adoption_routes
import app.backend.routes.cost as cost_module
import app.backend.routes.dashboard as dashboard_module
import app.backend.routes.impact as impact_module
import app.backend.routes.settings as settings_module
from app.backend import discovery_job_params
from src.adoption import merge_into_summary
from tests.unit.identity_helpers import auth_headers, make_request, run_handler

PIPELINE = "9f8e7d6c-5b4a-4321-8765-0fedcba98765"
MV = "main.metric_views.sales_mv"
NOW = datetime(2026, 10, 23, 12, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Impact payload
# ---------------------------------------------------------------------------


def _snapshot(
    *,
    reads_7d=4,
    reads_30d=9,
    mv_p50=100.0,
    legacy_p50=900.0,
    status="measured",
    rate=0.75,
    coverable=3,
    drift=True,
    evidence="system.access.table_lineage",
):
    return merge_into_summary(
        usage={
            "reads_7d": reads_7d,
            "reads_30d": reads_30d,
            "distinct_users_30d": 2,
            "consumers": {"dashboard": reads_30d},
            "mv_p50_ms": mv_p50,
            "mv_p95_ms": 300.0,
            "last_read_at": "2026-10-22T10:00:00+00:00",
        },
        migration={
            "status": status,
            "migration_rate": rate,
            "mv_reads_30d": reads_30d,
            "legacy_remaining_30d": coverable,
            "legacy_unknown_30d": 0,
            "top_legacy": [
                {
                    "consumer": "user",
                    "count": 3,
                    "original_sql": "SELECT 1",
                    "rewritten_sql": "SELECT MEASURE(x) FROM main.metric_views.sales_mv",
                    "rewrite_reason": None,
                }
            ],
            "legacy_p50_ms": legacy_p50,
            "legacy_p95_ms": 1500.0,
        },
        materialization={
            "pipeline_id": PIPELINE,
            "refresh_status": "Succeeded",
            "refresh_time": "2026-10-23T05:00:00Z",
            "configured_schedule": "EVERY 6 HOURS",
            "schedule": {
                "current": "EVERY 6 HOURS",
                "recommended": "CRON '0 0 8 * * ?' AT TIME ZONE 'UTC'",
                "rule": "slow_source_daily",
                "drift": drift,
                "rationale": ["because"],
            },
            "served_pct": 80.0,
            "sampled": 5,
        },
        evidence_source=evidence,
        refreshed_at="2026-10-23T06:00:00",
    )


def _mv_row(mv_id=1, *, usage_state="ACTIVE", snapshot=None, name=MV):
    return {
        "id": mv_id,
        "mv_name": name,
        "finalized_at": NOW - timedelta(days=40),
        "candidate_id": 10,
        "group_id": "g1",
        "linked_pattern_ids": ["p1"],
        "usage_state": usage_state,
        "group_candidate_id": None,
        "pattern_id": "p1",
        "materialization_plan": {
            "materialization": {
                "materialized_views": [
                    {"name": "grain_1", "type": "aggregated", "dimensions": ["region"], "measures": ["total_amount"]},
                ]
            },
            "schedule": "EVERY 6 HOURS",
            "rationale": ["plan rationale"],
        },
        "adoption_summary": snapshot,
        "validation_status": "VALIDATED",
        "validated_at": "2026-10-01T00:00:00",
    }


def test_impact_payload_is_built_from_adoption_tables_only(monkeypatch):
    rows = [
        _mv_row(1, usage_state="ACTIVE", snapshot=_snapshot()),
        _mv_row(2, usage_state="NEW", snapshot=None, name="main.metric_views.new_mv"),
    ]
    today = NOW.date()
    daily = {
        1: [
            {
                "mv_status_id": 1,
                "usage_date": today - timedelta(days=1),
                "queries": 6,
                "distinct_users": 2,
                "consumers": {"dashboard": 4, "job": 2},
                "p50_ms": 100.0,
                "p95_ms": 300.0,
            },
            {
                "mv_status_id": 1,
                "usage_date": today,
                "queries": 3,
                "distinct_users": 1,
                "consumers": {"dashboard": 3},
                "p50_ms": 90.0,
                "p95_ms": 200.0,
            },
        ],
    }
    monkeypatch.setattr(impact_module, "_fetch_finalized_rows", lambda: rows)
    monkeypatch.setattr(impact_module, "_load_daily_usage", lambda: daily)
    monkeypatch.setattr(impact_module, "_load_cost_summary", lambda: {1: {"dbus": 2.5, "usd": 1.25}})
    monkeypatch.setattr(impact_module, "_load_validation_outcomes", lambda: {1: {"MATCH": 2, "NOT_COVERED": 1}})
    monkeypatch.setattr(impact_module, "_validation_pass_rate", lambda: 100.0)
    monkeypatch.setattr(impact_module, "fetch_one", lambda *a, **k: None)

    payload = impact_module._rebuild_mv_impact(30)

    summary = payload["summary"]
    assert summary["total_mvs"] == 2
    assert summary["usage_counts"]["ACTIVE"] == 1
    assert summary["usage_counts"]["NEW"] == 1
    assert summary["usage_counts"]["UNKNOWN"] == 0
    assert summary["mv_reads_30d"] == 9  # from mv_usage_daily, not from statement text
    assert summary["distinct_users_30d"] == 2
    assert summary["migration_rate"] == pytest.approx(0.75)
    assert summary["legacy_remaining_30d"] == 3
    assert summary["upkeep_cost_usd_30d"] == pytest.approx(1.25)
    assert summary["validation_pass_rate"] == 100.0

    detail = next(d for d in payload["details"] if d["mv_status_id"] == 1)
    assert detail["usage_state"] == "ACTIVE"
    assert detail["adoption"]["reads_30d"] == 9
    assert [p["queries"] for p in detail["adoption"]["daily"]] == [6, 3]
    assert detail["adoption"]["consumers"]["dashboard"] == 7
    assert detail["adoption"]["consumers"]["job"] == 2
    assert detail["migration"]["status"] == "measured"
    assert detail["migration"]["top_legacy"][0]["rewritten_sql"].startswith("SELECT MEASURE(x)")
    # Estimate: (legacy p50 - MV p50) / 1000 * MV queries in the window.
    assert detail["performance"]["est_time_saved_sec_30d"] == pytest.approx((900.0 - 100.0) / 1000.0 * 9)
    assert detail["performance"]["legacy_p50_ms"] == 900.0
    assert detail["materialization"]["grains"][0]["name"] == "grain_1"
    assert detail["materialization"]["schedule"]["drift"] is True
    assert detail["materialization"]["served_pct"] == 80.0
    assert detail["materialization"]["upkeep_cost_usd_30d"] == pytest.approx(1.25)
    assert detail["materialization"]["last_refresh"]["pipeline_id"] == PIPELINE
    assert detail["validation"]["outcomes"] == {"MATCH": 2, "NOT_COVERED": 1}
    assert detail["pattern_id"] == "p1"  # navigation field kept
    assert detail["evidence_source"] == "system.access.table_lineage"

    no_data = next(d for d in payload["details"] if d["mv_status_id"] == 2)
    assert no_data["status"] == "no_data"
    assert no_data["migration"]["status"] == "no_data"
    assert no_data["performance"]["est_time_saved_sec_30d"] is None


def test_impact_estimate_is_zero_when_mv_is_slower_than_legacy(monkeypatch):
    monkeypatch.setattr(
        impact_module, "_fetch_finalized_rows", lambda: [_mv_row(1, snapshot=_snapshot(mv_p50=800.0, legacy_p50=100.0))]
    )
    monkeypatch.setattr(impact_module, "_load_daily_usage", lambda: {})
    monkeypatch.setattr(impact_module, "_load_cost_summary", lambda: {})
    monkeypatch.setattr(impact_module, "_load_validation_outcomes", lambda: {})
    monkeypatch.setattr(impact_module, "_validation_pass_rate", lambda: None)
    monkeypatch.setattr(impact_module, "fetch_one", lambda *a, **k: None)
    payload = impact_module._rebuild_mv_impact(30)
    assert payload["details"][0]["performance"]["est_time_saved_sec_30d"] == 0.0
    assert payload["summary"]["est_time_saved_sec_30d"] == 0.0


def test_impact_migration_rate_is_none_when_legacy_text_is_masked(monkeypatch):
    snap = _snapshot(status="unknown", rate=None, coverable=0)
    monkeypatch.setattr(impact_module, "_fetch_finalized_rows", lambda: [_mv_row(1, snapshot=snap)])
    monkeypatch.setattr(impact_module, "_load_daily_usage", lambda: {})
    monkeypatch.setattr(impact_module, "_load_cost_summary", lambda: {})
    monkeypatch.setattr(impact_module, "_load_validation_outcomes", lambda: {})
    monkeypatch.setattr(impact_module, "_validation_pass_rate", lambda: None)
    monkeypatch.setattr(impact_module, "fetch_one", lambda *a, **k: None)
    payload = impact_module._rebuild_mv_impact(30)
    assert payload["summary"]["migration_rate"] is None
    assert payload["details"][0]["migration"]["status"] == "unknown"


def test_impact_route_returns_cached_document_shape(monkeypatch):
    document = {
        "payload": impact_module._default_mv_impact_payload(30),
        "meta": {
            "cache_key": "mv_impact",
            "period_days": 30,
            "has_data": True,
            "refresh_status": "IDLE",
            "refreshing": False,
            "stale": False,
            "cached_at": "2026-10-23 06:00:00",
        },
    }
    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: document)
    monkeypatch.setattr(impact_module, "queue_cached_refresh", lambda *a, **k: (_ for _ in ()).throw(AssertionError))
    result = run_handler(impact_module.get_mv_impact(background_tasks=None, request=make_request("tok-admin")))
    assert set(result["summary"]) >= {"usage_counts", "migration_rate", "validation_pass_rate"}
    assert result["meta"]["has_data"] is True


def test_impact_module_no_longer_reads_statement_text_or_warehouse():
    source = open(impact_module.__file__, encoding="utf-8").read()
    assert "LIKE '{sql_snippet}" not in source
    assert "SQLExecutor" not in source
    assert "get_warehouse_id" not in source


# ---------------------------------------------------------------------------
# Dashboard KPIs
# ---------------------------------------------------------------------------


def test_dashboard_kpis_use_usage_states_and_outcome_pass_rate(monkeypatch, identities):
    def fake_val(sql, params=None):
        if "usage_state = 'ACTIVE'" in sql:
            return 5
        if "usage_state = 'UNUSED'" in sql:
            return 2
        if "usage_state = 'AT_RISK_UNUSED'" in sql:
            return 1
        if "SUM(COALESCE" in sql:
            return 0.0
        if "COUNT(*) FROM automated_uc_metric_views.mv_candidates" in sql:
            return 0
        if "MAX(started_at)" in sql:
            return None
        return 0

    monkeypatch.setattr(dashboard_module, "fetch_val", fake_val)
    monkeypatch.setattr(dashboard_module, "fetch_one", lambda sql, params=None: {"passed": 3, "decided": 4})
    monkeypatch.setattr(dashboard_module, "fetch_all", lambda sql, params=None: [])
    result = run_handler(dashboard_module.get_dashboard(make_request("tok-other")))
    assert result.kpis.total_mvs_active == 5
    assert result.kpis.unused_mvs == 2
    assert result.kpis.at_risk_mvs == 1
    assert result.kpis.validation_pass_rate == pytest.approx(75.0)


def test_dashboard_pass_rate_is_none_without_decided_comparisons(monkeypatch, identities):
    monkeypatch.setattr(dashboard_module, "fetch_val", lambda sql, params=None: 0)
    monkeypatch.setattr(dashboard_module, "fetch_one", lambda sql, params=None: {"passed": 0, "decided": 0})
    monkeypatch.setattr(dashboard_module, "fetch_all", lambda sql, params=None: [])
    result = run_handler(dashboard_module.get_dashboard(make_request("tok-other")))
    assert result.kpis.validation_pass_rate is None


# ---------------------------------------------------------------------------
# Adoption routes
# ---------------------------------------------------------------------------


class _Store:
    def __init__(self, last_run=None):
        self.config = {}
        if last_run is not None:
            self.config["adoption_last_run_id"] = str(last_run)
        self.executed = []

    def fetch_val(self, sql, params=None):
        if "FROM automated_uc_metric_views.discovery_config" in sql:
            return self.config.get((params or ("",))[0])
        if "MAX(refreshed_at)" in sql:
            return datetime(2026, 10, 23, 6, 0)
        return None

    def fetch_one(self, sql, params=None):
        # The refresh claim: a conditional upsert that returns a row only when it wins.
        assert "ON CONFLICT (key) DO UPDATE" in sql and "RETURNING" in sql
        key, _, claimed, _user, cutoff = params
        previous = self.config.get(key)
        if previous not in (None, "") and datetime.fromisoformat(previous) > datetime.fromisoformat(cutoff):
            return None
        self.config[key] = claimed
        return {"previous_value": previous}

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "INSERT INTO automated_uc_metric_views.discovery_config" in sql:
            self.config[params[0]] = params[1]
        if "UPDATE automated_uc_metric_views.discovery_config" in sql:
            previous, key, claimed = params
            if self.config.get(key) == claimed:
                self.config[key] = previous


class _Jobs:
    def __init__(self, life="TERMINATED", result="SUCCESS"):
        self.run_calls = []
        self.life = life
        self.result = result

    def run_now(self, job_id, notebook_params):
        self.run_calls.append((job_id, notebook_params))
        return SimpleNamespace(run_id=555)

    def get_run(self, run_id):
        state = SimpleNamespace(
            life_cycle_state=SimpleNamespace(value=self.life),
            result_state=SimpleNamespace(value=self.result) if self.result else None,
            state_message=None,
        )
        return SimpleNamespace(state=state, run_page_url="https://ws/#job/1/run/555")


def _client(monkeypatch, *, job_id=42, store=None, jobs=None):
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/x/branches/y/endpoints/z")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "app-sp-id")
    monkeypatch.setattr(adoption_routes, "resolve_adoption_job_id", lambda: job_id)
    monkeypatch.setattr(adoption_routes, "fetch_val", store.fetch_val)
    monkeypatch.setattr(adoption_routes, "fetch_one", store.fetch_one)
    monkeypatch.setattr(adoption_routes, "execute", store.execute)
    marks = []
    monkeypatch.setattr(adoption_routes, "mark_cached_document_stale", lambda key, days: marks.append((key, days)))
    fake_ws = SimpleNamespace(jobs=jobs)
    monkeypatch.setattr(adoption_routes, "_get_sdk_client", lambda: fake_ws)
    app = FastAPI()
    app.include_router(adoption_routes.router, prefix="/api")
    return TestClient(app), marks


def test_refresh_returns_503_when_the_adoption_job_is_not_bound(monkeypatch):
    store = _Store()
    client, _ = _client(monkeypatch, job_id=None, store=store, jobs=_Jobs())
    resp = client.post("/api/adoption/refresh")
    assert resp.status_code == 503
    assert "ADOPTION_JOB_ID" in resp.json()["detail"]


def test_refresh_triggers_the_job_with_lakebase_and_exclusion_params(monkeypatch):
    store = _Store()
    jobs = _Jobs()
    client, _ = _client(monkeypatch, store=store, jobs=jobs)
    resp = client.post("/api/adoption/refresh", headers={"x-forwarded-email": "analyst@example.com"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "TRIGGERED"
    assert body["databricks_run_id"] == 555
    job_id, params = jobs.run_calls[0]
    assert job_id == 42
    assert params["lakebase_endpoint"] == "projects/x/branches/y/endpoints/z"
    assert params["excluded_principals"] == "app-sp-id"
    assert params["triggered_by"] == "analyst@example.com"
    assert store.config["adoption_last_run_id"] == "555"


def test_refresh_is_refused_while_the_last_run_is_active(monkeypatch):
    store = _Store(last_run=777)
    jobs = _Jobs(life="RUNNING", result=None)
    client, _ = _client(monkeypatch, store=store, jobs=jobs)
    resp = client.post("/api/adoption/refresh")
    assert resp.status_code == 409
    assert jobs.run_calls == []


def test_status_reports_last_run_and_is_read_only(monkeypatch):
    store = _Store(last_run=555)
    jobs = _Jobs(life="TERMINATED", result="SUCCESS")
    client, marks = _client(monkeypatch, store=store, jobs=jobs)
    first = client.get("/api/adoption/status").json()
    assert first["configured"] is True
    assert first["state"] == "TERMINATED"
    assert first["result_state"] == "SUCCESS"
    assert first["databricks_run_id"] == 555
    assert first["run_page_url"] is None  # workspace URL is admin-only (see test_non_admin_redaction)
    assert first["schedule_cron"] == "0 0 6 * * ?"
    assert first["last_refreshed_at"] is not None
    # GET /adoption/status only reads: it never marks the impact cache stale and never writes config.
    client.get("/api/adoption/status")
    assert marks == []
    assert store.executed == []


def test_refresh_post_marks_impact_stale_once_for_a_finished_successful_run(monkeypatch):
    store = _Store(last_run=555)
    jobs = _Jobs(life="TERMINATED", result="SUCCESS")
    client, marks = _client(monkeypatch, store=store, jobs=jobs)
    resp = client.post("/api/adoption/refresh")
    assert resp.status_code == 200
    assert marks == [("mv_impact", 30)]
    assert store.config[adoption_routes.LAST_INVALIDATED_RUN_KEY] == "555"
    # The same finished run is never invalidated twice.
    adoption_routes._invalidate_impact_for_run(555, "TERMINATED", "SUCCESS")
    assert marks == [("mv_impact", 30)]


def test_refresh_post_does_not_invalidate_for_a_failed_run(monkeypatch):
    store = _Store(last_run=555)
    jobs = _Jobs(life="TERMINATED", result="FAILED")
    client, marks = _client(monkeypatch, store=store, jobs=jobs)
    assert client.post("/api/adoption/refresh").status_code == 200
    assert marks == []


def test_refresh_post_refused_while_running_does_not_invalidate(monkeypatch):
    store = _Store(last_run=777)
    jobs = _Jobs(life="RUNNING", result=None)
    client, marks = _client(monkeypatch, store=store, jobs=jobs)
    assert client.post("/api/adoption/refresh").status_code == 409
    assert marks == []


def test_status_does_not_invalidate_impact_while_running(monkeypatch):
    store = _Store(last_run=555)
    jobs = _Jobs(life="RUNNING", result=None)
    client, marks = _client(monkeypatch, store=store, jobs=jobs)
    body = client.get("/api/adoption/status").json()
    assert body["state"] == "RUNNING"
    assert marks == []


def test_status_when_unconfigured(monkeypatch):
    store = _Store()
    client, _ = _client(monkeypatch, job_id=None, store=store, jobs=_Jobs())
    body = client.get("/api/adoption/status").json()
    assert body["configured"] is False
    assert body["databricks_run_id"] is None


def test_mark_cached_document_stale_moves_the_timestamp_back_and_skips_running(monkeypatch):
    calls = []
    monkeypatch.setattr(cache_refresh, "execute", lambda sql, params=None: calls.append((sql, params)))
    cache_refresh.mark_cached_document_stale("mv_impact", 30)
    sql, params = calls[0]
    assert "refreshed_at = NOW() - INTERVAL '1 day'" in sql
    assert "refresh_status <> %s" in sql
    assert params == ("mv_impact", 30, cache_refresh.STATUS_RUNNING)


# ---------------------------------------------------------------------------
# Adoption schedule (settings) and job params
# ---------------------------------------------------------------------------


def test_adoption_schedule_is_stored_and_applied_to_the_adoption_job(monkeypatch, identities):
    store = _Store()
    updates = []

    class _W:
        def __init__(self, *a, **k):
            # The SDK serializes new_settings with as_dict() and removes fields through fields_to_remove.
            self.jobs = SimpleNamespace(
                update=lambda job_id, *, fields_to_remove=None, new_settings=None: updates.append(
                    (job_id, new_settings.as_dict() if new_settings is not None else None, fields_to_remove)
                )
            )

    import databricks.sdk as sdk

    monkeypatch.setattr(sdk, "WorkspaceClient", _W)
    monkeypatch.setattr(settings_module, "execute", store.execute)
    monkeypatch.setattr(settings_module, "fetch_val", store.fetch_val)
    monkeypatch.setattr(settings_module, "resolve_adoption_job_id", lambda: 42)

    app = FastAPI()
    app.include_router(settings_module.router, prefix="/api")
    client = TestClient(app, headers=auth_headers("tok-admin"))

    resp = client.post("/api/config/adoption-schedule", json={"cron_expression": "0 30 7 * * ?"})
    assert resp.status_code == 200
    assert resp.json() == {"cron": "0 30 7 * * ?", "status": "applied"}
    job_id, settings, _ = updates[0]
    assert job_id == 42
    assert settings["schedule"]["quartz_cron_expression"] == "0 30 7 * * ?"
    assert settings["schedule"]["timezone_id"] == "UTC"
    assert any("adoption_schedule_cron" in sql for sql, _ in store.executed)

    resp = client.post("/api/config/adoption-schedule", json={"cron_expression": "manual"})
    assert resp.status_code == 200
    assert updates[-1] == (42, None, ["schedule"])


def test_adoption_schedule_read_defaults_to_daily_six_utc(monkeypatch):
    store = _Store()
    monkeypatch.setattr(settings_module, "fetch_val", store.fetch_val)
    app = FastAPI()
    app.include_router(settings_module.router, prefix="/api")
    assert TestClient(app).get("/api/config/adoption-schedule").json() == {"cron": "0 0 6 * * ?"}


def test_adoption_schedule_is_not_editable_through_the_generic_config_editor():
    keys = discovery_job_params.editable_config_keys()
    assert "adoption_schedule_cron" not in keys
    assert "adoption_schedule_cron" in discovery_job_params.all_seed_defaults()


def test_adoption_notebook_params_exclude_the_app_principal(monkeypatch):
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/x/branches/y/endpoints/z")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "app-sp-id")
    params = discovery_job_params.adoption_notebook_params(
        run_tag="t1", triggered_by="manual", excluded_principals="job@example.com"
    )
    assert params["excluded_principals"] == "app-sp-id,job@example.com"
    assert params["window_days"] == "30"
    assert params["lakebase_endpoint"].startswith("projects/")


def test_adoption_notebook_params_pass_the_discovery_job_id_when_bound(monkeypatch):
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/x/branches/y/endpoints/z")
    monkeypatch.setenv("DISCOVERY_JOB_ID", "77")
    assert (
        discovery_job_params.adoption_notebook_params(run_tag="t1", triggered_by="manual")["discovery_job_id"] == "77"
    )
    # Unbound: the key is omitted so the job's own base parameter (the bundle reference) still applies.
    monkeypatch.delenv("DISCOVERY_JOB_ID")
    assert "discovery_job_id" not in discovery_job_params.adoption_notebook_params(run_tag="t1", triggered_by="manual")


def test_discovery_params_pass_the_adoption_job_id_for_the_hand_off(monkeypatch):
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/x/branches/y/endpoints/z")
    monkeypatch.setenv("ADOPTION_JOB_ID", "99")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "app-sp-id")
    params = discovery_job_params.notebook_params_from_config({}, "run-1")
    assert params["adoption_job_id"] == "99"
    assert params["app_principal_id"] == "app-sp-id"


# ---------------------------------------------------------------------------
# Cost: billing matched on the exact pipeline id
# ---------------------------------------------------------------------------


class _CostExecutor:
    def __init__(self):
        self.sql = []

    def execute_fetchall(self, sql):
        return [
            ["Latest Refresh Status", "Succeeded"],
            ["Pipeline Link", f"https://ws/#joblist/pipelines/{PIPELINE}/updates/1"],
        ]

    def execute(self, sql):
        self.sql.append(sql)
        return {
            "manifest": {
                "schema": {
                    "columns": [
                        {"name": c}
                        for c in (
                            "mv_status_id",
                            "snapshot_date",
                            "refresh_count",
                            "total_dbus",
                            "total_cost_usd",
                            "avg_dbu_per_refresh",
                            "compute_type",
                        )
                    ]
                }
            },
            "result": {"data_array": []},
        }

    def get_columns(self, result):
        return [c["name"] for c in result["manifest"]["schema"]["columns"]]


def test_materialization_pipeline_id_comes_from_describe_extended():
    assert cost_module._materialization_pipeline_id(_CostExecutor(), MV) == PIPELINE


def test_single_view_billing_query_matches_the_pipeline_id_not_a_name_substring(monkeypatch):
    monkeypatch.setattr(cost_module, "_record_refresh_snapshot", lambda **kwargs: None)
    executor = _CostExecutor()
    cost_module._sync_one_mv_refresh_cost(executor, 1, MV, PIPELINE, 30)
    sql = executor.sql[0]
    assert f"u.usage_metadata.dlt_pipeline_id = '{PIPELINE}'" in sql
    assert "LIKE" not in sql
