"""Caller identity, admin model, owner checks, DDL strictness, OBO data access, redaction."""

import hashlib
import json
from copy import deepcopy

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import app.backend.routes.workflow as workflow_module
from app.backend.redact import mask_sql
from app.backend.static_files import safe_frontend_file
from src.ddl_guard import DDLRejected, check_target, parse_metric_view_ddl, quote_fqn, split_identifier
from tests.unit.identity_helpers import assert_generated_id_insert, auth_headers, make_request

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
}
GOOD_DDL = (
    "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
    "version: 1.1\nsource: main.sales.orders\n$$"
)
MV_ROW = {
    "id": 7,
    "status": "CREATED",
    "mv_name": "main.metric_views.sales_mv",
    "generation_type": "METRIC_VIEW",
    "group_id": None,
    "candidate_id": None,
    "validation_status": "VALIDATED",
    "created_by": "owner@example.com",
    "field_map": json.dumps(FIELD_MAP),
    "materialization_plan": json.dumps({"materialization": None, "rationale": []}),
    "linked_pattern_ids": json.dumps([]),
    "ddl": GOOD_DDL,
    "approved_ddl": GOOD_DDL,
    "uc_tags": {},
    "mv_description": "",
}
GROUP_ROW = {
    "id": 3,
    "group_id": "g1",
    "example_sql": "SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE region = 'EU' GROUP BY region",
    "member_pattern_ids": ["p1"],
    "source_tables": ["main.sales.orders"],
    "join_features": [],
    "dimensions": [],
    "measures": [],
}


class Rec:
    def __init__(self, mv):
        self.mv = mv
        self.sql = []
        self.inserts = []
        self.all_rows = {}

    def fetch_one(self, sql, params=None):
        if "automated_uc_metric_views.mv_status" in sql:
            return deepcopy(self.mv) if self.mv is not None else None
        if "metric_view_candidates" in sql:
            return deepcopy(GROUP_ROW)
        return None

    def fetch_all(self, sql, params=None):
        for key, rows in self.all_rows.items():
            if key in sql:
                return deepcopy(rows)
        return []

    def execute(self, sql, params=None):
        self.sql.append((sql, params))

    def insert(self, table, sql, params=None, fetch="none"):
        assert_generated_id_insert(sql, params)
        self.inserts.append((table, sql, params))
        return {"id": len(self.inserts)}


class FakeExec:
    log: list = []
    tokens: list = []
    fail: dict = {}

    def __init__(self, host, warehouse, token):
        FakeExec.tokens.append(token)

    def execute(self, sql, **kwargs):
        FakeExec.log.append(sql)
        for needle, exc in FakeExec.fail.items():
            if needle in sql:
                raise exc
        return {"statement_id": "s", "result": {"data_array": []}, "status": {"state": "SUCCEEDED"}}


def build_wf_client(monkeypatch):
    """Workflow routes over a recording Lakebase fake and FakeExec; the ``wf`` fixture (conftest.py)."""
    FakeExec.log, FakeExec.tokens, FakeExec.fail = [], [], {}
    rec = Rec(deepcopy(MV_ROW))
    monkeypatch.setattr(workflow_module, "fetch_one", rec.fetch_one)
    monkeypatch.setattr(workflow_module, "fetch_all", rec.fetch_all)
    monkeypatch.setattr(workflow_module, "execute", rec.execute)
    monkeypatch.setattr(workflow_module, "insert_with_generated_id", rec.insert)
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    # A create claims its row with an atomic UPDATE; the stub stands for a claim that succeeds.
    monkeypatch.setattr(workflow_module, "_claim_mv_for_create", lambda mv_status_id: True)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "sp-token")
    monkeypatch.setattr(workflow_module, "get_workspace_host", lambda: "https://host")
    monkeypatch.setattr(workflow_module, "get_warehouse_id", lambda: "wh")
    monkeypatch.setattr(workflow_module, "_catalog_columns_for_mv", lambda mv: None)
    monkeypatch.setattr(workflow_module, "enforce_source_read_access", lambda tables, token, **kwargs: list(tables))
    monkeypatch.setattr(workflow_module, "_verify_edited_binding", lambda executor, doc: None)
    monkeypatch.setattr("src.sql_executor.SQLExecutor", FakeExec)

    app = FastAPI()
    app.include_router(workflow_module.router)
    client = TestClient(app)
    client.rec = rec
    return client


# --- 1. Caller identity and admin model -----------------------------------------------------


def test_admins_group_member_is_admin(identities):
    assert identities.caller_context(make_request("tok-admin")).is_admin is True


def test_app_can_manage_grants_admin(identities):
    assert identities.caller_context(make_request("tok-app-manager")).is_admin is True


def test_plain_user_is_not_admin_and_require_admin_is_403(identities):
    assert identities.caller_context(make_request("tok-owner")).is_admin is False
    with pytest.raises(HTTPException) as err:
        identities.require_admin(make_request("tok-owner"))
    assert err.value.status_code == 403


def test_missing_token_inside_the_app_is_401(identities, monkeypatch):
    monkeypatch.setenv("DATABRICKS_APP_NAME", "automated-uc-metric-views")
    with pytest.raises(HTTPException) as err:
        identities.current_user_token(make_request(None))
    assert err.value.status_code == 401


def test_local_dev_pat_is_accepted_outside_the_app(identities, monkeypatch):
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.setenv("DATABRICKS_TOKEN", "tok-admin")
    assert identities.current_user_token(make_request(None)) == "tok-admin"


def test_revoked_token_is_401(identities):
    with pytest.raises(HTTPException) as err:
        identities.caller_context(make_request("tok-revoked"))
    assert err.value.status_code == 401


def test_admin_decision_is_cached_per_token_hash_and_token_is_never_a_key(identities, monkeypatch):
    calls = {"n": 0}
    real = identities._fetch_scim_me

    def counting(token):
        calls["n"] += 1
        return real(token)

    monkeypatch.setattr(identities, "_fetch_scim_me", counting)
    identities.caller_context(make_request("tok-admin"))
    identities.caller_context(make_request("tok-admin"))
    assert calls["n"] == 1
    keys = list(identities._CONTEXT_CACHE)
    assert keys == [hashlib.sha256(b"tok-admin").hexdigest()]
    assert all("tok-admin" not in k for k in keys)


def test_unreadable_app_acl_fails_closed(identities, monkeypatch):
    def boom(token, name):
        raise RuntimeError("permissions read denied")

    monkeypatch.setattr(identities, "_fetch_app_acl", boom)
    assert identities.caller_context(make_request("tok-app-manager")).is_admin is False


def test_api_me_reports_admin_status(identities):
    from app.backend.api import app as api_app

    client = TestClient(api_app)
    admin = client.get("/api/me", headers=auth_headers("tok-admin")).json()
    assert admin == {"user_name": "admin@example.com", "is_admin": True, "identified": True}
    owner = client.get("/api/me", headers=auth_headers("tok-owner")).json()
    assert owner["is_admin"] is False


# --- 2. Admin-only configuration, pipeline and cost routes ----------------------------------


class _FakeJobs:
    def update(self, **kwargs):
        return None


class _FakeWorkspace:
    def __init__(self, *a, **k):
        self.jobs = _FakeJobs()


def build_settings_client(monkeypatch):
    """Settings routes over stubbed Lakebase and workspace calls; the ``settings_client`` fixture (conftest.py)."""
    from app.backend.routes import settings as settings_module

    monkeypatch.setattr(settings_module, "execute", lambda *a, **k: None)
    monkeypatch.setattr(settings_module, "fetch_all", lambda *a, **k: [])
    monkeypatch.setattr(settings_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr(settings_module, "resolve_adoption_job_id", lambda: 22)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", _FakeWorkspace)
    app = FastAPI()
    app.include_router(settings_module.router)
    return TestClient(app)


def test_put_config_is_admin_only(settings_client):
    body = {"items": [{"key": "output_schema", "value": "x"}]}
    assert settings_client.put("/config", json=body, headers=auth_headers("tok-owner")).status_code == 403
    assert settings_client.put("/config", json=body, headers=auth_headers("tok-admin")).status_code == 200


def test_adoption_schedule_is_admin_only(settings_client):
    body = {"cron_expression": "0 0 6 * * ?"}
    assert (
        settings_client.post("/config/adoption-schedule", json=body, headers=auth_headers("tok-owner")).status_code
        == 403
    )
    assert (
        settings_client.post("/config/adoption-schedule", json=body, headers=auth_headers("tok-admin")).status_code
        == 200
    )


def test_pipeline_run_is_admin_only(monkeypatch, identities):
    from app.backend.routes import pipeline as pipeline_module

    monkeypatch.setattr(pipeline_module, "fetch_all", lambda *a, **k: [])
    app = FastAPI()
    app.include_router(pipeline_module.router)
    client = TestClient(app, raise_server_exceptions=False)
    assert client.post("/pipeline/run", json={}, headers=auth_headers("tok-owner")).status_code == 403
    assert client.post("/pipeline/run", json={}, headers=auth_headers("tok-admin")).status_code not in (401, 403)


def test_cost_refresh_is_admin_only(monkeypatch, identities):
    from app.backend.routes import cost as cost_module

    monkeypatch.setattr(cost_module, "queue_cached_refresh", lambda *a, **k: False)
    monkeypatch.setattr(cost_module, "_get_cost_overview_document", lambda days: {"meta": {}})
    app = FastAPI()
    app.include_router(cost_module.router)
    client = TestClient(app)
    assert client.post("/cost/refresh", headers=auth_headers("tok-owner")).status_code == 403
    assert client.post("/cost/refresh", headers=auth_headers("tok-admin")).status_code == 200


def test_adoption_refresh_stays_open_to_every_user(monkeypatch, identities):
    from app.backend.routes import adoption as adoption_module

    monkeypatch.setattr(adoption_module, "resolve_adoption_job_id", lambda: None)
    app = FastAPI()
    app.include_router(adoption_module.router)
    resp = TestClient(app).post("/adoption/refresh", headers=auth_headers("tok-owner"))
    # Not 401/403: the route is open to every user; 503 here only because no job is configured.
    assert resp.status_code == 503


# --- 3. Owner or admin on per-MV routes -----------------------------------------------------


def test_ddl_edit_owner_and_admin_allowed_others_forbidden(wf):
    body = {"ddl": GOOD_DDL.replace("version: 1.1", "version: 1.1\ncomment: edited")}
    assert wf.put("/mv/7/ddl", json=body, headers=auth_headers("tok-other")).status_code == 403
    assert wf.put("/mv/7/ddl", json=body, headers=auth_headers("tok-owner")).status_code == 200
    assert wf.put("/mv/7/ddl", json=body, headers=auth_headers("tok-admin")).status_code == 200


def test_schedule_other_user_forbidden(wf):
    resp = wf.put("/mv/7/schedule", json={"schedule": "every 6 hours"}, headers=auth_headers("tok-other"))
    assert resp.status_code == 403


def test_rollback_other_user_forbidden_and_owner_allowed(wf):
    assert wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-other")).status_code == 403
    assert wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner")).status_code == 200


def test_finalize_other_user_forbidden(wf):
    resp = wf.post("/mv/finalize", json={"mv_status_id": 7}, headers=auth_headers("tok-other"))
    assert resp.status_code == 403


def test_finalize_force_needs_admin_even_for_the_owner(wf):
    mv = dict(MV_ROW, validation_status=None)
    wf.rec.mv = mv
    body = {"mv_status_id": 7, "force": True, "reason": "trust the generator"}
    assert wf.post("/mv/finalize", json=body, headers=auth_headers("tok-owner")).status_code == 403
    resp = wf.post("/mv/finalize", json=body, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200
    assert resp.json()["forced"] is True


def test_owner_finalize_of_validated_view_is_allowed(wf):
    wf.rec.mv = dict(
        MV_ROW,
        validation_summary={
            "validated_measures": [],
            "validated_dimensions": [],
            "unvalidated_dimensions": [],
            "matched_pattern_ids": [],
        },
    )
    resp = wf.post("/mv/finalize", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200


def test_finalize_refuses_rolled_back_rows(wf):
    wf.rec.mv = dict(MV_ROW, status="REJECTED")
    resp = wf.post("/mv/finalize", json={"mv_status_id": 7}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 409


# --- 4. DDL strictness ----------------------------------------------------------------------


def test_parser_accepts_the_canonical_statement():
    parsed = parse_metric_view_ddl(GOOD_DDL)
    assert parsed.target == ("main", "metric_views", "sales_mv")
    assert parsed.doc == {"version": 1.1, "source": "main.sales.orders"}


@pytest.mark.parametrize(
    "ddl",
    [
        "CREATE OR REPLACE VIEW main.metric_views.v WITH METRICS LANGUAGE YAML AS $$\nversion: 1.1\nx: $$ DROP TABLE a $$",
        "CREATE OR REPLACE VIEW main.metric_views.v WITH METRICS LANGUAGE YAML AS $$\nversion: 1.1\n$$;\nDROP TABLE t",
        "CREATE OR REPLACE VIEW main.metric_views.v WITH METRICS LANGUAGE YAML AS $$\nversion: 1.1\n$$ extra",
        "CREATE TABLE main.metric_views.v AS SELECT 1",
        "CREATE OR REPLACE VIEW main.metric_views.v WITH METRICS LANGUAGE YAML AS $$\n- a\n- b\n$$",
        "CREATE OR REPLACE VIEW main.metric_views.v WITH METRICS LANGUAGE YAML AS $$\nversion: [1\n$$",
    ],
)
def test_parser_rejects_unsafe_or_malformed_ddl(ddl):
    with pytest.raises(DDLRejected):
        parse_metric_view_ddl(ddl)


def test_parser_rejects_dollar_dollar_inside_the_body():
    ddl = "CREATE OR REPLACE VIEW main.metric_views.v WITH METRICS LANGUAGE YAML AS $$\nversion: 1.1\ncomment: $$x\n$$"
    with pytest.raises(DDLRejected):
        parse_metric_view_ddl(ddl)


def test_target_must_equal_registered_name_and_sit_in_output_schema():
    with pytest.raises(DDLRejected, match="does not match"):
        check_target(
            GOOD_DDL.replace("sales_mv", "other_mv"),
            mv_name="main.metric_views.sales_mv",
            output_catalog="main",
            output_schema="metric_views",
        )
    with pytest.raises(DDLRejected, match="outside the configured output schema"):
        check_target(
            GOOD_DDL.replace("main.metric_views", "main.finance"),
            mv_name="main.finance.sales_mv",
            output_catalog="main",
            output_schema="metric_views",
        )


def test_identifiers_are_quoted_and_split_correctly():
    assert quote_fqn("main.metric_views.sales_mv") == "`main`.`metric_views`.`sales_mv`"
    assert split_identifier("`my cat`.`s`.`t`") == ("my cat", "s", "t")
    with pytest.raises(DDLRejected):
        quote_fqn("main.x; DROP TABLE y")


def test_ddl_edit_rejects_dollar_dollar_and_wrong_target(wf):
    bad_body = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\nversion: 1.1\n# $$\n$$"
    )
    assert wf.put("/mv/7/ddl", json={"ddl": bad_body}, headers=auth_headers("tok-owner")).status_code == 400
    wrong = GOOD_DDL.replace("sales_mv", "elsewhere")
    assert wf.put("/mv/7/ddl", json={"ddl": wrong}, headers=auth_headers("tok-owner")).status_code == 400


def test_ddl_edit_rejects_non_mapping_yaml(wf):
    ddl = "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n- a\n$$"
    assert wf.put("/mv/7/ddl", json={"ddl": ddl}, headers=auth_headers("tok-owner")).status_code == 400


def test_legacy_materialized_view_ddl_cannot_be_edited(wf):
    wf.rec.mv = dict(MV_ROW, generation_type="MATERIALIZED_VIEW")
    resp = wf.put("/mv/7/ddl", json={"ddl": GOOD_DDL}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 409


def test_create_refuses_rejected_and_finalized_rows(wf):
    for status in ("REJECTED", "FINALIZED"):
        wf.rec.mv = dict(MV_ROW, status=status)
        resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
        assert resp.status_code == 409
    assert FakeExec.log == []


def test_create_refuses_stored_ddl_with_wrong_target_before_any_sp_statement(wf):
    wf.rec.mv = dict(MV_ROW, ddl=GOOD_DDL.replace("sales_mv", "other"))
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 400
    assert FakeExec.log == []


def test_create_is_owner_or_admin(wf):
    assert wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-other")).status_code == 403


def test_binding_check_runs_on_the_edited_yaml_and_its_probe_is_the_one_executed(wf, monkeypatch):
    seen = {}

    def record(executor, doc):
        seen["doc"] = doc
        return "SELECT 'PROBE-FROM-EDITED-YAML'"

    monkeypatch.setattr(workflow_module, "_verify_edited_binding", record)
    wf.rec.mv = dict(MV_ROW, ddl=GOOD_DDL.replace("version: 1.1", "version: 1.1\ncomment: edited"))
    wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert seen["doc"]["comment"] == "edited"
    assert seen["doc"]["source"] == "main.sales.orders"
    assert any("PROBE-FROM-EDITED-YAML" in s for s in FakeExec.log)


def test_failed_edited_binding_stops_create_before_ddl(wf, monkeypatch):
    def refuse(executor, doc):
        raise HTTPException(400, detail={"message": "bad column", "removed_fields": ["measure bogus"]})

    monkeypatch.setattr(workflow_module, "_verify_edited_binding", refuse)
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 400
    assert not any(s.startswith("CREATE") for s in FakeExec.log)


def test_verify_edited_binding_reports_missing_columns(monkeypatch):
    import src.metric_view_generator as mvg

    monkeypatch.setattr(workflow_module, "_fetch_cached_spine_columns", lambda names, **k: ({}, {}, {}))
    monkeypatch.setattr(
        mvg,
        "resolve_spine_columns",
        lambda executor, names, **k: {"main.sales.orders": {"region", "amount"}},
    )
    good = {
        "source": "main.sales.orders",
        "dimensions": [{"name": "r", "expr": "region"}],
        "measures": [{"name": "t", "expr": "SUM(amount)"}],
    }
    assert workflow_module._verify_edited_binding(None, good) is not None
    bad = {"source": "main.sales.orders", "measures": [{"name": "t", "expr": "SUM(bogus_col)"}]}
    with pytest.raises(HTTPException) as err:
        workflow_module._verify_edited_binding(None, bad)
    assert err.value.status_code == 400
    assert err.value.detail["removed_fields"]


# --- 5. Consumer grants and quoting ---------------------------------------------------------


def test_create_grants_select_to_creator_and_configured_principals(wf, monkeypatch):
    monkeypatch.setattr(
        workflow_module,
        "fetch_val",
        lambda sql, *a, **k: "analyst@example.com, grp-data" if "consumer_principals" in sql else None,
    )
    FakeExec.fail = {"TO `grp-data`": RuntimeError("PERMISSION_DENIED: cannot grant")}
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "CREATED"
    # The caller is a non-admin: the response lists only the caller's own principal. Every principal is still granted.
    assert body["consumer_grants"] == {"granted": ["owner@example.com"], "failed": []}
    grants = [s for s in FakeExec.log if s.startswith("GRANT")]
    assert "GRANT SELECT ON VIEW `main`.`metric_views`.`sales_mv` TO `owner@example.com`" in grants
    assert "GRANT SELECT ON VIEW `main`.`metric_views`.`sales_mv` TO `analyst@example.com`" in grants
    assert any("status = 'CREATED'" in s for s, _ in wf.rec.sql)


def test_create_warns_when_a_consumer_principal_is_a_broad_group(wf, monkeypatch):
    monkeypatch.setattr(
        workflow_module,
        "fetch_val",
        lambda sql, *a, **k: "Account Users, grp-data" if "consumer_principals" in sql else None,
    )
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    warnings = resp.json()["warnings"]
    assert [w["principal"] for w in warnings] == ["Account Users"]
    assert warnings[0]["code"] == "BROAD_CONSUMER_GROUP"
    assert warnings[0]["message"] == (
        "Consumers granted SELECT read the view with the owner's rights (the app service principal): "
        "every member of Account Users can read all source rows the view exposes."
    )
    # The warning does not block the grants: every principal is still granted.
    assert any("TO `grp-data`" in s for s in FakeExec.log if s.startswith("GRANT"))


def test_create_has_no_warning_for_a_scoped_group(wf, monkeypatch):
    monkeypatch.setattr(
        workflow_module, "fetch_val", lambda sql, *a, **k: "grp-data" if "consumer_principals" in sql else None
    )
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert resp.json()["warnings"] == []


def test_tags_and_comment_use_quoted_identifiers(wf):
    wf.rec.mv = dict(MV_ROW, uc_tags={"owner_team": "data"}, mv_description="Sales")
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert "ALTER VIEW `main`.`metric_views`.`sales_mv` SET TAGS ('owner_team' = 'data')" in FakeExec.log
    assert "COMMENT ON TABLE `main`.`metric_views`.`sales_mv` IS 'Sales'" in FakeExec.log


def test_rollback_drop_is_quoted(wf):
    wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert "DROP VIEW IF EXISTS `main`.`metric_views`.`sales_mv`" in FakeExec.log


def test_rollback_drop_failure_keeps_status_and_reports_error(wf):
    FakeExec.fail = {"DROP": RuntimeError("[PERMISSION_DENIED] no privilege")}
    resp = wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 502
    assert not any("REJECTED" in s for s, _ in wf.rec.sql)


# --- 6. Validate: caller token, permissions, no row values persisted -----------------------


def _patch_validation(monkeypatch, outcome="MISMATCH"):
    import src.validation_engine as ve

    def fake_equivalence(executor, original, rewritten, **kwargs):
        return {
            "outcome": outcome,
            "reason": "values differ",
            "source_versions": {"main.sales.orders": 12},
            "baseline_row_count": 1,
            "mv_row_count": 1,
            "sample_diff": [{"row": 1, "column": "region", "baseline": "SECRET-ROW-VALUE", "mv": "x"}],
            "join_hint": None,
        }

    monkeypatch.setattr(ve, "run_equivalence", fake_equivalence)
    monkeypatch.setattr(ve, "probe_materialization", lambda *a, **k: {"served_by": "base"})


def test_validate_runs_with_the_caller_token_and_persists_no_row_values(wf, monkeypatch):
    _patch_validation(monkeypatch)
    wf.rec.mv = dict(MV_ROW, group_id="g1")
    wf.rec.all_rows = {}
    monkeypatch.setattr(workflow_module, "fetch_all", wf.rec.fetch_all)
    resp = wf.post("/mv/validate", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert "tok-owner" in FakeExec.tokens
    assert "sp-token" not in FakeExec.tokens
    # A non-admin gets the structural reason but no row values (a sample could reveal another user's masked literal).
    owner_detail = resp.json()["details"][0]
    assert owner_detail["sample_diff"] is None
    assert "SECRET-ROW-VALUE" not in resp.text
    assert owner_detail["outcome"] == "MISMATCH"
    # Admins get the live sample; storage never does.
    admin_resp = wf.post("/mv/validate", json={"mv_status_id": 7}, headers=auth_headers("tok-admin"))
    assert admin_resp.status_code == 200, admin_resp.text
    assert admin_resp.json()["details"][0]["sample_diff"][0]["baseline"] == "SECRET-ROW-VALUE"
    stored = [p for t, sql, p in wf.rec.inserts if t.endswith("validation_results")]
    assert stored, "validation results must be persisted"
    sample_param_index = 10
    assert all(p[sample_param_index] == "[]" for p in stored)
    assert not any("SECRET-ROW-VALUE" in json.dumps(p, default=str) for p in stored)


def test_validate_is_owner_or_admin_and_others_run_no_sp_statement(wf, monkeypatch):
    _patch_validation(monkeypatch)
    wf.rec.mv = dict(MV_ROW, group_id="g1")
    monkeypatch.setattr(workflow_module, "fetch_all", wf.rec.fetch_all)
    body = {"mv_status_id": 7}
    assert wf.post("/mv/validate", json=body, headers=auth_headers("tok-other")).status_code == 403
    assert "sp-token" not in FakeExec.tokens and "tok-other" not in FakeExec.tokens
    assert wf.post("/mv/validate", json=body, headers=auth_headers("tok-owner")).status_code == 200
    assert wf.post("/mv/validate", json=body, headers=auth_headers("tok-admin")).status_code == 200


def test_permission_refusal_becomes_a_clear_reason(monkeypatch):
    import src.validation_engine as ve
    from src.sql_executor import StatementApiError

    class Denied:
        def get_table_version(self, table):
            raise StatementApiError(
                status_code=403,
                response_text="PERMISSION_DENIED: User does not have SELECT on table main.sales.orders",
                statement_kind="describe",
                statement_preview=f"DESCRIBE HISTORY {table}",
            )

        def execute(self, sql, **kwargs):
            raise AssertionError("no query should run after the privilege refusal")

    outcome = ve.run_equivalence(
        Denied(), "SELECT region FROM main.sales.orders", "SELECT region FROM main.metric_views.sales_mv"
    )
    assert outcome["outcome"] == "ERROR"
    assert "SELECT on main.sales.orders" in outcome["reason"]
    assert "CAN_USE on the SQL warehouse" in outcome["reason"]


def test_management_detail_hides_row_samples_and_masks_sql_for_non_admins(monkeypatch, identities):
    from app.backend.routes import management as management_module

    stored = {
        "id": 7,
        "candidate_id": None,
        "group_id": "g1",
        "mv_name": "main.metric_views.sales_mv",
        "generation_type": "METRIC_VIEW",
        "status": "VALIDATED",
    }
    validation = {
        "id": 1,
        "mv_status_id": 7,
        "outcome": "MISMATCH",
        "original_sql": "SELECT * FROM main.sales.orders WHERE region = 'EU'",
        "rewritten_sql": "SELECT * FROM main.metric_views.sales_mv WHERE region = 'EU'",
        "sample_diff": json.dumps([{"row": 1, "baseline": "LEAKED-VALUE"}]),
    }

    def one(sql, params=None):
        if "mv_status" in sql:
            return dict(stored)
        if "metric_view_candidates" in sql:
            return dict(GROUP_ROW)
        return None

    monkeypatch.setattr(management_module, "fetch_one", one)
    monkeypatch.setattr(management_module, "fetch_all", lambda sql, params=None: [dict(validation)])
    app = FastAPI()
    app.include_router(management_module.router)
    client = TestClient(app)

    other = client.get("/mv/7", headers=auth_headers("tok-other")).json()
    row = other["validations"][0]
    assert row["sample_diff"] == []
    assert "'EU'" not in row["original_sql"]
    assert "'EU'" not in other["group_candidate"]["example_sql"]

    admin = client.get("/mv/7", headers=auth_headers("tok-admin")).json()
    assert admin["validations"][0]["sample_diff"] == []
    assert "'EU'" in admin["validations"][0]["original_sql"]


# --- 7. OBO access gate ---------------------------------------------------------------------


def test_access_gate_lists_the_tables_the_caller_cannot_read(monkeypatch, identities):
    from app.backend import access
    from src.sql_executor import StatementApiError

    class Partial:
        def __init__(self, *a, **k):
            pass

        def execute(self, sql, **kwargs):
            if "secret" in sql:
                raise StatementApiError(
                    status_code=403, response_text="PERMISSION_DENIED", statement_kind="select", statement_preview=sql
                )
            return {"statement_id": "s"}

    monkeypatch.setattr("src.sql_executor.SQLExecutor", Partial)
    monkeypatch.setattr("app.backend.auth.get_workspace_host", lambda: "https://host")
    monkeypatch.setattr("app.backend.auth.get_warehouse_id", lambda: "wh")
    with pytest.raises(HTTPException) as err:
        access.enforce_source_read_access(["main.sales.orders", "main.hr.secret"], token="tok-other")
    assert err.value.status_code == 403
    assert err.value.detail["tables"] == ["main.hr.secret"]
    assert "CAN_USE" in err.value.detail["requirement"]


def test_generate_runs_the_gate_on_the_callers_token_before_sp_reads(wf, monkeypatch):
    seen = {}

    def gate(tables, token, **kwargs):
        seen["tables"], seen["token"] = list(tables), token
        raise HTTPException(403, detail={"message": "no", "tables": list(tables)})

    monkeypatch.setattr(workflow_module, "enforce_source_read_access", gate)
    resp = wf.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-other"))
    assert resp.status_code == 403
    assert seen == {"tables": ["main.sales.orders"], "token": "tok-other"}


# --- 8. Literal masking for non-admins ------------------------------------------------------


def test_mask_sql_replaces_literals_but_keeps_shape():
    masked = mask_sql("SELECT region FROM main.sales.orders WHERE region = 'EU' AND amount > 1500")
    assert "EU" not in masked and "1500" not in masked
    assert "main.sales.orders" in masked


def test_examples_route_masks_literals_for_non_admins(wf):
    wf.rec.all_rows = {
        "mv_candidates": [
            {
                "pattern_id": "p1",
                "feature_path": "f",
                "frequency": 3,
                "avg_duration_sec": 1,
                "compute_waste_sec": 1,
                "impact_score": 1,
                "complexity": 1,
                "example_sql": GROUP_ROW["example_sql"],
            }
        ]
    }
    other = wf.get("/metric-views/g1/examples", headers=auth_headers("tok-other")).json()
    assert "'EU'" not in other["examples"][0]["sql"]
    admin = wf.get("/metric-views/g1/examples", headers=auth_headers("tok-admin")).json()
    assert "'EU'" in admin["examples"][0]["sql"]


def test_patterns_hide_sql_and_block_literal_search_for_non_admins(monkeypatch, identities):
    from app.backend.routes import patterns as patterns_module

    seen_sql = []
    row = {
        "id": 1,
        "pattern_id": "p1",
        "feature_path": "f",
        "frequency": 3,
        "avg_duration_sec": 1,
        "compute_waste_sec": 1,
        "impact_score": 1,
        "complexity": 1,
        "candidate_state": "ACTIVE",
        "example_sql": "SELECT * FROM main.sales.orders WHERE region = 'EU'",
    }

    def val(sql, params=None):
        seen_sql.append(sql)
        return 0

    monkeypatch.setattr(patterns_module, "fetch_val", val)
    monkeypatch.setattr(patterns_module, "fetch_all", lambda sql, params=None: [dict(row)])
    app = FastAPI()
    app.include_router(patterns_module.router)
    client = TestClient(app)
    resp = client.get("/patterns?search=EU", headers=auth_headers("tok-other")).json()
    assert "'EU'" not in resp["patterns"][0]["example_sql"]
    assert all("example_sql ILIKE" not in s for s in seen_sql)
    resp = client.get("/patterns", headers=auth_headers("tok-admin")).json()
    assert "'EU'" in resp["patterns"][0]["example_sql"]


def test_impact_top_legacy_sql_is_masked_for_non_admins():
    from app.backend.routes import impact as impact_module

    document = {
        "payload": {
            "details": [
                {
                    "migration": {
                        "top_legacy": [
                            {
                                "original_sql": "SELECT * FROM t WHERE c = 'PII-42'",
                                "rewritten_sql": "SELECT 1 WHERE c = 'PII-42'",
                            }
                        ]
                    }
                }
            ]
        },
        "meta": {},
    }
    masked = impact_module._impact_response(document, admin=False)
    entry = masked["details"][0]["migration"]["top_legacy"][0]
    assert "PII-42" not in json.dumps(entry)
    raw = impact_module._impact_response(document, admin=True)
    assert "PII-42" in json.dumps(raw["details"][0]["migration"]["top_legacy"][0])


# --- 9. Static file path guard --------------------------------------------------------------


@pytest.fixture
def frontend(tmp_path):
    root = tmp_path / "dist"
    (root / "assets").mkdir(parents=True)
    (root / "index.html").write_text("<html></html>")
    (root / "assets" / "app.js").write_text("console.log(1)")
    (tmp_path / "secret.txt").write_text("TOP-SECRET")
    return root


def test_static_file_inside_root_is_served(frontend):
    assert safe_frontend_file(frontend, "assets/app.js") == (frontend / "assets" / "app.js").resolve()


@pytest.mark.parametrize(
    "requested",
    [
        "../secret.txt",
        "assets/../../secret.txt",
        "/etc/passwd",
        "/" + "/".join(["..", "secret.txt"]),
        "..",
        "assets/../../../../../../etc/passwd",
        "bad\x00name",
    ],
)
def test_path_traversal_is_rejected(frontend, requested):
    assert safe_frontend_file(frontend, requested) is None


def test_encoded_traversal_is_rejected_after_decoding(frontend):
    # Starlette decodes %2e%2e%2f before routing, so the handler sees a plain "../" path.
    from urllib.parse import unquote

    decoded = unquote("..%2f..%2fsecret.txt")
    assert safe_frontend_file(frontend, decoded) is None


def test_symlink_escaping_the_root_is_rejected(frontend, tmp_path):
    (frontend / "link.txt").symlink_to(tmp_path / "secret.txt")
    assert safe_frontend_file(frontend, "link.txt") is None


def test_main_serves_only_through_the_guard():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[2] / "app" / "main.py").read_text()
    assert "safe_frontend_file(FRONTEND_DIR, full_path)" in source
    assert '".." not in full_path' not in source
