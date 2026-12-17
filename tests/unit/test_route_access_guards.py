"""Security checks: edited-YAML source gate, fail-closed table derivation, identity and
infrastructure redaction, admin-only compute listings, refresh throttles, config identifiers and
literal escaping. Route tests reuse the identity fixtures in tests/conftest.py and tests/unit/identity_helpers.py.
"""

import importlib
import json
import threading
from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import app.backend.routes.workflow as workflow_module
from app.backend import access
from app.backend.redact import identity_view, mask_sql, redact_payload, restrict_fields
from src.ddl_guard import (
    DDLRejected,
    check_expression,
    metric_view_doc_tables,
    quote_string_literal,
    resolve_table_name,
    tables_in_sql,
)
from tests.unit.identity_helpers import auth_headers, make_request, run_handler
from tests.unit.test_identity_authorization import GROUP_ROW, MV_ROW, Rec

# --- fakes -----------------------------------------------------------------------------------


class _Denied(Exception):
    status_code = 403


class SPLog:
    """Statements the app ran, by the token they used. ``sp-token`` is the app service principal."""

    statements: list = []
    bindings: list = []

    @classmethod
    def reset(cls):
        cls.statements = []
        cls.bindings = []

    @classmethod
    def sp_statements(cls):
        return [sql for token, sql in cls.statements if token == "sp-token"]


class FakeSQL:
    """Warehouse stand-in: the caller's token cannot read ``main.hr``; the app SP can."""

    def __init__(self, host, warehouse, token):
        self.token = token

    def execute(self, sql, **kwargs):
        SPLog.statements.append((self.token, sql))
        if self.token != "sp-token" and "`hr`" in sql:
            raise _Denied("PERMISSION_DENIED: no SELECT on main.hr")
        return {"statement_id": "s", "result": {"data_array": []}, "status": {"state": "SUCCEEDED"}}

    def execute_fetchall(self, sql, **kwargs):
        self.execute(sql)
        return []


def _ddl(source="main.sales.orders", join=None, join_on="source.region = j.region", measure_expr=None):
    lines = ["version: 1.1", f"source: {source}"]
    if join:
        lines += ["joins:", "  - name: j", f"    source: {join}", f"    on: {join_on}"]
    if measure_expr is not None:
        lines += ["measures:", "  - name: m", f"    expr: {measure_expr}"]
    body = "\n".join(lines)
    return f"CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n{body}\n$$"


def build_wf2_client(monkeypatch):
    """Workflow routes with an SP statement log (FakeSQL); the ``wf2`` fixture (conftest.py)."""
    SPLog.reset()
    rec = Rec(deepcopy(MV_ROW))
    monkeypatch.setattr(workflow_module, "fetch_one", rec.fetch_one)
    monkeypatch.setattr(workflow_module, "fetch_all", rec.fetch_all)
    monkeypatch.setattr(workflow_module, "execute", rec.execute)
    monkeypatch.setattr(workflow_module, "insert_with_generated_id", rec.insert)
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "_claim_mv_for_create", lambda mv_status_id: True)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "sp-token")
    monkeypatch.setattr(workflow_module, "get_workspace_host", lambda: "https://host")
    monkeypatch.setattr(workflow_module, "get_warehouse_id", lambda: "wh")
    monkeypatch.setattr(workflow_module, "_catalog_columns_for_mv", lambda mv: None)
    monkeypatch.setattr(
        workflow_module, "_verify_edited_binding", lambda executor, doc: SPLog.bindings.append(doc) or None
    )
    monkeypatch.setattr("src.sql_executor.SQLExecutor", FakeSQL)
    monkeypatch.setattr("app.backend.auth.get_workspace_host", lambda: "https://host")
    monkeypatch.setattr("app.backend.auth.get_warehouse_id", lambda: "wh")

    app = FastAPI()
    app.include_router(workflow_module.router)
    client = TestClient(app)
    client.rec = rec
    return client


# --- 1. Edited YAML: caller gate before any SP statement --------------------------------


def test_create_refuses_an_edited_join_the_caller_cannot_read_before_any_sp_statement(wf2):
    wf2.rec.mv = dict(MV_ROW, ddl=_ddl(join="main.hr.secret"))
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert resp.json()["detail"]["tables"] == ["main.hr.secret"]
    assert SPLog.sp_statements() == []
    assert SPLog.bindings == []


def test_create_refuses_an_edited_source_the_caller_cannot_read(wf2):
    wf2.rec.mv = dict(MV_ROW, ddl=_ddl(source="main.hr.secret"))
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert SPLog.sp_statements() == []


def test_create_with_readable_edited_tables_proceeds_and_gates_the_edited_sources(wf2):
    # Adding a join is a structural edit: an owner is refused, an admin may create it.
    wf2.rec.mv = dict(MV_ROW, ddl=_ddl(join="main.sales.regions"))
    owner = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert owner.status_code == 403
    assert SPLog.sp_statements() == []
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200
    probed = [sql for token, sql in SPLog.statements if token == "tok-owner"]
    assert any("`regions`" in sql for sql in probed)
    assert SPLog.sp_statements()  # the SP runs only after the gate passed


def test_update_ddl_refuses_an_edited_join_the_caller_cannot_read(wf2):
    body = {"ddl": _ddl(join="main.hr.secret")}
    resp = wf2.put("/mv/7/ddl", json=body, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert wf2.rec.sql == []  # nothing stored
    assert SPLog.sp_statements() == []


@pytest.mark.parametrize("bad_source", ["sales.orders", "orders", "main.sales.orders.extra"])
def test_two_part_or_unqualified_edited_source_is_rejected(wf2, bad_source):
    wf2.rec.mv = dict(MV_ROW, ddl=_ddl(source=bad_source))
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 400
    assert SPLog.sp_statements() == []


def test_two_part_edited_join_is_refused_as_structural_for_an_owner(wf2):
    # Adding a join is structural: an owner's edit is refused with 403 before anything is stored or run.
    body = {"ddl": _ddl(join="sales.regions")}
    resp = wf2.put("/mv/7/ddl", json=body, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert wf2.rec.sql == []


def test_subquery_in_an_owner_measure_is_refused_as_a_structural_addition(wf2):
    # A new measure is an addition, which needs an admin. The owner's SQL is never run or stored.
    body = {"ddl": _ddl(measure_expr='"(SELECT max(x) FROM main.hr.secret)"')}
    resp = wf2.put("/mv/7/ddl", json=body, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert resp.json()["detail"] == "structural changes need an admin; regenerate the view instead"
    assert SPLog.statements == []  # no warehouse call, not even a probe


# --- 2. Fail closed on empty or unresolvable table sets --------------------------------


def test_gate_refuses_an_empty_table_set(identities):
    with pytest.raises(HTTPException) as err:
        access.enforce_source_read_access([], token="tok-owner")
    assert err.value.status_code == 403
    assert err.value.detail["tables"] == []


def test_gate_requires_three_part_names(identities):
    with pytest.raises(HTTPException) as err:
        access.enforce_source_read_access(["sales.orders"], token="tok-owner")
    assert err.value.status_code == 400


def test_generate_fails_closed_when_the_group_names_no_tables(wf2, monkeypatch):
    empty = {
        "id": 3,
        "group_id": "g1",
        "example_sql": "",
        "member_pattern_ids": [],
        "source_tables": [],
        "join_features": [],
    }
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: dict(empty) if "metric_view_candidates" in sql else None,
    )
    resp = wf2.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert resp.json()["detail"]["tables"] == []


def test_two_part_table_in_mined_sql_fails_closed_without_defaults(wf2, monkeypatch):
    group = dict(GROUP_ROW, example_sql="SELECT region FROM orders", source_tables=[])
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: dict(group) if "metric_view_candidates" in sql else None,
    )
    resp = wf2.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert "not fully qualified" in resp.json()["detail"]["message"]


def test_unparseable_mined_sql_fails_closed(wf2, monkeypatch):
    group = dict(GROUP_ROW, example_sql="SELECT FROM WHERE (((", source_tables=["main.sales.orders"])
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: dict(group) if "metric_view_candidates" in sql else None,
    )
    resp = wf2.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403


def test_j_table_features_are_part_of_the_gate(wf2, monkeypatch):
    group = dict(GROUP_ROW, source_tables=[], join_features=["J:table(main.hr.secret)"])
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: dict(group) if "metric_view_candidates" in sql else None,
    )
    resp = wf2.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert resp.json()["detail"]["tables"] == ["main.hr.secret"]


def test_short_names_resolve_with_the_discovery_defaults(monkeypatch):
    group = dict(GROUP_ROW, example_sql="SELECT * FROM orders", source_tables=["orders"])
    monkeypatch.setattr(
        workflow_module,
        "fetch_one",
        lambda sql, params=None: dict(group) if "metric_view_candidates" in sql else None,
    )
    monkeypatch.setattr(
        workflow_module,
        "fetch_all",
        lambda sql, params=None: (
            [{"key": "default_catalog", "value": "main"}, {"key": "default_schema", "value": "sales"}]
            if "discovery_config" in sql
            else []
        ),
    )
    assert workflow_module._generation_source_tables("g1", None) == ["main.sales.orders"]


def test_cte_names_are_not_treated_as_tables():
    assert tables_in_sql("WITH c AS (SELECT 1 AS x) SELECT * FROM c JOIN main.sales.orders o ON 1 = 1") == [
        "main.sales.orders"
    ]


def test_table_functions_fail_closed():
    with pytest.raises(DDLRejected):
        tables_in_sql("SELECT * FROM range(10)")


# --- 3. Expression and source rules (pure) ----------------------------------------------------


@pytest.mark.parametrize(
    "expr",
    [
        "SUM(amount)",
        "region",
        "CASE WHEN amount > 10 THEN 'big' ELSE 'small' END",
        "COUNT(DISTINCT customer_id)",
    ],
)
def test_plain_scalar_expressions_are_allowed(expr):
    check_expression(expr)


@pytest.mark.parametrize(
    "expr",
    [
        "(SELECT max(x) FROM main.hr.secret)",
        "x IN (SELECT y FROM main.hr.secret)",
        "SELECT 1",
        "a; DROP TABLE main.sales.orders",
    ],
)
def test_subqueries_selects_and_statements_are_rejected(expr):
    with pytest.raises(DDLRejected):
        check_expression(expr)


def test_doc_tables_walk_nested_joins_and_reject_sql_sources():
    doc = {
        "source": "main.sales.orders",
        "joins": [
            {
                "name": "customers",
                "source": "main.sales.customers",
                "joins": [{"name": "regions", "source": "main.sales.regions", "on": "1 = 1"}],
            }
        ],
        "dimensions": [{"name": "region", "expr": "region"}],
        "measures": [{"name": "total", "expr": "SUM(amount)"}],
        "filter": "region = 'EU'",
    }
    assert metric_view_doc_tables(doc) == ["main.sales.orders", "main.sales.customers", "main.sales.regions"]
    with pytest.raises(DDLRejected):
        metric_view_doc_tables({"source": "SELECT * FROM main.hr.secret"})


def test_resolve_table_name_is_strict_without_defaults():
    with pytest.raises(DDLRejected):
        resolve_table_name("sales.orders")
    assert resolve_table_name("sales.orders", default_catalog="main") == "main.sales.orders"


# --- 4. Literal escaping -----------------------------------------------------------------


def test_string_literals_escape_backslashes_and_quotes():
    from app.backend.routes import cost as cost_module

    assert cost_module._sql_literal("a\\'b") == "a\\\\''b"
    assert quote_string_literal("x\\") == "'x\\\\'"
    assert quote_string_literal("it's") == "'it''s'"


def test_publish_tags_use_escaped_literals(monkeypatch):
    sent = []

    class Exec:
        def execute(self, sql, **kwargs):
            sent.append(sql)

    workflow_module._publish_uc_tags(
        Exec(),
        "main.metric_views.sales_mv",
        {"owner": "a\\'b"},
        "desc \\ it's",
    )
    assert any(quote_string_literal("desc \\ it's") in s for s in sent)
    assert any(quote_string_literal("a\\'b") in s for s in sent)


# --- 5. Consumer GRANT detail and caller-token cancellation -------------------------


def test_consumer_grant_error_text_is_for_admins_only(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: "reader@example.com")
    monkeypatch.setattr(workflow_module, "_insert_mv_generation_diagnostic", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)

    class Refusing:
        def execute(self, sql, **kwargs):
            raise RuntimeError("PERMISSION_DENIED internal-detail-xyz")

    mv = {
        "id": 7,
        "mv_name": "main.metric_views.sales_mv",
        "generation_type": "METRIC_VIEW",
        "group_id": None,
        "candidate_id": None,
    }
    admin = workflow_module._grant_consumer_access(
        Refusing(), mv, creator="owner@example.com", include_error_detail=True
    )
    user = workflow_module._grant_consumer_access(
        Refusing(), mv, creator="owner@example.com", include_error_detail=False
    )
    assert "internal-detail-xyz" in admin["failed"][0]["error"]
    assert all("internal-detail-xyz" not in f["error"] for f in user["failed"])
    # Non-admins see only their own principal (the creator); other principals stay with admins.
    assert [f["principal"] for f in user["failed"]] == ["owner@example.com"]
    assert {f["principal"] for f in admin["failed"]} == {"owner@example.com", "reader@example.com"}


def test_caller_executor_stops_after_the_client_disconnects():
    calls, cancels = [], []

    class Inner:
        def execute(self, sql, on_poll=None, **kwargs):
            calls.append(sql)
            return {}

        def _cancel(self, statement_id):
            cancels.append(statement_id)

    event = threading.Event()
    executor = workflow_module._CallerExecutor(Inner(), event)
    executor.execute("SELECT 1")
    event.set()
    with pytest.raises(workflow_module.CallerCancelled):
        executor.execute("SELECT 2")
    with pytest.raises(workflow_module.CallerCancelled):
        executor.execute_fetchall("SELECT 3")
    assert calls == ["SELECT 1"]


def test_caller_executor_cancels_an_in_flight_statement_on_disconnect():
    cancels = []
    event = threading.Event()

    class Inner:
        def execute(self, sql, on_poll=None, **kwargs):
            event.set()  # the client disconnects while the statement is still being polled
            on_poll("stmt-1", "RUNNING", 1.0)
            return {}

        def _cancel(self, statement_id):
            cancels.append(statement_id)

    executor = workflow_module._CallerExecutor(Inner(), event)
    with pytest.raises(workflow_module.CallerCancelled):
        executor.execute("SELECT 1")
    assert cancels == ["stmt-1"]


# --- 6. Recursive redaction and identity views -------------------------------------


def test_redaction_is_recursive_and_drops_infrastructure_keys():
    payload = {
        "example_sql": "SELECT * FROM main.sales.orders WHERE region = 'EU' AND amount > 1500",
        "technical": {
            "workspace_host": "https://adb-1.example",
            "warehouse_id": "wh-123",
            "statement_preview": "SELECT 'secret'",
            "error_message": "cannot cast 'EU'",
            "nested": {
                "statement_api_response_text": "raw body",
                "example_sql_preview": "SELECT 'EU'",
                "keep": "visible",
            },
            "items": [{"statement_preview": "x", "ok": 1}],
        },
        "diagnostics": {"technical": {"warehouse_id": "wh-9", "failed": [{"principal": "p", "error": "e 'EU'"}]}},
    }
    out = redact_payload(payload)
    text = json.dumps(out)
    for leaked in ("adb-1.example", "wh-123", "wh-9", "secret", "raw body", "cannot cast", "'EU'"):
        assert leaked not in text
    assert out["technical"]["nested"]["keep"] == "visible"
    assert "?" in out["example_sql"]
    assert out["technical"]["items"][0] == {"ok": 1}


def test_error_message_outside_technical_blocks_is_kept():
    out = redact_payload({"error_message": "plain owner-visible error", "technical": {"error_message": "x"}})
    assert out["error_message"] == "plain owner-visible error"
    assert "error_message" not in out["technical"]


def test_identity_view_blanks_other_users_and_flags_ownership():
    identities = frozenset({"owner@example.com"})
    row = {"created_by": "Owner@example.com"}
    assert identity_view(row, "created_by", is_admin=False, identities=identities) == {
        "created_by": None,
        "is_owner": True,
    }
    assert identity_view(row, "created_by", is_admin=True, identities=identities)["created_by"] == "Owner@example.com"
    assert (
        identity_view({"created_by": "x@y"}, "created_by", is_admin=False, identities=identities)["is_owner"] is False
    )


def test_for_caller_masks_generate_snapshot_for_non_admins(identities):
    payload = {"example_sql_snapshot": "SELECT * FROM t WHERE region = 'EU'", "ddl": "keep-me"}
    other = workflow_module._for_caller(make_request("tok-other"), payload)
    admin = workflow_module._for_caller(make_request("tok-admin"), payload)
    assert "'EU'" not in other["example_sql_snapshot"]
    assert admin["example_sql_snapshot"] == payload["example_sql_snapshot"]
    assert other["ddl"] == "keep-me"


def test_mask_sql_still_masks_literals():
    assert "'EU'" not in mask_sql("SELECT region FROM main.sales.orders WHERE region = 'EU'")


def test_restrict_fields_blanks_only_when_not_allowed():
    row = {"metric_view_yaml": "version: 1.1", "name": "g"}
    assert restrict_fields(row, ("metric_view_yaml",), allowed=False)["metric_view_yaml"] is None
    assert restrict_fields(row, ("metric_view_yaml",), allowed=True)["metric_view_yaml"] == "version: 1.1"


def test_dashboard_activity_hides_other_users_emails(monkeypatch, identities):
    from app.backend.routes import dashboard as dashboard_module

    activity = [
        {
            "event_type": "MV_CREATED",
            "entity_type": "mv_status",
            "entity_id": 7,
            "message": "x",
            "user_email": "owner@example.com",
            "created_at": None,
        }
    ]
    monkeypatch.setattr(
        dashboard_module,
        "fetch_val",
        lambda sql, *a, **k: None if "MAX(" in sql else 0,
    )
    monkeypatch.setattr(dashboard_module, "fetch_one", lambda *a, **k: {})
    monkeypatch.setattr(
        dashboard_module,
        "fetch_all",
        lambda sql, params=None: [dict(r) for r in activity] if "activity_log" in sql else [],
    )
    other = run_handler(dashboard_module.get_dashboard(make_request("tok-other")))
    assert other.activity[0]["user_email"] is None
    assert other.activity[0]["is_owner"] is False
    owner = run_handler(dashboard_module.get_dashboard(make_request("tok-owner")))
    assert owner.activity[0]["is_owner"] is True
    admin = run_handler(dashboard_module.get_dashboard(make_request("tok-admin")))
    assert admin.activity[0]["user_email"] == "owner@example.com"


def test_pipeline_runs_hide_who_triggered_them(monkeypatch, identities):
    from app.backend.routes import pipeline as pipeline_module

    rows = [
        {
            "id": 1,
            "run_id": "r1",
            "started_at": None,
            "completed_at": None,
            "status": "COMPLETED",
            "queries_analyzed": 1,
            "patterns_found": 1,
            "trie_nodes": 1,
            "elapsed_sec": 1.0,
            "triggered_by": "admin@example.com",
            "databricks_run_id": None,
        }
    ]
    monkeypatch.setattr(pipeline_module, "fetch_all", lambda sql, params=None: [dict(r) for r in rows])
    other = run_handler(pipeline_module.list_pipeline_runs(make_request("tok-other")))
    assert other["runs"][0]["triggered_by"] is None
    admin = run_handler(pipeline_module.list_pipeline_runs(make_request("tok-admin")))
    assert admin["runs"][0]["triggered_by"] == "admin@example.com"


def test_mv_list_hides_creators_and_ddl_from_non_owners(monkeypatch, identities):
    from app.backend.routes import management as management_module

    row = {
        "id": 7,
        "candidate_id": None,
        "group_id": None,
        "mv_name": "main.metric_views.sales_mv",
        "status": "FINALIZED",
        "ddl": "CREATE OR REPLACE VIEW ...",
        "generation_type": "METRIC_VIEW",
        "created_by": "owner@example.com",
        "created_at": None,
    }
    monkeypatch.setattr(management_module, "fetch_val", lambda *a, **k: 1)
    monkeypatch.setattr(management_module, "fetch_all", lambda *a, **k: [dict(row)])
    app = FastAPI()
    app.include_router(management_module.router)
    client = TestClient(app)

    other = client.get("/mv/list", headers=auth_headers("tok-other")).json()["items"][0]
    assert other["created_by"] is None and other["is_owner"] is False and other["ddl"] == ""
    owner = client.get("/mv/list", headers=auth_headers("tok-owner")).json()["items"][0]
    assert owner["is_owner"] is True and owner["ddl"] == row["ddl"]
    admin = client.get("/mv/list", headers=auth_headers("tok-admin")).json()["items"][0]
    assert admin["created_by"] == "owner@example.com"


def test_mv_diagnostics_hide_identity_and_infrastructure_from_non_admins(monkeypatch, identities):
    rows = [
        {
            "id": 1,
            "group_id": "g1",
            "created_by": "owner@example.com",
            "failure_code": "DDL_OR_PROBE_FAILED",
            "user_summary": "Warehouse rejected the DDL.",
            "technical": {
                "workspace_host": "https://adb-1.example",
                "warehouse_id": "wh-123",
                "statement_api_response_text": "raw warehouse body",
                "error_message": "bad 'EU'",
            },
            "example_sql_snapshot": "SELECT * FROM t WHERE a = 'EU'",
        }
    ]
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [deepcopy(r) for r in rows])
    app = FastAPI()
    app.include_router(workflow_module.router)
    client = TestClient(app)

    other = client.get("/mv/diagnostics", params={"group_id": "g1"}, headers=auth_headers("tok-other")).json()
    item = other["diagnostics"][0]
    assert item["created_by"] is None
    assert item["user_summary"] == "Warehouse rejected the DDL."
    text = json.dumps(item)
    for leaked in ("adb-1.example", "wh-123", "raw warehouse body", "bad 'EU'", "'EU'"):
        assert leaked not in text

    admin = client.get("/mv/diagnostics", params={"group_id": "g1"}, headers=auth_headers("tok-admin")).json()
    assert admin["diagnostics"][0]["created_by"] == "owner@example.com"
    assert admin["diagnostics"][0]["technical"]["workspace_host"] == "https://adb-1.example"


def test_group_regeneration_by_another_user_is_refused(wf2):
    resp = wf2.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-other"))
    assert resp.status_code == 403
    assert "last generated by another user" in resp.json()["detail"]


def test_finalized_ddl_edit_is_admin_only_and_resets_validation(wf2):
    wf2.rec.mv = dict(MV_ROW, status="FINALIZED")
    body = {"ddl": _ddl()}
    assert wf2.put("/mv/7/ddl", json=body, headers=auth_headers("tok-owner")).status_code == 409
    assert wf2.rec.sql == []
    resp = wf2.put("/mv/7/ddl", json=body, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200
    stored = " ".join(sql for sql, _ in wf2.rec.sql)
    assert "PREVIEWING" in stored and "validation_status = NULL" in stored


# --- 7. Compute listings, refresh cooldown and throttles ---------------------------


def test_node_types_and_clusters_are_admin_only(monkeypatch, identities):
    from app.backend.routes import pipeline as pipeline_module

    monkeypatch.setattr(pipeline_module, "list_node_types", lambda user_token=None: {"node_types": []})
    monkeypatch.setattr(pipeline_module, "list_clusters", lambda user_token=None: {"clusters": []})
    app = FastAPI()
    app.include_router(pipeline_module.router)
    client = TestClient(app)
    assert client.get("/pipeline/node-types", headers=auth_headers("tok-other")).status_code == 403
    assert client.get("/pipeline/clusters", headers=auth_headers("tok-other")).status_code == 403
    assert client.get("/pipeline/node-types", headers=auth_headers("tok-admin")).status_code == 200
    assert client.get("/pipeline/clusters", headers=auth_headers("tok-admin")).status_code == 200


def test_adoption_refresh_is_cooled_down_for_ten_minutes(monkeypatch, identities):
    from app.backend.routes import adoption as adoption_module

    recent = (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat()
    monkeypatch.setattr(adoption_module, "resolve_adoption_job_id", lambda: 22)
    monkeypatch.setattr(
        adoption_module,
        "_config_value",
        lambda key: recent if key == adoption_module.LAST_TRIGGER_KEY else None,
    )
    app = FastAPI()
    app.include_router(adoption_module.router)
    resp = TestClient(app).post("/adoption/refresh", headers=auth_headers("tok-other"))
    assert resp.status_code == 429
    assert 0 < int(resp.headers["Retry-After"]) <= 600


def test_adoption_cooldown_helper_bounds():
    from app.backend.routes import adoption as adoption_module

    old = (datetime.now(timezone.utc) - timedelta(minutes=11)).isoformat()
    assert adoption_module._cooldown_remaining_sec(old) == 0
    assert adoption_module._cooldown_remaining_sec(None) == 0
    assert adoption_module._cooldown_remaining_sec("not a timestamp") == 0


def _stale_document(started_minutes_ago: float) -> dict:
    started = (datetime.now(timezone.utc) - timedelta(minutes=started_minutes_ago)).isoformat()
    return {
        "payload": {"summary": {"total_mvs": 1}, "details": []},
        "meta": {
            "has_data": True,
            "stale": True,
            "refreshing": False,
            "refresh_status": "FAILED",
            "refresh_started_at": started,
            "refresh_finished_at": None,
            "cached_at": None,
            "last_error": "boom",
        },
    }


def test_non_admin_cannot_enqueue_an_impact_rebuild_twice_within_the_ttl(monkeypatch, identities):
    from app.backend.routes import impact as impact_module

    queued = []
    monkeypatch.setattr(impact_module, "queue_cached_refresh", lambda *a, **k: queued.append(1) or True)
    from copy import deepcopy as _dc

    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: _dc(_stale_document(1)))
    from fastapi import BackgroundTasks

    run_handler(impact_module.get_mv_impact(BackgroundTasks(), make_request("tok-other")))
    assert queued == []
    run_handler(impact_module.get_mv_impact(BackgroundTasks(), make_request("tok-admin")))
    assert queued == [1]


def test_non_admin_may_enqueue_again_after_the_ttl(monkeypatch, identities):
    from fastapi import BackgroundTasks

    from app.backend.routes import impact as impact_module

    queued = []
    monkeypatch.setattr(impact_module, "queue_cached_refresh", lambda *a, **k: queued.append(1) or True)
    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: _stale_document(60))
    run_handler(impact_module.get_mv_impact(BackgroundTasks(), make_request("tok-other")))
    assert queued == [1]


def test_only_admins_can_force_an_impact_rebuild(monkeypatch, identities):
    from fastapi import BackgroundTasks

    from app.backend.routes import impact as impact_module

    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: _stale_document(1))
    monkeypatch.setattr(impact_module, "queue_cached_refresh", lambda *a, **k: True)
    with pytest.raises(HTTPException) as err:
        run_handler(impact_module.get_mv_impact(BackgroundTasks(), make_request("tok-other"), force=True))
    assert err.value.status_code == 403


def test_cost_overview_throttle_for_non_admins(monkeypatch, identities):
    from fastapi import BackgroundTasks

    from app.backend.routes import cost as cost_module

    queued = []
    monkeypatch.setattr(cost_module, "queue_cached_refresh", lambda *a, **k: queued.append(1) or True)
    monkeypatch.setattr(cost_module, "_get_cost_overview_document", lambda days: _stale_document(1))
    monkeypatch.setattr(cost_module, "_cost_response", lambda document: {"ok": True})
    run_handler(cost_module.get_cost_overview(BackgroundTasks(), make_request("tok-other"), days=30))
    assert queued == []
    run_handler(cost_module.get_cost_overview(BackgroundTasks(), make_request("tok-admin"), days=30))
    assert queued == [1]


def test_health_does_not_return_database_error_text(monkeypatch):
    import sys
    from pathlib import Path

    app_dir = str(Path(__file__).resolve().parents[2] / "app")
    if app_dir not in sys.path:
        sys.path.insert(0, app_dir)
    main_module = importlib.import_module("main")
    import backend.db as backend_db

    def boom():
        raise RuntimeError("connect failed for host ep-secret-host.database.example")

    monkeypatch.setattr(backend_db, "validate_lakebase_config", boom)
    monkeypatch.setattr(main_module.app.state, "schema_bootstrap_error", None, raising=False)
    monkeypatch.setattr(main_module.app.state, "db_config_error", None, raising=False)
    result = run_handler(main_module.health())
    assert result["db"] == "unavailable"
    assert result["db_error"] == "database probe failed (see app logs)"
    assert "ep-secret-host" not in json.dumps(result)


# --- 8. Settings: identifiers and identity visibility ------------------------------


class _FakeJobs:
    def update(self, **kwargs):
        return None


class _FakeWorkspace:
    def __init__(self, *a, **k):
        self.jobs = _FakeJobs()


@pytest.fixture
def config_client(monkeypatch, identities):
    from app.backend.routes import settings as settings_module

    state = {"rows": []}
    monkeypatch.setattr(settings_module, "execute", lambda *a, **k: state["rows"].append(a))
    monkeypatch.setattr(
        settings_module,
        "fetch_all",
        lambda sql, params=None: [
            {"key": "output_catalog", "value": "main", "updated_by": "admin@example.com", "updated_at": None}
        ],
    )
    monkeypatch.setattr(settings_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", _FakeWorkspace)
    app = FastAPI()
    app.include_router(settings_module.router)
    client = TestClient(app)
    client.state = state
    return client


@pytest.mark.parametrize("bad", ["main.evil", "main`x", "a b", "x'); DROP", "a\\b", "a" * 256])
def test_identifier_config_values_are_validated(config_client, bad):
    body = {"items": [{"key": "output_catalog", "value": bad}]}
    resp = config_client.put("/config", json=body, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert config_client.state["rows"] == []


def test_identifier_config_values_accept_plain_names_and_empty(config_client):
    for value in ("main", "sales_catalog_1", ""):
        body = {"items": [{"key": "staging_schema", "value": value}]}
        resp = config_client.put("/config", json=body, headers=auth_headers("tok-admin"))
        assert resp.status_code == 200, value


def test_config_updated_by_is_shown_to_admins_only(config_client):
    other = config_client.get("/config", headers=auth_headers("tok-other")).json()
    assert other["items"][0]["updated_by"] is None
    admin = config_client.get("/config", headers=auth_headers("tok-admin")).json()
    assert admin["items"][0]["updated_by"] == "admin@example.com"


def test_identifier_key_list_covers_every_catalog_schema_and_table_setting():
    from app.backend.routes import settings as settings_module

    for key in (
        "output_catalog",
        "output_schema",
        "staging_catalog",
        "staging_schema",
        "staging_table_filtered",
        "staging_table_parsed",
        "default_catalog",
        "default_schema",
        "skip_catalog",
        "skip_schema",
    ):
        assert key in settings_module.IDENTIFIER_CONFIG_KEYS
