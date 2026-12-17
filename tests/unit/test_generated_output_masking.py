"""Security checks for generated output and routes.

Literal values from mined SQL never reach a non-admin: generated YAML, DDL and field maps are masked
expression by expression, and an owner's edit is applied to the stored statement (only agent metadata and
removals are taken from the submitted body). Also covered: the function-allowlist refusal text, rollback
of finalized views, the cost overview period, body caps, config validation before the first write, the
worker clamp, LLM label and name filtering, the probe SQL check, statement events for validation traffic,
the naming reservation, the adoption summary reasons and the generic pipeline run errors.
"""

import json
from copy import deepcopy

import pytest
import yaml
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import app.backend.group_naming as naming
import app.backend.routes.cost as cost_module
import app.backend.routes.management as management_module
import app.backend.routes.pipeline as pipeline_module
import app.backend.routes.workflow as workflow_module
from app.backend.models import PipelineRunRequest
from app.backend.redact import mask_field_map, mask_metric_view_ddl, mask_metric_view_doc, redact_payload
from src import metric_view_generator as mvg
from src.ddl_guard import (
    DDLFunctionRejected,
    DDLRejected,
    owner_edit_document,
    parse_metric_view_ddl,
    render_metric_view_ddl,
)
from src.sql_masking import literal_tokens, mask_sql, mask_text_literals
from tests.unit.identity_helpers import auth_headers, make_request
from tests.unit.test_identity_authorization import MV_ROW, Rec

LITERAL = "CUST_ACME_77"
DDL_HEAD = "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$"


def _literal_doc() -> dict:
    return {
        "version": 1.1,
        "source": "main.sales.orders",
        "filter": f"region <> '{LITERAL}'",
        "dimensions": [
            {
                "name": "status_label",
                "expr": f"CASE WHEN status = '{LITERAL}' THEN 'Acme' ELSE 'Other' END",
                "display_name": "Status",
            }
        ],
        "measures": [
            {
                "name": "total",
                "expr": f"SUM(CASE WHEN status = '{LITERAL}' THEN amount END)",
                "display_name": "Total",
            }
        ],
    }


def _ddl(doc: dict) -> str:
    return f"{DDL_HEAD}\n{yaml.safe_dump(doc, sort_keys=False)}$$"


def _literal_field_map() -> dict:
    return {
        "G:dim(status_label)": {
            "kind": "dimension",
            "name": "status_label",
            "expr": f"CASE WHEN status = '{LITERAL}' THEN 'Acme' ELSE 'Other' END",
        },
    }


def _last_stored_ddl(client) -> str:
    updates = [params for sql, params in client.rec.sql if "SET ddl = %s" in sql]
    assert updates, "the DDL was not stored"
    return updates[-1][0]


# --- fixtures ---------------------------------------------------------------------------------


@pytest.fixture
def wf(monkeypatch, identities):
    """The workflow routes over an in-memory Lakebase and a fake warehouse. ``client.sql_log`` lists SP statements."""
    rec = Rec(deepcopy(MV_ROW))
    sql_log: list = []

    class _Exec:
        def __init__(self, host, warehouse, token):
            self.token = token

        def execute(self, sql, **kwargs):
            sql_log.append(sql)
            return {"statement_id": "s1", "result": {"data_array": []}, "status": {"state": "SUCCEEDED"}}

    monkeypatch.setattr(workflow_module, "fetch_one", rec.fetch_one)
    monkeypatch.setattr(workflow_module, "fetch_all", rec.fetch_all)
    monkeypatch.setattr(workflow_module, "execute", rec.execute)
    monkeypatch.setattr(workflow_module, "insert_with_generated_id", rec.insert)
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "sp-token")
    monkeypatch.setattr(workflow_module, "get_workspace_host", lambda: "https://host")
    monkeypatch.setattr(workflow_module, "get_warehouse_id", lambda: "wh")
    monkeypatch.setattr(workflow_module, "_catalog_columns_for_mv", lambda mv: None)
    monkeypatch.setattr(workflow_module, "_output_catalog_schema", lambda: ("main", "metric_views"))
    monkeypatch.setattr(workflow_module, "_planner_config", lambda: {})
    monkeypatch.setattr(workflow_module, "enforce_source_read_access", lambda tables, token, **kwargs: list(tables))
    monkeypatch.setattr(workflow_module, "_verify_edited_binding", lambda executor, doc: None)
    monkeypatch.setattr("src.sql_executor.SQLExecutor", _Exec)

    app = FastAPI()
    app.include_router(workflow_module.router)
    client = TestClient(app)
    client.rec = rec
    client.sql_log = sql_log
    return client


# --- masking of generated YAML, DDL and field maps ----------------------------------------


def test_mask_metric_view_ddl_masks_every_expression_and_stays_valid(monkeypatch):
    doc = _literal_doc()
    doc["joins"] = [
        {"name": "r", "source": "main.sales.regions", "on": f"source.code = r.code AND r.tag = '{LITERAL}'"}
    ]
    doc["dimensions"].append({"name": "window_dim", "expr": "region"})
    doc["measures"][0]["window"] = [{"order": "region", "range": "trailing 7 day"}]
    ddl = _ddl(doc)

    masked = mask_metric_view_ddl(ddl)

    assert LITERAL not in masked and "'Acme'" not in masked and "trailing 7 day" not in masked
    assert masked.startswith(DDL_HEAD + "\n")
    parsed = parse_metric_view_ddl(masked)  # still a strict, parseable metric view
    assert parsed.doc["source"] == "main.sales.orders"
    assert parsed.doc["dimensions"][0]["display_name"] == "Status"
    assert "?" in parsed.doc["dimensions"][0]["expr"]
    assert "?" in parsed.doc["joins"][0]["on"]
    assert "?" in parsed.doc["filter"]


def test_mask_metric_view_ddl_falls_back_to_the_regex_mask_for_text_that_is_not_a_view():
    masked = mask_metric_view_ddl(f"SELECT 'Acme' FROM t WHERE x = '{LITERAL}'")
    assert LITERAL not in masked and "Acme" not in masked


def test_mask_field_map_masks_expressions_and_token_keys_and_keeps_json_text():
    fm = _literal_field_map()
    masked = mask_field_map(fm)
    assert LITERAL not in json.dumps(masked)
    assert masked["G:dim(status_label)"]["name"] == "status_label"
    assert masked["G:dim(status_label)"]["kind"] == "dimension"

    as_text = mask_field_map(json.dumps(fm))
    assert isinstance(as_text, str) and LITERAL not in as_text


def test_redact_payload_masks_ddl_approved_ddl_and_field_map_at_any_depth():
    ddl = _ddl(_literal_doc())
    payload = {
        "mv": {"ddl": ddl, "approved_ddl": ddl, "field_map": _literal_field_map()},
        "items": [{"yaml": ddl, "create_sql": ddl}],
    }
    out = redact_payload(payload)
    assert LITERAL not in json.dumps(out)
    assert out["mv"]["ddl"].startswith(DDL_HEAD)


def test_mask_sql_masks_hex_and_binary_literals_on_both_paths():
    parsed_path = mask_sql("SELECT X'48656C6C6F' AS b, 0xABCDEF AS h FROM main.t WHERE x = X'FF'")
    regex_path = mask_text_literals("SELECT X'48656C6C6F', 0xABCDEF FROM ((( WHERE x = X'FF'")
    for masked in (parsed_path, regex_path):
        assert "48656C6C6F" not in masked and "ABCDEF" not in masked and "FF'" not in masked
    tokens = literal_tokens("SELECT 0xABCDEF, X'48656C6C6F'")
    assert {"0xABCDEF", "ABCDEF", "X'48656C6C6F'", "48656C6C6F"} <= tokens


def test_regex_fallback_masks_double_quoted_strings_and_keeps_quote_pairs():
    sql = "SELECT \"Acme Corp\" FROM ((( WHERE x = 'a\"b' AND y = \"O'Brien\""
    for masked in (mask_sql(sql), mask_text_literals(sql)):
        assert "Acme" not in masked and "Corp" not in masked
        assert "Brien" not in masked and "a\"b" not in masked
    assert {"Acme Corp", "O'Brien"} <= literal_tokens(sql)


def test_owner_edit_document_pins_expressions_and_applies_only_metadata():
    stored = _literal_doc()
    submitted = mask_metric_view_doc(stored)
    submitted["measures"][0]["display_name"] = "Revenue"
    submitted["comment"] = "Orders view"
    merged, reasons = owner_edit_document(stored, submitted)
    assert reasons == []
    assert merged["measures"][0]["expr"] == stored["measures"][0]["expr"]
    assert merged["filter"] == stored["filter"]
    assert merged["measures"][0]["display_name"] == "Revenue"
    assert merged["comment"] == "Orders view"


def test_owner_edit_document_removes_unreferenced_fields_and_refuses_additions():
    stored = _literal_doc()
    removed = deepcopy(stored)
    removed["measures"] = []
    merged, reasons = owner_edit_document(stored, removed)
    assert reasons == [] and merged["measures"] == []

    added = deepcopy(stored)
    added["measures"].append({"name": "extra", "expr": "COUNT(*)"})
    _, reasons = owner_edit_document(stored, added)
    assert any("extra added" in reason for reason in reasons)


def test_render_metric_view_ddl_keeps_the_stored_head():
    stored = _ddl(_literal_doc())
    rendered = render_metric_view_ddl(stored, _literal_doc())
    assert rendered.startswith(DDL_HEAD + "\n")
    assert parse_metric_view_ddl(rendered).doc["measures"][0]["name"] == "total"


def test_owner_metadata_edit_on_masked_yaml_keeps_literal_expressions_and_applies_display_name(wf):
    stored = _ddl(_literal_doc())
    wf.rec.mv = dict(MV_ROW, ddl=stored, approved_ddl=stored)
    masked_text = mask_metric_view_ddl(stored)
    edited = masked_text.replace("display_name: Total", "display_name: Revenue")
    assert edited != masked_text
    resp = wf.put("/mv/7/ddl", json={"ddl": edited}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    saved = _last_stored_ddl(wf)
    assert LITERAL in saved  # the stored expressions are the originals
    assert "display_name: Revenue" in saved
    assert parse_metric_view_ddl(saved).doc["measures"][0]["expr"] == _literal_doc()["measures"][0]["expr"]


def test_owner_expression_edit_is_ignored_and_the_stored_sql_is_kept(wf):
    stored = _ddl(_literal_doc())
    wf.rec.mv = dict(MV_ROW, ddl=stored, approved_ddl=stored)
    changed = _literal_doc()
    changed["measures"][0]["expr"] = "SUM(amount) * 2"
    changed["filter"] = "amount > 0"
    resp = wf.put("/mv/7/ddl", json={"ddl": _ddl(changed)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    saved = parse_metric_view_ddl(_last_stored_ddl(wf)).doc
    assert saved["measures"][0]["expr"] == _literal_doc()["measures"][0]["expr"]
    assert saved["filter"] == _literal_doc()["filter"]


def test_admin_expression_edit_is_stored_as_submitted(wf):
    stored = _ddl(_literal_doc())
    wf.rec.mv = dict(MV_ROW, ddl=stored, approved_ddl=stored)
    changed = _literal_doc()
    changed["measures"][0]["expr"] = "SUM(amount) * 2"
    resp = wf.put("/mv/7/ddl", json={"ddl": _ddl(changed)}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200, resp.text
    assert "SUM(amount) * 2" in _last_stored_ddl(wf)


def test_mv_detail_masks_ddl_and_field_map_for_owner_and_others_but_not_admin(monkeypatch, identities):
    stored = _ddl(_literal_doc())
    row = dict(
        MV_ROW,
        ddl=stored,
        approved_ddl=stored,
        field_map=json.dumps(_literal_field_map()),
        created_by="owner@example.com",
    )
    monkeypatch.setattr(
        management_module,
        "fetch_one",
        lambda sql, params=None: dict(row) if "mv_status WHERE id" in sql else None,
    )
    monkeypatch.setattr(management_module, "fetch_all", lambda sql, params=None: [])
    app = FastAPI()
    app.include_router(management_module.router)
    client = TestClient(app)

    owner = client.get("/mv/7", headers=auth_headers("tok-owner")).json()["mv"]
    assert LITERAL not in json.dumps(owner)
    assert owner["ddl"].startswith(DDL_HEAD)

    other = client.get("/mv/7", headers=auth_headers("tok-other")).json()["mv"]
    assert LITERAL not in json.dumps(other)
    assert other["ddl"] == ""

    admin = client.get("/mv/7", headers=auth_headers("tok-admin")).json()["mv"]
    assert LITERAL in admin["ddl"]
    assert LITERAL in json.dumps(admin["field_map"])


def test_mv_list_masks_ddl_for_the_owner(monkeypatch, identities):
    stored = _ddl(_literal_doc())
    row = dict(
        MV_ROW,
        ddl=stored,
        approved_ddl=stored,
        field_map=json.dumps(_literal_field_map()),
        created_by="owner@example.com",
        created_at=None,
    )
    monkeypatch.setattr(management_module, "fetch_val", lambda *a, **k: 1)
    monkeypatch.setattr(
        management_module,
        "fetch_all",
        lambda sql, params=None: [dict(row)] if "ROW_NUMBER" in sql else [],
    )
    app = FastAPI()
    app.include_router(management_module.router)
    listed = TestClient(app).get("/mv/list", headers=auth_headers("tok-owner")).json()
    assert LITERAL not in json.dumps(listed)


def test_generate_response_hides_literals_from_non_admins_and_keeps_them_for_admins(identities):
    ddl = _ddl(_literal_doc())
    response = {
        "mv_status_id": 1,
        "mv_name": "main.metric_views.sales_mv",
        "ddl": ddl,
        "description": "Orders by status",
        "downstream_notes": "1 expression-based dimension(s) excluded",
        "compile_probe_sql": f"SELECT '{LITERAL}' FROM main.sales.orders",
        "example_sql_snapshot": f"SELECT region FROM main.sales.orders WHERE status = '{LITERAL}'",
        "field_map": _literal_field_map(),
        "materialization_plan": {"eligible": False, "eligibility_reason": f"row {LITERAL} blocked"},
    }
    other = workflow_module._for_caller(make_request("tok-other"), deepcopy(response))
    assert LITERAL not in json.dumps(other, default=str)
    assert "compile_probe_sql" not in other
    admin = workflow_module._for_caller(make_request("tok-admin"), deepcopy(response))
    assert LITERAL in admin["ddl"]


def test_generate_endpoint_returns_no_literal_to_a_non_admin(wf, monkeypatch):
    """Runs the real generate path with the generator faked: the response carries the literal only to admins."""
    result = {
        "create_sql": _ddl(_literal_doc()),
        "yaml": "",
        "full_name": "main.metric_views.sales_mv",
        "field_map": _literal_field_map(),
        "uc_tags": {},
        "description": "Orders by status",
        "downstream_notes": "",
        "diagnostics": {},
        "skeleton": {},
        "source_tables": ["main.sales.orders"],
    }

    class _FakeGenerator:
        last_cardinality_warnings: list = []

        def __init__(self, *args, **kwargs):
            pass

        def generate(self, group, **kwargs):
            return dict(result)

    import src.metric_view_generator as generator_module

    monkeypatch.setattr(generator_module, "MetricViewGenerator", _FakeGenerator)
    monkeypatch.setattr(workflow_module, "get_serving_bearer_token", lambda: "serving-token")
    monkeypatch.setattr(
        workflow_module, "_free_view_name_and_ddl", lambda executor, name, ddl, own_row_id=None: (name, ddl)
    )
    monkeypatch.setattr(workflow_module, "_plan_materialization_for_generate", lambda **kwargs: {"eligible": False})
    wf.rec.mv = None  # no existing row for the group, so no owner check blocks the generate

    other = wf.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-other"))
    assert other.status_code == 200, other.text
    assert LITERAL not in other.text

    admin = wf.post("/mv/generate", json={"group_id": "g1"}, headers=auth_headers("tok-admin"))
    assert admin.status_code == 200, admin.text
    assert LITERAL in admin.json()["ddl"]


# --- function-allowlist refusal text ----------------------------------------------------


def test_function_refusal_text_is_generic_for_non_admins_and_named_for_admins(wf):
    doc = _literal_doc()
    doc["measures"][0]["expr"] = "my_udf(amount)"
    mv = dict(MV_ROW)
    with pytest.raises(HTTPException) as non_admin:
        workflow_module._check_create_ddl(mv, _ddl(doc), is_admin=False)
    assert non_admin.value.status_code == 400
    assert "my_udf" not in str(non_admin.value.detail)
    assert workflow_module.DDL_REFUSAL_GENERIC in str(non_admin.value.detail)

    with pytest.raises(HTTPException) as admin:
        workflow_module._check_create_ddl(mv, _ddl(doc), is_admin=True)
    assert "my_udf" in str(admin.value.detail)


def test_ddl_refusal_helper_keeps_other_refusals_as_they_are():
    plain = DDLRejected("DDL must end with the closing $$")
    assert workflow_module._ddl_refusal(plain, is_admin=False) == "DDL must end with the closing $$"
    named = DDLFunctionRejected("expr calls a function: my_udf", violations=["my_udf"])
    assert "my_udf" not in workflow_module._ddl_refusal(named, is_admin=False)
    assert workflow_module._ddl_refusal(named, is_admin=True) == "expr calls a function: my_udf"


# --- rollback, body caps, cost period, config validation and worker clamp ----------------------------------------------------------------------


def test_rollback_of_a_finalized_view_is_admin_only(wf):
    wf.rec.mv = dict(MV_ROW, status="FINALIZED")
    assert wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner")).status_code == 409
    assert wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-admin")).status_code == 200


@pytest.mark.parametrize(
    "method,path",
    [("post", "/mv/validate"), ("post", "/mv/finalize"), ("post", "/mv/rollback"), ("put", "/mv/7/schedule")],
)
def test_action_routes_refuse_oversized_bodies_before_parsing(wf, method, path):
    big = json.dumps({"mv_status_id": 7, "schedule": "every 6 hours", "pad": "a" * (17 * 1024)})
    resp = getattr(wf, method)(
        path, content=big, headers={**auth_headers("tok-owner"), "content-type": "application/json"}
    )
    assert resp.status_code == 413


def test_cost_overview_non_admins_get_the_default_period_only(monkeypatch, identities):
    monkeypatch.setattr(cost_module, "_get_cost_overview_document", lambda days: {"payload": {}, "meta": {}})
    monkeypatch.setattr(cost_module, "should_refresh_document", lambda document, force=False: False)
    monkeypatch.setattr(cost_module, "_cost_response", lambda document: {"meta": {}})
    app = FastAPI()
    app.include_router(cost_module.router)
    client = TestClient(app)
    assert client.get("/cost/overview?days=7", headers=auth_headers("tok-other")).status_code == 403
    assert client.get("/cost/overview", headers=auth_headers("tok-other")).status_code == 200
    assert client.get("/cost/overview?days=30", headers=auth_headers("tok-other")).status_code == 200
    assert client.get("/cost/overview?days=7", headers=auth_headers("tok-admin")).status_code == 200


def test_put_config_refuses_a_batch_with_one_bad_key_before_any_write(monkeypatch, settings_client):
    from app.backend.routes import settings as settings_module

    writes: list = []
    monkeypatch.setattr(settings_module, "execute", lambda sql, params=None: writes.append(sql))
    body = {
        "items": [
            {"key": "output_catalog", "value": "main"},
            {"key": "not_an_editable_key", "value": "x"},
        ]
    }
    resp = settings_client.put("/config", json=body, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert writes == []


def test_worker_count_from_the_request_is_clamped_to_the_same_bounds():
    cfg: dict = {}
    assert pipeline_module._effective_num_workers(cfg, PipelineRunRequest.model_construct(num_workers=1000)) == 256
    assert pipeline_module._effective_num_workers(cfg, PipelineRunRequest.model_construct(num_workers=0)) == 1
    assert pipeline_module._effective_num_workers(cfg, PipelineRunRequest.model_construct(num_workers=12)) == 12


# --- probe SQL is built from validated text only -----------------------------------------


def test_probe_sql_refuses_an_injected_join_condition_expression_or_source():
    base = {
        "source": "main.sales.orders",
        "dimensions": [{"name": "d", "expr": "region"}],
        "measures": [{"name": "m", "expr": "SUM(amount)"}],
    }
    assert mvg.build_compile_probe_sql(base).startswith("/* aumv:probe */ SELECT 1 FROM")

    join_injection = dict(base, joins=[{"name": "r", "source": "main.sales.regions", "on": "1=1); DROP TABLE x; --"}])
    assert mvg.build_compile_probe_sql(join_injection) is None

    expr_injection = dict(base, dimensions=[{"name": "d", "expr": "region); DROP TABLE x; --"}])
    assert mvg.build_compile_probe_sql(expr_injection) is None

    source_injection = dict(base, source="main.sales.orders; DROP TABLE x")
    assert mvg.build_compile_probe_sql(source_injection) is None


# --- LLM labels and names ---------------------------------------------------------


def _skeleton_with_literal() -> dict:
    return {
        "dimensions": [
            {
                "name": "status_label",
                "expr": f"CASE WHEN status = '{LITERAL}' THEN 'Acme' END",
            }
        ],
        "measures": [{"name": "total", "expr": "SUM(amount)"}],
    }


def test_label_merge_drops_labels_that_repeat_a_literal_from_the_view():
    llm = {
        "comment": f"Orders for {LITERAL}",
        "dimensions": [
            {
                "name": "status_label",
                "display_name": f"{LITERAL} status",
                "comment": "Status label",
                "synonyms": [f"{LITERAL} orders", "status"],
            }
        ],
        "measures": [{"name": "total", "display_name": "Total orders", "comment": "Total", "synonyms": ["sales"]}],
    }
    merged = mvg._merge_llm_labels(_skeleton_with_literal(), llm)
    assert "comment" not in merged
    dim = merged["dimensions"][0]
    assert "display_name" not in dim
    assert dim["comment"] == "Status label"
    assert dim["synonyms"] == ["status"]
    assert merged["measures"][0]["display_name"] == "Total orders"


def test_prompt_items_send_masked_expressions_only():
    items = mvg._prompt_items(_skeleton_with_literal()["dimensions"])
    assert LITERAL not in json.dumps(items)
    assert items[0]["name"] == "status_label"


def test_llm_metric_name_must_be_a_plain_identifier_that_repeats_no_literal():
    literals = literal_tokens(f"SELECT 1 WHERE x = '{LITERAL}'")
    assert mvg._llm_metric_name("sales_by_region", literals) == "sales_by_region"
    assert mvg._llm_metric_name(LITERAL, literals) is None
    assert mvg._llm_metric_name("bad name!", literals) is None
    assert mvg._llm_metric_name("1sales", literals) is None
    assert mvg._label_text(f"Orders of {LITERAL}", literals) is None


# --- statement events for validation traffic ---------------------------------------------


def test_caller_executor_records_every_statement_it_issues_including_describes_and_probes():
    from app.backend.routes.workflow import _CallerExecutor

    class _Inner:
        def execute(self, sql, **kwargs):
            return {"statement_id": f"id-{len(seen)}", "result": {"data_array": [["3"]]}}

    seen: list = []
    kinds: list = []

    def record(statement_id, kind):
        seen.append(statement_id)
        kinds.append(kind)

    ex = _CallerExecutor(_Inner(), None, on_statement=record)
    ex.execute("SELECT 1")
    ex.execute_fetchall("DESCRIBE EXTENDED main.metric_views.sales_mv")
    assert ex.get_table_version("main.sales.orders") == 3
    ex.execute("EXPLAIN EXTENDED SELECT 1")
    assert kinds == ["validation_query", "describe", "describe", "probe"]
    assert len(seen) == 4


def test_a_failed_statement_event_write_does_not_fail_the_validation_statement():
    from app.backend.routes.workflow import _CallerExecutor

    class _Inner:
        def execute(self, sql, **kwargs):
            return {"statement_id": "id-1", "result": {"data_array": []}}

    def broken(statement_id, kind):
        raise RuntimeError("lakebase unavailable")

    ex = _CallerExecutor(_Inner(), None, on_statement=broken)
    assert ex.execute("SELECT 1")["statement_id"] == "id-1"


def test_validation_records_its_statement_ids_against_the_view(wf, monkeypatch):
    import src.mv_query_rewriter as rewriter
    import src.validation_engine as ve

    recorded: list = []
    monkeypatch.setattr(
        workflow_module,
        "_record_mv_statement_event",
        lambda **kwargs: recorded.append(kwargs),
    )
    monkeypatch.setattr(rewriter, "rewrite_example", lambda *a, **k: {"outcome": "REWRITTEN", "sql": "SELECT 1"})

    def fake_equivalence(executor, original, rewritten, **kwargs):
        executor.execute(f"SELECT count(*) FROM {rewritten}")
        return {"outcome": "MATCH", "source_versions": {}, "baseline_row_count": 1, "mv_row_count": 1}

    monkeypatch.setattr(ve, "run_equivalence", fake_equivalence)
    monkeypatch.setattr(ve, "probe_materialization", lambda *a, **k: {"served_by": "base"})
    wf.rec.mv = dict(MV_ROW, group_id="g1")

    resp = wf.post("/mv/validate", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert recorded, "validation statements must be recorded"
    assert all(item["phase"] == "validation" and item["statement_id"] == "s1" for item in recorded)
    assert all(item["mv_status_id"] == 7 for item in recorded)


# --- Naming: one in-flight naming per group --------------------------------------------------


@pytest.fixture
def clean_naming_state():
    with naming._STATE_LOCK:
        naming._INFLIGHT.clear()
        naming._COOLDOWN_UNTIL.clear()
    yield
    with naming._STATE_LOCK:
        naming._INFLIGHT.clear()
        naming._COOLDOWN_UNTIL.clear()


class _Tasks:
    def __init__(self):
        self.queued = []

    def add_task(self, func, *args, **kwargs):
        self.queued.append((func, args, kwargs))


def test_repeated_reads_queue_at_most_one_naming_per_group(clean_naming_state):
    rows = [{"group_id": "g1", "naming_source": "fallback"}]
    tasks = _Tasks()
    assert naming.schedule_group_naming(tasks, rows, make_llm=lambda: None) == ["g1"]
    assert naming.schedule_group_naming(tasks, rows, make_llm=lambda: None) == []
    assert naming.schedule_group_naming(tasks, rows, make_llm=lambda: None) == []
    assert len(tasks.queued) == 1


def test_the_reservation_is_released_when_the_naming_task_finishes(clean_naming_state, monkeypatch):
    rows = [{"group_id": "g1", "naming_source": "fallback"}]
    tasks = _Tasks()
    naming.schedule_group_naming(tasks, rows, make_llm=lambda: None)
    func, args, kwargs = tasks.queued[0]
    monkeypatch.setattr(naming, "_claim", lambda ids: [])  # another worker holds the claim: nothing to do here
    assert func(*args, **kwargs) == 0
    assert "g1" not in naming._INFLIGHT
    assert naming.schedule_group_naming(tasks, rows, make_llm=lambda: None) == ["g1"]


def test_a_failed_queue_call_releases_the_reservation(clean_naming_state):
    rows = [{"group_id": "g1", "naming_source": "fallback"}]

    class _Broken:
        def add_task(self, *args, **kwargs):
            raise RuntimeError("no background runner")

    with pytest.raises(RuntimeError):
        naming.schedule_group_naming(_Broken(), rows, make_llm=lambda: None)
    assert "g1" not in naming._INFLIGHT


# --- Adoption summary reasons and pipeline run errors ----------------------------------------


def test_adoption_summary_reasons_are_generic_for_non_admins_only():
    summary = {
        "usage": {"reads": 3},
        "revalidation": {"outcome": "MISMATCH", "reason": "3 rows and 2 columns differ in orders"},
    }
    other = management_module._adoption_summary_for_response(summary, admin=False)
    assert "orders" not in json.dumps(other)
    assert other["revalidation"]["reason"] == "The operation failed. Ask an app admin for the details."
    admin = management_module._adoption_summary_for_response(summary, admin=True)
    assert admin["revalidation"]["reason"] == summary["revalidation"]["reason"]


def test_stored_pipeline_run_errors_are_generic_with_an_error_id():
    job_message = f"Task failed: SELECT * FROM orders WHERE status = '{LITERAL}' (error at row 12)"
    stored = pipeline_module._run_error_text("run-1", job_message, "Job TERMINATED with result FAILED")
    assert LITERAL not in stored and "row 12" not in stored
    assert stored.startswith(pipeline_module.RUN_FAILED_REASON)
    assert " (error_id " in stored

    fallback = pipeline_module._run_error_text("run-1", "", "Job TERMINATED with result FAILED")
    assert "Job TERMINATED" not in fallback and fallback.startswith(pipeline_module.RUN_FAILED_REASON)

    trigger = pipeline_module._trigger_error_text("run-1", RuntimeError(f"bad '{LITERAL}'"))
    assert LITERAL not in trigger and trigger.startswith(pipeline_module.TRIGGER_FAILED_REASON)
