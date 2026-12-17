"""Security checks: literal masking, view name ownership, LLM input, generic validation reasons, body caps and allowlists,
list limits, SQL quoting and escaping, CTE scoping, logging, grants and docs.

Route tests run through FastAPI's TestClient with the database and
warehouse seams patched, so no workspace is contacted. Pure helpers are tested directly.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
from collections import Counter
from copy import deepcopy
from pathlib import Path

import pytest
from fastapi import HTTPException

import app.backend.routes.management as management_module
import app.backend.routes.patterns as patterns_module
import app.backend.routes.workflow as workflow_module
from app.backend.auth import CallerContext
from app.backend.redact import mask_sql
from src.adoption import (
    is_single_read_query,
    merge_into_summary,
    migration_summary,
    reads_only_sources,
)
from src.ddl_guard import (
    DDLRejected,
    metric_view_doc_tables,
    parse_metric_view_ddl,
    tables_in_sql,
)
from src.failure_reasons import failure_reason
from src.group_naming import build_naming_prompt, parse_naming_response
from src.sql_masking import contains_literal, literal_tokens
from tests.unit.identity_helpers import auth_headers, make_request
from tests.unit.test_identity_authorization import MV_ROW, FakeExec

ROOT = Path(__file__).resolve().parents[2]
SECRET = "ACME-SECRET-42"
GOOD_DDL = (
    "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
    "version: 1.1\nsource: main.sales.orders\n$$"
)
BASE_DOC = {
    "version": 1.1,
    "source": "main.sales.orders",
    "dimensions": [{"name": "region", "expr": "region"}],
    "measures": [{"name": "total", "expr": "SUM(amount)"}],
}


def _ctx(admin: bool, *identities: str) -> CallerContext:
    return CallerContext(
        user_name=(identities[0] if identities else "nobody@example.com"),
        identities=frozenset(identities),
        groups=frozenset(),
        is_admin=admin,
    )


def _load_script(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --- legacy SQL in adoption summaries is literal-masked at source --------------------------


def _legacy_classified(raw_sql: str, rewritten: str | None = None) -> dict:
    return {
        "coverable": 1,
        "unknown": 0,
        "legacy_p50_ms": None,
        "legacy_p95_ms": None,
        "by_fingerprint": {
            "fp1": {
                "count": 3,
                "consumers": Counter({"job": 3}),
                "original_sql": raw_sql,
                "rewritten_sql": rewritten,
                "rewrite_reason": None,
            }
        },
    }


def test_migration_summary_stores_masked_legacy_sql_only():
    raw = f"SELECT region, amount FROM main.sales.orders WHERE acct = '{SECRET}' AND limit_n = 9001"
    rewritten = f"SELECT region, MEASURE(total) FROM main.metric_views.sales_mv WHERE acct = '{SECRET}'"
    out = migration_summary(0, _legacy_classified(raw, rewritten))
    entry = out["top_legacy"][0]
    assert SECRET not in json.dumps(out)
    assert "9001" not in json.dumps(out)
    assert entry["original_sql"] == mask_sql(raw)
    assert entry["rewritten_sql"] == mask_sql(rewritten)
    assert "?" in entry["original_sql"] or ":?" in entry["original_sql"]


def test_merge_into_summary_masks_raw_legacy_sql_from_any_writer():
    raw_migration = {
        "status": "measured",
        "top_legacy": [{"consumer": "job", "count": 1, "original_sql": f"SELECT '{SECRET}'", "rewritten_sql": None}],
    }
    stored = merge_into_summary(
        usage={},
        migration=raw_migration,
        materialization={},
        evidence_source=None,
        refreshed_at="t",
    )
    assert SECRET not in json.dumps(stored)
    assert stored["migration"]["top_legacy"][0]["original_sql"] == mask_sql(f"SELECT '{SECRET}'")


def test_old_rows_are_masked_for_non_admins_and_kept_for_admins():
    row = {
        "id": 7,
        "status": "FINALIZED",
        "mv_name": "main.metric_views.sales_mv",
        "created_by": "owner@example.com",
        "adoption_summary": {
            "migration": {"top_legacy": [{"original_sql": f"SELECT * FROM t WHERE a = '{SECRET}'"}]},
            "usage": {"reads_30d": 2, "user_keys": ["u1"]},
        },
    }
    other = management_module._mv_row_for_caller(deepcopy(row), _ctx(False, "tok-other@example.com"))
    assert SECRET not in json.dumps(other["adoption_summary"])
    assert "user_keys" not in other["adoption_summary"]["usage"]
    admin = management_module._mv_row_for_caller(deepcopy(row), _ctx(True, "admin@example.com"))
    assert SECRET in json.dumps(admin["adoption_summary"])


def test_refresh_notebook_stores_through_merge_and_gates_explain():
    source = (ROOT / "app/notebooks/refresh_mv_adoption.py").read_text()
    assert "merge_into_summary(" in source
    assert "is_single_read_query(text)" in source
    assert "reads_only_sources(example" in source


# --- view name ownership -------------------------------------------------------------------


class _UcExec:
    """Fake executor: ``exists`` answers the information_schema lookup; ``broken`` makes it fail."""

    def __init__(self, exists=False, broken=False):
        self.exists = exists
        self.broken = broken
        self.log = []

    def execute(self, sql, **kwargs):
        self.log.append(sql)
        if "information_schema.tables" in sql:
            if self.broken:
                raise RuntimeError("lookup refused: SECRET-lookup-text")
            data = [[1]] if self.exists else []
            return {"statement_id": "s", "result": {"data_array": data}}
        return {"statement_id": "s", "result": {"data_array": []}}


def test_create_refuses_when_another_live_row_has_the_name(wf):
    wf.rec.all_rows = {"COALESCE(status, '') <> 'REJECTED'": [{"id": 9, "status": "FINALIZED"}]}
    resp = wf.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 409
    assert "already uses the name" in resp.text
    assert not any(s.startswith("CREATE OR REPLACE") for s in FakeExec.log)


def test_owner_regeneration_under_an_admin_finalized_name_is_refused(monkeypatch):
    finalized = {"id": 9, "status": "FINALIZED"}
    regenerated = {"id": 12, "status": "PREVIEWING", "mv_name": "main.metric_views.sales_mv"}
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [finalized])
    with pytest.raises(HTTPException) as err:
        workflow_module._refuse_name_taken_for_create(_UcExec(exists=True), regenerated)
    assert err.value.status_code == 409


def test_create_refuses_an_object_this_row_did_not_create(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    row = {"id": 12, "status": "PREVIEWING", "mv_name": "main.metric_views.sales_mv"}
    with pytest.raises(HTTPException) as err:
        workflow_module._refuse_name_taken_for_create(_UcExec(exists=True), row)
    assert err.value.status_code == 409
    assert "not tracked by this metric view" in err.value.detail


def test_create_allows_the_object_this_row_created(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    row = {"id": 7, "status": "CREATED", "mv_name": "main.metric_views.sales_mv"}
    workflow_module._refuse_name_taken_for_create(_UcExec(exists=True), row)  # no exception


def test_edited_created_row_still_owns_its_object(monkeypatch):
    # A DDL edit moves a CREATED row to PREVIEWING; the activity log still records the creation.
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(workflow_module, "fetch_val", lambda sql, params=None: 1)
    row = {"id": 7, "status": "PREVIEWING", "mv_name": "main.metric_views.sales_mv"}
    workflow_module._refuse_name_taken_for_create(_UcExec(exists=True), row)  # no exception


def test_failed_name_lookup_refuses_the_create(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    row = {"id": 7, "status": "CREATED", "mv_name": "main.metric_views.sales_mv"}
    with pytest.raises(HTTPException) as err:
        workflow_module._refuse_name_taken_for_create(_UcExec(broken=True), row)
    assert err.value.status_code == 409
    assert "SECRET-lookup-text" not in err.value.detail
    assert "error_id" in err.value.detail


def test_candidate_path_collision_gets_a_suffixed_name(monkeypatch):
    rows = {"main.metric_views.sales_mv": [{"id": 9, "status": "CREATED"}]}
    monkeypatch.setattr(
        workflow_module,
        "fetch_all",
        lambda sql, params=None: rows.get(str(params[0]), []) if params else [],
    )
    name, ddl = workflow_module._free_view_name_and_ddl(_UcExec(), "main.metric_views.sales_mv", GOOD_DDL)
    assert name == "main.metric_views.sales_mv_2"
    assert "sales_mv_2" in ddl and "sales_mv WITH" not in ddl
    parse_metric_view_ddl(ddl)  # still a strict statement with the same YAML body


def test_generate_suffixes_past_uc_objects_too(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    taken_leaves = {"sales_mv", "sales_mv_2"}

    class _Lookup:
        def execute(self, sql, **kwargs):
            hit = any(f"'{leaf}'" in sql for leaf in taken_leaves)
            return {"statement_id": "s", "result": {"data_array": [[1]] if hit else []}}

    assert workflow_module._free_view_name(_Lookup(), "main.metric_views.sales_mv") == "main.metric_views.sales_mv_3"


def test_generate_gives_up_when_every_lookup_fails(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    with pytest.raises(HTTPException) as err:
        workflow_module._free_view_name(_UcExec(broken=True), "main.metric_views.sales_mv")
    assert err.value.status_code == 409


def test_rollback_does_not_drop_an_object_this_row_did_not_create(wf):
    wf.rec.mv = dict(MV_ROW, status="PREVIEWING")  # no MV_CREATED activity: fetch_val is patched to None
    resp = wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert resp.json()["dropped"] is False
    assert not any(s.startswith("DROP") for s in FakeExec.log)
    assert any("status = 'REJECTED'" in s for s, _ in wf.rec.sql)


def test_rollback_keeps_an_object_another_live_row_uses(wf):
    wf.rec.all_rows = {"COALESCE(status, '') <> 'REJECTED'": [{"id": 9, "status": "CREATED"}]}
    resp = wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert resp.json()["dropped"] is False
    assert not any(s.startswith("DROP") for s in FakeExec.log)


def test_rollback_drops_the_object_this_row_created(wf):
    resp = wf.post("/mv/rollback", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text
    assert resp.json()["dropped"] is True
    assert any(s.startswith("DROP VIEW IF EXISTS `main`.`metric_views`.`sales_mv`") for s in FakeExec.log)


# --- naming LLM sees masked SQL and cannot echo literals ------------------------------------

NAMING_GROUP = {
    "group_id": "g1",
    "source_tables": ["main.sales.orders"],
    "dimensions": ["region"],
    "measures": ["SUM,amount"],
    "example_sql": f"SELECT region FROM main.sales.orders WHERE acct = '{SECRET}' AND qty > 4417",
}


def test_prompt_carries_masked_sql_not_literals():
    prompt = build_naming_prompt([NAMING_GROUP])
    assert SECRET not in prompt
    assert "4417" not in prompt
    assert "main.sales.orders" in prompt  # tables are metadata, not literals


def test_name_or_description_repeating_a_literal_falls_back():
    raw = json.dumps([{"group_id": "g1", "name": f"{SECRET} revenue", "description": "Sales for one account."}])
    assert parse_naming_response(raw, [NAMING_GROUP]) == {}
    raw_number = json.dumps([{"group_id": "g1", "name": "Order volume", "description": "Orders above 4417 units."}])
    assert parse_naming_response(raw_number, [NAMING_GROUP]) == {}


def test_clean_name_is_kept():
    raw = json.dumps([{"group_id": "g1", "name": "Regional order revenue", "description": "Revenue by region."}])
    named = parse_naming_response(raw, [NAMING_GROUP])
    assert named["g1"]["display_name"] == "Regional order revenue"


def test_literal_tokens_are_whole_token_matches():
    tokens = literal_tokens(NAMING_GROUP["example_sql"])
    assert SECRET in tokens and "4417" in tokens
    assert contains_literal(f"about {SECRET}", tokens)
    assert not contains_literal("ACME-SECRET-420 total", tokens)


# --- validation reasons are generic; detail is logged under an error_id -------------------


def test_query_failure_stores_a_generic_reason_and_logs_the_detail(caplog):
    from src.validation_engine import ERROR, run_equivalence
    from tests.unit.test_validation_engine import _Executor

    class _Failing(_Executor):
        def execute(self, sql, **kwargs):
            raise RuntimeError(f"TABLE_OR_VIEW_NOT_FOUND {SECRET}")

    caplog.set_level(logging.WARNING)
    out = run_equivalence(
        _Failing([5], [], []), "SELECT 1 FROM main.sales.orders", "SELECT 1 FROM main.metric_views.sales_mv"
    )
    assert out["outcome"] == ERROR
    assert out["reason"].startswith("query failed (error_id ")
    assert SECRET not in out["reason"]
    error_id = out["reason"].split("error_id ")[1].rstrip(")")
    logged = " ".join(r.getMessage() for r in caplog.records)
    assert error_id in logged and SECRET in logged


def test_permission_refusal_is_a_generic_permission_reason():
    from src.validation_engine import ERROR, run_equivalence
    from tests.unit.test_validation_engine import _Executor

    class _Denied(_Executor):
        def execute(self, sql, **kwargs):
            raise RuntimeError(f"PERMISSION_DENIED: {SECRET} cannot read main.sales.orders")

    out = run_equivalence(
        _Denied([5], [], []), "SELECT 1 FROM main.sales.orders", "SELECT 1 FROM main.metric_views.sales_mv"
    )
    assert out["outcome"] == ERROR
    assert out["reason"].startswith("permission denied: you need SELECT on")
    assert SECRET not in out["reason"]
    assert "error_id" in out["reason"]


def test_rewriter_not_covered_reasons_never_echo_literals():
    from src.mv_query_rewriter import rewrite_example

    field_map = {
        "region": {"kind": "dimension", "name": "region", "expr": "region"},
        "total": {"kind": "measure", "name": "total", "expr": "SUM(amount)"},
    }
    queries = [
        f"SELECT region, MAX(CASE WHEN acct = '{SECRET}' THEN 1 END) AS m FROM main.sales.orders GROUP BY region",
        f"SELECT region, SUM(amount) FROM main.sales.orders GROUP BY CASE WHEN acct = '{SECRET}' THEN 1 END, region",
        f"SELECT CONCAT(region, '{SECRET}') AS r, SUM(amount) FROM main.sales.orders GROUP BY CONCAT(region, '{SECRET}')",
        f"SELECT region FROM (((  '{SECRET}'",
    ]
    for sql in queries:
        out = rewrite_example(sql, "main.metric_views.sales_mv", field_map)
        assert out["outcome"] == "NOT_COVERED"
        assert SECRET not in out["reason"], out["reason"]


def test_failure_reason_format():
    text = failure_reason("query failed", "boom SECRET", context="test")
    assert text.startswith("query failed (error_id ") and text.endswith(")")
    assert "SECRET" not in text


def test_probe_and_freshness_errors_are_generic():
    from src.source_object_metadata import fetch_table_freshness

    class _Boom:
        def execute(self, sql, **kwargs):
            raise RuntimeError(f"permission denied {SECRET}")

    out = fetch_table_freshness(_Boom(), "main.sales.orders", None)
    assert SECRET not in json.dumps(out)
    assert "error_id" in out["reason"]


def test_non_admin_detail_hides_probe_error_text():
    from app.backend.redact import redact_payload

    diag = {"technical": {"fallback_probe_error": f"{SECRET} unresolved"}, "user_summary": "ok"}
    assert SECRET not in json.dumps(redact_payload(diag))


# --- body caps, YAML loader, allowlists -----------------------------------------------------


def test_json_body_cap_refuses_before_parsing():
    class _Req:
        def __init__(self, raw, content_type="application/json"):
            self._raw = raw
            self.headers = {"content-type": content_type}

        async def stream(self):
            yield self._raw

    with pytest.raises(HTTPException) as err:
        asyncio.run(workflow_module._read_json_capped(_Req(b"x" * (16 * 1024 + 1)), 16 * 1024))
    assert err.value.status_code == 413
    ok = asyncio.run(workflow_module._read_json_capped(_Req(b'{"candidate_id": 1}'), 16 * 1024))
    assert ok == {"candidate_id": 1}


def test_ddl_route_refuses_a_body_over_64kb(wf):
    big = json.dumps({"ddl": "x" * (65 * 1024)})
    resp = wf.put("/mv/7/ddl", content=big, headers={**auth_headers("tok-owner"), "content-type": "application/json"})
    assert resp.status_code == 413


def test_generate_route_refuses_a_body_over_16kb(wf):
    big = json.dumps({"candidate_id": 1, "pad": "x" * (17 * 1024)})
    resp = wf.post(
        "/mv/generate", content=big, headers={**auth_headers("tok-owner"), "content-type": "application/json"}
    )
    assert resp.status_code == 413


def test_create_route_refuses_a_body_over_64kb(wf):
    big = json.dumps({"mv_status_id": 7, "pad": "x" * (65 * 1024)})
    resp = wf.post("/mv/create", content=big, headers={**auth_headers("tok-owner"), "content-type": "application/json"})
    assert resp.status_code == 413


def test_ddl_size_is_capped_before_parsing():
    huge = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n" + ("a" * 70_000) + "\n$$"
    )
    with pytest.raises(DDLRejected, match="larger than 64 KB"):
        parse_metric_view_ddl(huge)


def _ddl(body: str) -> str:
    return "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n" + body + "\n$$"


def test_anchors_and_aliases_are_refused():
    anchored = _ddl(
        "version: 1.1\nsource: main.sales.orders\n"
        "dimensions:\n  - &dim\n    name: region\n    expr: region\n"
        "measures:\n  - name: total\n    expr: SUM(amount)\n"
    )
    with pytest.raises(DDLRejected, match="anchors|does not parse"):
        parse_metric_view_ddl(anchored)
    aliased = _ddl(
        "version: 1.1\nsource: main.sales.orders\ndimensions: &d\n  - name: region\n    expr: region\nmeasures: *d\n"
    )
    with pytest.raises(DDLRejected, match="aliases|does not parse"):
        parse_metric_view_ddl(aliased)


def test_billion_laughs_shape_is_refused():
    body = (
        "version: 1.1\nsource: main.sales.orders\n"
        "a: &a [x, x, x, x, x, x, x, x, x]\n"
        "b: &b [*a, *a, *a, *a, *a, *a, *a, *a, *a]\n"
    )
    with pytest.raises(DDLRejected):
        parse_metric_view_ddl(_ddl(body))


def test_merge_keys_are_refused():
    body = "version: 1.1\nsource: main.sales.orders\ndimensions:\n  - <<: {name: region, expr: region}\n"
    with pytest.raises(DDLRejected):
        parse_metric_view_ddl(_ddl(body))


def test_deep_nesting_is_a_refusal_not_a_crash():
    with pytest.raises(DDLRejected):
        parse_metric_view_ddl(_ddl("version: 1.1\nsource: " + "[" * 5000 + "]" * 5000))


def _doc(**overrides):
    doc = deepcopy(BASE_DOC)
    doc.update(overrides)
    return doc


def test_unknown_item_key_is_refused_at_every_item_section():
    for section in ("dimensions", "measures"):
        doc = _doc()
        doc[section][0]["bogus"] = 1
        with pytest.raises(DDLRejected, match="unknown key"):
            metric_view_doc_tables(doc)


def test_unknown_join_key_is_refused_at_any_depth():
    join = {"name": "c", "source": "main.sales.customers", "on": "source.cid = c.id", "bogus": 1}
    with pytest.raises(DDLRejected, match="unknown key"):
        metric_view_doc_tables(_doc(joins=[join]))
    nested_bad = {
        "name": "c",
        "source": "main.sales.customers",
        "on": "source.cid = c.id",
        "joins": [{"name": "n", "source": "main.sales.nation", "on": "c.nid = n.id", "bogus": 1}],
    }
    with pytest.raises(DDLRejected, match="unknown key"):
        metric_view_doc_tables(_doc(joins=[nested_bad]))


def test_join_rely_allows_only_at_most_one_match():
    good = {
        "name": "c",
        "source": "main.sales.customers",
        "on": "source.cid = c.id",
        "rely": {"at_most_one_match": True},
    }
    assert "main.sales.customers" in metric_view_doc_tables(_doc(joins=[good]))
    bad = dict(good, rely={"at_most_one_match": True, "other": 1})
    with pytest.raises(DDLRejected, match="unknown key"):
        metric_view_doc_tables(_doc(joins=[bad]))
    with pytest.raises(DDLRejected):
        metric_view_doc_tables(_doc(joins=[dict(good, rely={"at_most_one_match": "yes"})]))


def test_join_using_must_be_identifiers():
    base = {"name": "c", "source": "main.sales.customers", "on": "source.cid = c.id"}
    metric_view_doc_tables(_doc(joins=[dict(base, using=["cid"])]))
    metric_view_doc_tables(_doc(joins=[dict(base, using="cid")]))
    with pytest.raises(DDLRejected, match="simple identifier"):
        metric_view_doc_tables(_doc(joins=[dict(base, using=["cid; DROP"])]))
    with pytest.raises(DDLRejected):
        metric_view_doc_tables(_doc(joins=[dict(base, using=[{"x": 1}])]))


def test_window_entries_allow_only_the_spec_keys():
    item = {"name": "total", "expr": "SUM(amount)", "window": [{"order": "region", "semiadditive": "last"}]}
    metric_view_doc_tables(_doc(measures=[item]))
    bad = {"name": "total", "expr": "SUM(amount)", "window": [{"order": "region", "bogus": 1}]}
    with pytest.raises(DDLRejected, match="unknown key"):
        metric_view_doc_tables(_doc(measures=[bad]))


def test_materialized_view_allows_partition_by_and_nothing_else():
    mat = {
        "schedule": "every 6 hours",
        "materialized_views": [
            {
                "name": "by_region",
                "type": "aggregated",
                "dimensions": ["region"],
                "measures": ["total"],
                "partition_by": ["region"],
            },
        ],
    }
    metric_view_doc_tables(_doc(materialization=mat))
    bad = deepcopy(mat)
    bad["materialized_views"][0]["bogus"] = 1
    with pytest.raises(DDLRejected, match="unknown key"):
        metric_view_doc_tables(_doc(materialization=bad))


# --- list limits ------------------------------------------------------------------------


def _query_param(route_module, path_suffix: str, name: str):
    router = route_module.router
    for route in router.routes:
        if route.path.endswith(path_suffix):
            for param in route.dependant.query_params:
                if param.name == name:
                    return param
    raise AssertionError(f"no {name} param on {path_suffix}")


@pytest.mark.parametrize(
    "module, path, name",
    [
        (patterns_module, "/patterns", "limit"),
        (workflow_module, "/metric-views", "limit"),
        (workflow_module, "/metric-views/{group_id}/examples", "limit"),
    ],
)
def test_low1_limit_params_are_capped_at_500(module, path, name):
    metadata = _query_param(module, path, name).field_info.metadata
    assert [getattr(m, "le", None) for m in metadata if getattr(m, "le", None) is not None] == [500]


# --- missing MV is a 404 ----------------------------------------------------------------


def test_low2_missing_mv_detail_is_404(monkeypatch, identities):
    monkeypatch.setattr(management_module, "fetch_one", lambda sql, params=None: None)
    with pytest.raises(HTTPException) as err:
        management_module.get_mv_detail(999, make_request("tok-admin"))
    assert err.value.status_code == 404


# --- adoption EXPLAIN and re-validation gates --------------------------------------


@pytest.mark.parametrize(
    "text, expected",
    [
        ("SELECT region FROM main.sales.orders", True),
        ("WITH x AS (SELECT 1 AS a) SELECT a FROM x", True),
        ("SELECT 1; DROP TABLE main.sales.orders", False),
        ("DROP TABLE main.sales.orders", False),
        ("INSERT INTO main.sales.orders SELECT * FROM main.sales.orders", False),
        ("this is not sql at all ((", False),
        ("", False),
    ],
)
def test_low5_explain_only_single_select_or_with(text, expected):
    assert is_single_read_query(text) is expected


def test_low6_revalidation_reads_only_the_views_own_sources():
    sources = ["main.sales.orders"]
    assert reads_only_sources("SELECT region FROM main.sales.orders", sources)
    assert reads_only_sources("WITH x AS (SELECT * FROM main.sales.orders) SELECT * FROM x", sources)
    assert not reads_only_sources("SELECT * FROM main.finance.salaries", sources)
    assert not reads_only_sources("SELECT * FROM main.sales.orders JOIN main.finance.salaries s ON 1=1", sources)
    assert not reads_only_sources("SELECT * FROM orders", sources)
    assert not reads_only_sources("SELECT * FROM main.sales.orders", [])


def test_low5_low6_notebook_wires_both_gates():
    source = (ROOT / "app/notebooks/refresh_mv_adoption.py").read_text()
    assert "is_single_read_query(example)" in source
    assert "tables_by_mv.get(name)" in source


# --- DESCRIBE HISTORY quotes the FQN -------------------------------------------------------


class _Frame:
    def collect(self):
        return [(5,)]


class _SparkRecorder:
    """Fake SparkSession: records each statement text and returns a one-row frame."""

    def __init__(self):
        self.statements = []

    def sql(self, text):
        self.statements.append(text)
        return _Frame()


def test_low7_adapter_quotes_describe_history():
    from src.adoption import SparkStatementAdapter

    spark = _SparkRecorder()
    assert SparkStatementAdapter(spark).get_table_version("main.sales.orders") == 5
    assert spark.statements[-1] == "/* aumv:probe */ DESCRIBE HISTORY `main`.`sales`.`orders` LIMIT 1"


def test_low7_latest_commit_time_quotes_describe_history():
    from src.validation_engine import latest_commit_time

    seen = []

    class _Ex:
        def execute_fetchall(self, sql):
            seen.append(sql)
            return [["5", "2026-01-01T00:00:00Z"]]

    latest_commit_time(_Ex(), "main.sales.orders")
    assert seen == ["/* aumv:probe */ DESCRIBE HISTORY `main`.`sales`.`orders` LIMIT 1"]


# --- cost timestamps and warehouse id are escaped ----------------------------------------


def test_low8_cost_query_uses_escaped_literals():
    source = (ROOT / "app/backend/routes/cost.py").read_text()
    assert "quote_string_literal(warehouse_id)" in source
    assert "TIMESTAMP {quote_string_literal(end_time)}" in source
    assert "= '{warehouse_id}'" not in source
    assert "TIMESTAMP '{end_time}'" not in source


def test_low8_quote_helper_escapes_quotes_and_backslashes():
    from src.ddl_guard import quote_string_literal

    assert quote_string_literal("a'b\\c") == "'a''b\\\\c'"


# --- CTE names are scoped per statement -------------------------------------------------


def test_low9_cte_name_does_not_hide_a_table_in_another_scope():
    # The CTE ``t`` is only visible inside its own subquery; the outer ``t`` is a real table.
    with pytest.raises(DDLRejected, match="not fully qualified"):
        tables_in_sql("SELECT * FROM (WITH t AS (SELECT 1) SELECT * FROM t) x JOIN t y ON 1=1")
    assert tables_in_sql("WITH t AS (SELECT 1 AS a) SELECT * FROM t JOIN main.s.t ON 1=1") == ["main.s.t"]


def test_low9_a_cte_is_still_skipped_in_its_own_statement():
    assert tables_in_sql("WITH a AS (SELECT * FROM main.s.x) SELECT * FROM a") == ["main.s.x"]


# --- LLM error bodies are not logged ----------------------------------------------------


def test_low10_llm_http_error_log_has_status_and_length_only(caplog):
    from tests.unit.test_llm_client_fallback import GATEWAY_URL, WORKSPACE, _client, _response, _Session

    session = _Session(
        [
            _response(400, {"error_code": "BAD_REQUEST", "message": f"bad prompt {SECRET}"}, GATEWAY_URL),
            _response(
                400,
                {"error_code": "BAD_REQUEST", "message": f"bad prompt {SECRET}"},
                f"{WORKSPACE}/serving-endpoints/databricks-claude-opus-5-5/invocations",
            ),
        ]
    )
    client = _client(session)
    caplog.set_level(logging.ERROR)
    with pytest.raises(Exception):
        client.generate("hello", temperature=0.0)
    logged = " ".join(r.getMessage() for r in caplog.records)
    assert SECRET not in logged
    assert "body_chars=" in logged


# --- no pickle loading; no unused skill module ----------------------------------


def test_low11_pattern_trie_has_no_pickle_persistence():
    from src.pattern_trie import PatternTrie

    source = (ROOT / "app/src/pattern_trie.py").read_text()
    assert "import pickle" not in source
    assert not hasattr(PatternTrie, "save")
    assert not hasattr(PatternTrie, "load")


def test_low17_skill_module_is_gone():
    assert importlib.util.find_spec("src.skill") is None
    assert not (ROOT / "app/src/skill.py").exists()


def test_low11_no_fixed_tmp_paths_remain_in_app_src():
    for path in (ROOT / "app/src").glob("*.py"):
        assert "/tmp/" not in path.read_text(), path.name


# --- app SP has no lineage grant; the job identity keeps it -------------------------------


def test_low12_app_principal_gets_no_lineage_grant_and_job_keeps_it():
    grants = _load_script("grant_identities")
    statements = grants.build_statements("app-sp", "job-sp", "main", [])
    app_lines = [s for s in statements if "`app-sp`" in s]
    job_lines = [s for s in statements if "`job-sp`" in s]
    assert not any("system.access" in s or "table_lineage" in s for s in app_lines)
    assert any("system.access" in s for s in job_lines)
    assert any("table_lineage" in s for s in job_lines)


# --- truncate script needs an explicit endpoint ----------------------------------------


def test_low14_truncate_script_refuses_to_run_without_an_endpoint(monkeypatch, capsys):
    monkeypatch.delenv("LAKEBASE_ENDPOINT", raising=False)
    truncate = _load_script("truncate_discovery_data")
    assert truncate.main([]) == 2
    assert "There is no default" in capsys.readouterr().err
    source = (ROOT / "scripts/truncate_discovery_data.py").read_text()
    assert "projects/automated-uc-metric-views" not in source


def test_low14_docstring_warns_about_orphaned_tracking():
    doc = _load_script("truncate_discovery_data").__doc__
    assert "orphans tracking" in doc
    assert "DESTRUCTIVE" in doc


# --- target=_blank links carry noopener noreferrer ----------------------------------------


def test_low15_every_blank_target_link_has_noopener_noreferrer():
    import re

    for path in (ROOT / "app/frontend/src").rglob("*.tsx"):
        text = path.read_text()
        for match in re.finditer(r'target="_blank"', text):
            window = text[match.start() : match.start() + 160]
            assert 'rel="noopener noreferrer"' in window, path.name


# --- INSTALL describes the REDACTED fail-fast as implemented -----------------------------


def test_low18_install_doc_matches_the_fail_fast():
    doc = (ROOT / "docs/INSTALL.md").read_text()
    assert "zero readable statements" in doc
    assert "RuntimeError" in doc or "stops with an error" in doc


# --- Docs: the controls above are documented ----------------------------------------------------------


def test_docs_describe_admin_and_non_admin_views_and_the_name_rule():
    arch = (ROOT / "docs/ARCHITECTURE.md").read_text()
    assert "error_id" in arch
    assert "literal-masked" in arch
    assert "name" in arch and "suffix" in arch
    assert "64 KB" in arch
