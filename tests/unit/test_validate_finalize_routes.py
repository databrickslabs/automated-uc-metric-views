import json
from copy import deepcopy

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.backend.routes.workflow as workflow_module
from src.validation_engine import MATCH, MISMATCH, NOT_COMPARABLE_TOO_LARGE
from tests.unit.identity_helpers import assert_generated_id_insert, auth_headers

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
}

MV_ROW = {
    "id": 7,
    "status": "CREATED",
    "mv_name": "main.metric_views.sales_mv",
    "generation_type": "METRIC_VIEW",
    "group_id": "g1",
    "candidate_id": None,
    "validation_status": None,
    "field_map": json.dumps(FIELD_MAP),
    "materialization_plan": json.dumps(
        {
            "materialization": {
                "schedule": "every 6 hours",
                "mode": "relaxed",
                "materialized_views": [
                    {"name": "grain_1", "type": "aggregated", "dimensions": ["region"], "measures": ["total_amount"]},
                ],
            },
            "schedule": "every 6 hours",
            "rationale": [],
            "expected_refreshes_per_day": 4,
        }
    ),
    "linked_pattern_ids": json.dumps(["p1"]),
    "ddl": "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\nversion: 1.1\n$$",
}

GROUP_ROW = {
    "example_sql": "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region",
    "member_pattern_ids": [],
    "source_tables": ["main.sales.orders"],
    "id": 3,
    "join_features": [],
    "dimensions": [],
    "measures": [],
}


class _Recorder:
    def __init__(self, mv_row):
        self.mv_row = mv_row
        self.sql = []
        self.inserts = []

    def fetch_one(self, sql, params=None):
        if "FROM automated_uc_metric_views.mv_status" in sql:
            return dict(self.mv_row) if self.mv_row is not None else None
        if "metric_view_candidates" in sql:
            return dict(GROUP_ROW)
        return None

    def fetch_all(self, sql, params=None):
        return []

    def execute(self, sql, params=None):
        self.sql.append((sql, params))

    def insert(self, table, sql, params=None, fetch="none"):
        assert_generated_id_insert(sql, params)
        self.inserts.append((table, sql, params))
        return {"id": len(self.inserts)}


@pytest.fixture
def client(monkeypatch, identities):
    rec = _Recorder(deepcopy(MV_ROW))
    monkeypatch.setattr(workflow_module, "fetch_one", rec.fetch_one)
    monkeypatch.setattr(workflow_module, "fetch_all", rec.fetch_all)
    monkeypatch.setattr(workflow_module, "execute", rec.execute)
    monkeypatch.setattr(workflow_module, "insert_with_generated_id", rec.insert)
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "get_user_email", lambda request: "user@example.com")
    monkeypatch.setattr(workflow_module, "get_app_bearer_token", lambda: "token")
    monkeypatch.setattr(workflow_module, "get_workspace_host", lambda: "https://host")
    monkeypatch.setattr(workflow_module, "get_warehouse_id", lambda: "wh")
    monkeypatch.setattr(workflow_module, "_catalog_columns_for_mv", lambda mv: None)
    monkeypatch.setattr("src.sql_executor.SQLExecutor", lambda *a, **k: object())
    # SP-side and caller-side probes need a warehouse; the identity gate has its own tests.
    monkeypatch.setattr(workflow_module, "enforce_source_read_access", lambda tables, token, **kwargs: [])
    monkeypatch.setattr(workflow_module, "_verify_edited_binding", lambda executor, doc: None)
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: None)
    monkeypatch.setattr(workflow_module, "_claim_mv_for_create", lambda mv_status_id: True)

    app = FastAPI()
    app.include_router(workflow_module.router)
    test_client = TestClient(app, headers=auth_headers("tok-admin"))
    test_client.rec = rec
    return test_client


def _patch_equivalence(monkeypatch, outcome, *, served_by="base", refresh_time=None, latest=None, reason=None):
    import src.validation_engine as ve

    def fake_equivalence(executor, original, rewritten, **kwargs):
        return {
            "outcome": outcome,
            "reason": reason if reason else (None if outcome == MATCH else "values differ"),
            "source_versions": {"main.sales.orders": 12},
            "baseline_row_count": 1,
            "mv_row_count": 1,
            "sample_diff": None,
            "join_hint": None,
        }

    def fake_probe(executor, mv_name, rewritten, expected):
        return {"served_by": served_by, "refresh_status": "Succeeded", "refresh_time": refresh_time}

    monkeypatch.setattr(ve, "run_equivalence", fake_equivalence)
    monkeypatch.setattr(ve, "probe_materialization", fake_probe)
    monkeypatch.setattr(ve, "latest_commit_time", lambda executor, fqn: latest)


def test_validate_match_sets_validated_and_persists_per_query_rows(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    resp = client.post("/mv/validate", json={"mv_status_id": 7})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "VALIDATED"
    assert body["validation_status"] == "VALIDATED"
    assert body["details"][0]["outcome"] == MATCH
    assert "MEASURE(total_amount)" in body["details"][0]["rewritten_sql"]
    assert body["details"][0]["served_by"] == "base"
    status_updates = [s for s, _ in client.rec.sql if "validation_status" in s]
    assert status_updates and "validated_at = NOW()" in status_updates[0]
    assert client.rec.inserts and client.rec.inserts[0][0].endswith("validation_results")
    assert "original_sql" in client.rec.inserts[0][1] and "outcome" in client.rec.inserts[0][1]


def test_validate_mismatch_fails_the_metric_view(client, monkeypatch):
    _patch_equivalence(monkeypatch, MISMATCH)
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "VALIDATION_FAILED"
    assert body["summary"]["outcomes"] == {"MISMATCH": 1}


def test_validate_with_only_uncoverable_queries_is_not_validated(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    monkeypatch.setattr(
        workflow_module,
        "_example_candidates_for_mv",
        lambda mv: (
            [
                {
                    "sql": "SELECT DISTINCT region, SUM(amount) AS t FROM main.sales.orders GROUP BY region",
                    "pattern_ids": [],
                }
            ],
            [],
        ),
    )
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "NOT_VALIDATED"
    assert body["details"][0]["outcome"] == "NOT_COVERED"
    assert "DISTINCT" in body["details"][0]["reason"]


def test_validate_stale_materialization_is_not_a_semantic_failure(client, monkeypatch):
    _patch_equivalence(
        monkeypatch,
        MISMATCH,
        served_by="grain_1",
        refresh_time="2026-10-22T05:00:00",
        latest="2026-10-22T09:00:00",
    )
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["details"][0]["outcome"] == "STALE_MATERIALIZATION"
    assert body["status"] == "NOT_VALIDATED"


def test_validate_reports_not_comparable_as_neither_pass_nor_fail(client, monkeypatch):
    _patch_equivalence(monkeypatch, NOT_COMPARABLE_TOO_LARGE)
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "NOT_VALIDATED"


def _ranked_example_sqls(mv):
    """The SQL of the ranked validation candidates for *mv*."""
    return [c["sql"] for c in workflow_module._example_candidates_for_mv(mv)[0]]


# A 5-table variant the view does not cover (r_name is not a view dimension), and a query the view covers.
OUTSIDE_SQL = (
    "SELECT r_name, SUM(amount) AS total FROM main.sales.orders o "
    "JOIN main.sales.region r ON o.region_id = r.id GROUP BY r_name"
)
OTHER_OUTSIDE_SQL = (
    "SELECT region, SUM(amount) AS total FROM main.sales.orders o "
    "JOIN main.sales.region r ON o.region_id = r.id WHERE r.id > 1 GROUP BY region"
)
FITTING_SQL = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region"


def test_example_sqls_put_the_fitting_member_example_first(client, monkeypatch):
    monkeypatch.setitem(GROUP_ROW, "example_sql", OUTSIDE_SQL)
    member_rows = [{"example_sql": OTHER_OUTSIDE_SQL}, {"example_sql": FITTING_SQL}]
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: member_rows)
    mv = {"group_id": "g1", "linked_pattern_ids": json.dumps(["p1", "p2"])}
    got = _ranked_example_sqls(mv)
    assert got[0] == FITTING_SQL
    assert OUTSIDE_SQL in got and OTHER_OUTSIDE_SQL in got
    assert len(got) == 3


def test_stored_alternative_examples_are_used_for_validation(client, monkeypatch):
    monkeypatch.setitem(GROUP_ROW, "example_sql", "")
    row = {"example_sql": OTHER_OUTSIDE_SQL, "alternative_example_sqls": [OUTSIDE_SQL, FITTING_SQL]}
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [row])
    got = _ranked_example_sqls({"group_id": "g1", "linked_pattern_ids": json.dumps(["p1"])})
    assert got[0] == FITTING_SQL
    assert set(got) == {OTHER_OUTSIDE_SQL, OUTSIDE_SQL, FITTING_SQL}


def test_example_sqls_are_deduplicated_by_normalized_text(client, monkeypatch):
    variant = "  " + FITTING_SQL.replace(" ", "  ") + " ; "
    monkeypatch.setitem(GROUP_ROW, "example_sql", "")
    monkeypatch.setattr(
        workflow_module,
        "fetch_all",
        lambda sql, params=None: [
            {"example_sql": FITTING_SQL},
            {"example_sql": variant},
        ],
    )
    got = _ranked_example_sqls({"group_id": "g1", "linked_pattern_ids": json.dumps(["p1"])})
    assert got == [FITTING_SQL]


def test_example_candidates_are_fetched_up_to_the_fetch_limit_not_the_execution_cap(client, monkeypatch):
    rows = [
        {
            "example_sql": f"SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE region = 'r{i}' GROUP BY region"
        }
        for i in range(60)
    ]
    monkeypatch.setitem(GROUP_ROW, "example_sql", "")
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: rows)
    got = _ranked_example_sqls({"group_id": "g1", "linked_pattern_ids": json.dumps(["p1"])})
    assert workflow_module.MAX_VALIDATION_EXAMPLES == 10
    assert workflow_module._MEMBER_EXAMPLE_FETCH_LIMIT == 50
    assert len(got) == workflow_module._MEMBER_EXAMPLE_FETCH_LIMIT
    assert got[0] == rows[0]["example_sql"]


def test_validation_checks_every_member_example_and_passes_on_the_fitting_one(client, monkeypatch):
    monkeypatch.setitem(GROUP_ROW, "example_sql", OUTSIDE_SQL)
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [{"example_sql": FITTING_SQL}])
    _patch_equivalence(monkeypatch, MATCH)
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert [d["original_sql"] for d in body["details"]][0] == FITTING_SQL
    assert [d["outcome"] for d in body["details"]] == [MATCH, "NOT_COVERED"]
    assert body["status"] == "VALIDATED"


def test_validation_runs_at_most_the_capped_number_of_examples(client, monkeypatch):
    many = [
        f"SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE region = 'r{i}' GROUP BY region"
        for i in range(15)
    ]
    monkeypatch.setattr(workflow_module, "_example_candidates_for_mv", lambda mv: (_candidates(*many), []))
    _patch_equivalence(monkeypatch, MATCH)
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert len(body["details"]) == workflow_module.MAX_VALIDATION_EXAMPLES


def test_validate_rejects_missing_field_map(client):
    client.rec.mv_row["field_map"] = None
    resp = client.post("/mv/validate", json={"mv_status_id": 7})
    assert resp.status_code == 409


def test_finalize_requires_validation(client):
    client.rec.mv_row["validation_status"] = "VALIDATION_FAILED"
    resp = client.post("/mv/finalize", json={"mv_status_id": 7})
    assert resp.status_code == 409


def test_finalize_force_needs_a_reason(client):
    client.rec.mv_row["validation_status"] = "NOT_VALIDATED"
    resp = client.post("/mv/finalize", json={"mv_status_id": 7, "force": True, "reason": "  "})
    assert resp.status_code == 409


def test_finalize_forced_does_not_mark_patterns_covered(client):
    client.rec.mv_row["validation_status"] = "NOT_VALIDATED"
    resp = client.post("/mv/finalize", json={"mv_status_id": 7, "force": True, "reason": "manual review"})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["forced"] is True and body["reason"] == "manual review"
    assert body["covered_patterns"] is False
    sqls = [s for s, _ in client.rec.sql]
    assert not any("candidate_state = 'COVERED'" in s for s in sqls)
    assert any("usage_state = 'NEW'" in s for s in sqls)


def test_finalize_validated_marks_linked_patterns_covered(client):
    client.rec.mv_row["validation_status"] = "VALIDATED"
    client.rec.mv_row["validation_summary"] = json.dumps(
        {
            "validated_measures": ["total_amount"],
            "validated_dimensions": ["region"],
            "unvalidated_dimensions": [],
            "matched_pattern_ids": ["p1"],
        }
    )
    resp = client.post("/mv/finalize", json={"mv_status_id": 7})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["forced"] is False and body["covered_patterns"] is True
    sqls = [s for s, _ in client.rec.sql]
    assert any("candidate_state = 'COVERED'" in s for s in sqls)
    assert not any("rewrite_probe" in s for s in sqls)


def test_ddl_edit_reconciles_field_map_and_reports_dropped_fields(client):
    new_ddl = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
        "version: 1.1\nsource: main.sales.orders\n"
        "dimensions:\n  - name: region\n    expr: upper(region)\n"
        "$$"
    )
    resp = client.put("/mv/7/ddl", json={"ddl": new_ddl})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["field_map_entries"] == 1
    assert body["dropped_fields"] == ["total_amount"]
    update = [p for s, p in client.rec.sql if "field_map = %s::jsonb" in s][0]
    assert json.loads(update[1]) == {"region": {"kind": "dimension", "name": "region", "expr": "upper(region)"}}


def test_ddl_edit_after_validation_requires_recreate_and_revalidation(client):
    client.rec.mv_row["status"] = "VALIDATED"
    client.rec.mv_row["validation_status"] = "VALIDATED"
    new_ddl = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
        "version: 1.1\nsource: main.sales.orders\n"
        "dimensions:\n  - name: region\n    expr: region\n"
        "$$"
    )
    body = client.put("/mv/7/ddl", json={"ddl": new_ddl}).json()
    assert body["revalidation_required"] is True
    update = [s for s, _ in client.rec.sql if "SET ddl = %s" in s][0]
    assert "validation_status = NULL" in update and "validated_at = NULL" in update
    assert "THEN 'PREVIEWING'" in update


def test_schedule_override_validates_and_rewrites_ddl(client):
    client.rec.mv_row["ddl"] = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
        "version: 1.1\nsource: main.sales.orders\n"
        "dimensions:\n  - name: region\n    expr: region\n"
        "measures:\n  - name: total_amount\n    expr: SUM(amount)\n$$"
    )
    bad = client.put("/mv/7/schedule", json={"schedule": "every 0 hours"})
    assert bad.status_code == 400
    ok = client.put("/mv/7/schedule", json={"schedule": "CRON '0 15 7 * * ?' AT TIME ZONE 'UTC'"})
    assert ok.status_code == 200, ok.text
    assert ok.json()["expected_refreshes_per_day"] == 1
    sql, params = [(s, p) for s, p in client.rec.sql if "materialization_plan = %s::jsonb" in s][0]
    new_ddl = params[0]
    assert "CRON" in new_ddl and "every 6 hours" not in new_ddl
    plan = json.loads(params[1])
    assert plan["schedule_rule"] == "user_override"


def test_schedule_override_without_plan_is_a_conflict(client):
    client.rec.mv_row["materialization_plan"] = None
    resp = client.put("/mv/7/schedule", json={"schedule": "every 6 hours"})
    assert resp.status_code == 409


def test_create_retries_once_without_materialization_when_warehouse_rejects_it(client, monkeypatch):
    class _Exec:
        def __init__(self, *a, **k):
            self.created = []

        def execute(self, sql, **kwargs):
            if sql.startswith("CREATE"):
                self.created.append(sql)
                if len(self.created) == 1:
                    raise RuntimeError("METRIC_VIEW_MATERIALIZATION_WITH_INVOKER_DEPENDENT_EXPRESSIONS_NOT_SUPPORTED")
                raise StopIteration("stop after retry")
            return {"statement_id": "s", "result": {"data_array": []}}

    holder = {}

    def make(*a, **k):
        holder["exec"] = _Exec()
        return holder["exec"]

    monkeypatch.setattr("src.sql_executor.SQLExecutor", make)
    mv = deepcopy(MV_ROW)
    mv["group_id"] = None
    mv["ddl"] = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
        "version: 1.1\nsource: main.sales.orders\nmaterialization:\n  mode: relaxed\n"
        "  schedule: every 6 hours\n  materialized_views:\n  - name: grain_1\n    type: aggregated\n$$"
    )
    client.rec.mv_row = mv
    try:
        client.post("/mv/create", json={"mv_status_id": 7})
    except Exception:  # the sentinel stop above may surface through the route
        pass
    created = holder["exec"].created
    assert len(created) == 2
    assert "materialization" in created[0]
    assert "materialization" not in created[1]
    plan_updates = [p for s, p in client.rec.sql if "materialization_plan = %s::jsonb WHERE id" in s]
    assert plan_updates, "retry must persist the reason in materialization_plan"
    assert "METRIC_VIEW_MATERIALIZATION" in json.loads(plan_updates[0][1])["eligibility_reason"]


VIEW_SCOPE = {
    "source": "main.sales.orders",
    "joins": [
        {
            "name": "lineitem",
            "table": "main.sales.lineitem",
            "parent": "main.sales.orders",
            "cardinality": "one_to_many",
            "on": [["main.sales.orders", "o_orderkey", "main.sales.lineitem", "l_orderkey"]],
            "complex": False,
        }
    ],
}
FAN_OUT_SQL = (
    "SELECT o.region, SUM(o.o_totalprice) AS t FROM main.sales.orders o "
    "JOIN main.sales.lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY o.region"
)


def test_original_fan_out_is_recorded_without_a_comparison(client, monkeypatch):
    import src.validation_engine as ve

    def must_not_compare(*args, **kwargs):
        raise AssertionError("an ORIGINAL_FAN_OUT query is not executed")

    monkeypatch.setattr(ve, "run_equivalence", must_not_compare)
    monkeypatch.setitem(GROUP_ROW, "example_sql", FAN_OUT_SQL)
    client.rec.mv_row["view_scope"] = json.dumps(VIEW_SCOPE)
    client.rec.mv_row["field_map"] = json.dumps(
        {
            **FIELD_MAP,
            "SUM,o_totalprice": {
                "kind": "measure",
                "name": "total_price",
                "expr": "SUM(o_totalprice)",
                "owner_table": "main.sales.orders",
                "grain": "source",
            },
        }
    )
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    detail = body["details"][0]
    assert detail["outcome"] == "ORIGINAL_FAN_OUT"
    assert "counts each orders row several times" in detail["reason"]
    assert detail["rewritten_sql"].startswith("SELECT region, MEASURE(total_price)")
    assert body["status"] == "NOT_VALIDATED"
    assert body["summary"]["scope_checked"] is True


def test_stored_view_scope_refuses_examples_on_tables_the_view_does_not_read(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    monkeypatch.setitem(
        GROUP_ROW, "example_sql", "SELECT region, SUM(amount) AS t FROM main.other.returns GROUP BY region"
    )
    client.rec.mv_row["view_scope"] = json.dumps({"source": "main.sales.orders", "joins": []})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["details"][0]["outcome"] == "NOT_COVERED"
    assert "main.other.returns" in body["details"][0]["reason"]
    assert body["status"] == "NOT_VALIDATED"


def test_legacy_row_without_a_view_scope_says_the_scope_was_not_checked(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "VALIDATED"
    assert body["summary"]["scope_checked"] is False
    assert body["details"][0]["scope_reason"].startswith("scope not checked")


# ---- proof per field, statuses, partial acknowledgement, coverage snapshot ----------------------

FIELD_MAP_WITH_COUNTRY = {**FIELD_MAP, "country": {"kind": "dimension", "name": "country", "expr": "country"}}
COUNTRY_SQL = "SELECT country, SUM(amount) AS total FROM main.sales.orders GROUP BY country"
REGION_ONLY_SQL = "SELECT region FROM main.sales.orders GROUP BY region"
PARTIAL_SUMMARY = {
    "validated_measures": ["total_amount"],
    "validated_dimensions": ["region"],
    "unvalidated_dimensions": ["country"],
    "matched_pattern_ids": ["p1"],
}


def _candidates(*sqls, pattern_ids=()):
    return [{"sql": sql, "pattern_ids": list(pattern_ids)} for sql in sqls]


def _totals(monkeypatch, verdicts):
    """Stub the totals check: verdicts maps a measure name to an outcome (reason and values are filled in)."""
    import src.validation_engine as ve

    def fake_totals(executor, mv_name, field_map, view_scope, **kwargs):
        out = {}
        for name, outcome in verdicts.items():
            out[name] = {
                "outcome": outcome,
                "table": "main.sales.orders",
                "reason": None
                if outcome == MATCH
                else f"measure {name} total differs from main.sales.orders: 1.0 vs 2.0",
                "baseline": 1.0,
                "mv": 2.0 if outcome == MISMATCH else 1.0,
            }
        return out

    monkeypatch.setattr(ve, "run_totals_check", fake_totals)


def _finalize_rows(client, sql_fragment):
    return [p for s, p in client.rec.sql if sql_fragment in s]


def test_validated_needs_every_measure_and_dimension_proven(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MATCH})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "VALIDATED"
    assert body["summary"]["unvalidated_measures"] == []
    assert body["summary"]["unvalidated_dimensions"] == []
    coverage = {f["name"]: f for f in body["summary"]["field_coverage"]}
    assert coverage["region"]["proven_by"] == "example" and coverage["region"]["example"] == 1
    assert coverage["total_amount"]["proven_by"] == "example"


def test_a_measure_proven_only_by_its_totals_check_still_validates(client, monkeypatch):
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP)
    monkeypatch.setitem(GROUP_ROW, "example_sql", REGION_ONLY_SQL)
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MATCH})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "VALIDATED"
    coverage = {f["name"]: f for f in body["summary"]["field_coverage"]}
    assert coverage["total_amount"]["proven_by"] == "totals"


def test_partially_validated_when_a_dimension_has_no_matching_example(client, monkeypatch):
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP_WITH_COUNTRY)
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MATCH})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "PARTIALLY_VALIDATED"
    assert body["summary"]["unvalidated_dimensions"] == ["country"]
    assert "country" in body["summary"]["reason"]
    # The stored summary keeps the verdicts; aggregate values are not persisted.
    stored = json.loads([p for s, p in client.rec.sql if "validation_summary = %s::jsonb" in s][0][2])
    assert stored["unvalidated_dimensions"] == ["country"]
    assert "baseline" not in json.dumps(stored["totals_check"])


def test_not_validated_names_the_unproven_measures_and_why(client, monkeypatch):
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP)
    monkeypatch.setitem(GROUP_ROW, "example_sql", REGION_ONLY_SQL)
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": "NOT_CHECKED"})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "NOT_VALIDATED"
    assert "total_amount" in body["summary"]["reason"]
    assert body["summary"]["unvalidated_measures"] == ["total_amount"]


def test_a_totals_mismatch_fails_the_view_even_when_every_example_matches(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MISMATCH})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "VALIDATION_FAILED"
    assert body["summary"]["totals_check"]["total_amount"]["outcome"] == MISMATCH
    stored = json.loads([p for s, p in client.rec.sql if "validation_summary = %s::jsonb" in s][0][2])
    assert (
        stored["totals_check"]["total_amount"]["reason"] == "measure total_amount total differs from main.sales.orders"
    )


def test_original_fan_out_is_never_proof(client, monkeypatch):
    # The only example double counts, so it is recorded without a comparison. Its totals MATCH still proves the
    # measure (the view is right), but no example matched, so the view is NOT_VALIDATED, not VALIDATED.
    import src.validation_engine as ve

    def must_not_compare(*args, **kwargs):
        raise AssertionError("an ORIGINAL_FAN_OUT query is not executed")

    monkeypatch.setattr(ve, "run_equivalence", must_not_compare)
    monkeypatch.setitem(GROUP_ROW, "example_sql", FAN_OUT_SQL)
    client.rec.mv_row["view_scope"] = json.dumps(VIEW_SCOPE)
    client.rec.mv_row["field_map"] = json.dumps(
        {
            **FIELD_MAP,
            "SUM,o_totalprice": {
                "kind": "measure",
                "name": "total_price",
                "expr": "SUM(o_totalprice)",
                "owner_table": "main.sales.orders",
                "grain": "source",
            },
        }
    )
    _totals(monkeypatch, {"total_price": MATCH})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["details"][0]["outcome"] == "ORIGINAL_FAN_OUT"
    assert body["summary"]["validated_queries"] == 0
    assert body["status"] == "NOT_VALIDATED"
    coverage = {f["name"]: f for f in body["summary"]["field_coverage"]}
    assert coverage["region"]["proven_by"] is None


def test_refused_examples_are_recorded_but_never_executed(client, monkeypatch):
    import src.validation_engine as ve

    calls = []

    def count_calls(executor, original, rewritten, **kwargs):
        calls.append(original)
        return {
            "outcome": MATCH,
            "reason": None,
            "source_versions": {},
            "baseline_row_count": 1,
            "mv_row_count": 1,
            "sample_diff": None,
            "join_hint": None,
        }

    monkeypatch.setattr(ve, "run_equivalence", count_calls)
    _totals(monkeypatch, {})
    refused = [
        f"SELECT DISTINCT region, SUM(amount) AS t FROM main.sales.orders WHERE amount > {i} GROUP BY region"
        for i in range(5)
    ]
    monkeypatch.setattr(workflow_module, "_example_candidates_for_mv", lambda mv: (_candidates(*refused), []))
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert calls == []
    assert len(body["details"]) == 3
    assert {d["outcome"] for d in body["details"]} == {"NOT_COVERED"}
    assert body["status"] == "NOT_VALIDATED"


def test_the_executed_examples_include_the_one_that_adds_a_new_dimension(client, monkeypatch):
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP_WITH_COUNTRY)
    region_variants = [
        f"SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE region = 'r{i}' GROUP BY region"
        for i in range(11)
    ]
    monkeypatch.setattr(
        workflow_module, "_example_candidates_for_mv", lambda mv: (_candidates(*region_variants, COUNTRY_SQL), [])
    )
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MATCH})
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    executed = [d["original_sql"] for d in body["details"] if d["outcome"] == MATCH]
    assert len(executed) == workflow_module.MAX_VALIDATION_EXAMPLES
    assert COUNTRY_SQL in executed
    assert body["status"] == "VALIDATED"


def test_partial_finalize_without_acknowledgement_is_a_conflict_that_lists_the_dimensions(client, monkeypatch):
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP_WITH_COUNTRY)
    client.rec.mv_row["validation_status"] = "PARTIALLY_VALIDATED"
    client.rec.mv_row["validation_summary"] = json.dumps(PARTIAL_SUMMARY)
    resp = client.post("/mv/finalize", json={"mv_status_id": 7})
    assert resp.status_code == 409
    assert resp.json()["detail"]["unvalidated_dimensions"] == ["country"]
    assert not _finalize_rows(client, "SET status = 'FINALIZED'")


def test_partial_finalize_with_acknowledgement_logs_it_and_snapshots_only_proven_fields(client, monkeypatch):
    events = []
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: events.append(a))
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP_WITH_COUNTRY)
    client.rec.mv_row["validation_status"] = "PARTIALLY_VALIDATED"
    client.rec.mv_row["validation_summary"] = json.dumps(PARTIAL_SUMMARY)
    resp = client.post("/mv/finalize", json={"mv_status_id": 7, "acknowledge_unvalidated_dimensions": True})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["forced"] is False
    assert body["acknowledged_unvalidated_dimensions"] == ["country"]
    assert events and events[0][0] == "MV_FINALIZED_PARTIAL" and "country" in events[0][3]
    snapshot = _finalize_rows(client, "coverage_dimensions = %s::jsonb")[0]
    assert json.loads(snapshot[2]) == ["region"]
    assert json.loads(snapshot[3]) == ["SUM,amount"]


def test_only_patterns_whose_example_or_features_are_proven_become_covered(client, monkeypatch):
    client.rec.mv_row["field_map"] = json.dumps(FIELD_MAP_WITH_COUNTRY)
    client.rec.mv_row["validation_status"] = "PARTIALLY_VALIDATED"
    client.rec.mv_row["validation_summary"] = json.dumps(PARTIAL_SUMMARY)
    client.rec.mv_row["linked_pattern_ids"] = json.dumps(["p1", "p2", "p3"])
    features = {
        # Uses the unproven dimension: must stay ACTIVE.
        "p2": {
            "pattern_id": "p2",
            "full_features": ["J:table(main.sales.orders)", "G:dim(country)", "A:func(SUM,amount)"],
            "feature_path": None,
        },
        # Uses only proven fields: covered by its features, not by its example.
        "p3": {
            "pattern_id": "p3",
            "full_features": ["J:table(main.sales.orders)", "G:dim(region)", "A:func(SUM,amount)"],
            "feature_path": None,
        },
    }

    def fake_fetch_all(sql, params=None):
        if "full_features" in sql:
            return [features[pid] for pid in params if pid in features]
        return []

    monkeypatch.setattr(workflow_module, "fetch_all", fake_fetch_all)
    resp = client.post("/mv/finalize", json={"mv_status_id": 7, "acknowledge_unvalidated_dimensions": True})
    assert resp.status_code == 200, resp.text
    assert resp.json()["covered_pattern_ids"] == ["p1", "p3"]
    covered = _finalize_rows(client, "candidate_state = 'COVERED'")[0]
    assert list(covered[2:]) == ["p1", "p3"]


def test_a_legacy_row_without_view_scope_gets_its_scope_from_the_stored_ddl(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MATCH})
    client.rec.mv_row["view_scope"] = None
    client.rec.mv_row["ddl"] = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
        "version: 1.1\nsource: main.sales.orders\n"
        "dimensions:\n  - name: region\n    expr: region\n"
        "measures:\n  - name: total_amount\n    expr: SUM(amount)\n$$"
    )
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["status"] == "VALIDATED"
    assert body["summary"]["scope_checked"] is True
    assert body["summary"]["scope_derived"] is True


def test_a_legacy_row_is_scope_checked_against_the_stored_ddl(client, monkeypatch):
    _patch_equivalence(monkeypatch, MATCH)
    _totals(monkeypatch, {"total_amount": MATCH})
    client.rec.mv_row["view_scope"] = None
    client.rec.mv_row["ddl"] = (
        "CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n"
        "version: 1.1\nsource: main.sales.orders\n"
        "dimensions:\n  - name: region\n    expr: region\n"
        "measures:\n  - name: total_amount\n    expr: SUM(amount)\n$$"
    )
    monkeypatch.setitem(
        GROUP_ROW, "example_sql", "SELECT region, SUM(amount) AS t FROM main.other.returns GROUP BY region"
    )
    body = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert body["details"][0]["outcome"] == "NOT_COVERED"
    assert "main.other.returns" in body["details"][0]["reason"]


def test_finalize_refuses_a_validation_recorded_before_field_level_proof(client):
    client.rec.mv_row["validation_status"] = "VALIDATED"
    client.rec.mv_row["validation_summary"] = json.dumps({"outcomes": {"MATCH": 1}})
    resp = client.post("/mv/finalize", json={"mv_status_id": 7})
    assert resp.status_code == 409
    assert "Validate again" in resp.json()["detail"]["message"]
    assert not any("SET status = 'FINALIZED'" in s for s, _ in client.rec.sql)


# ---- full check: full_compare re-runs only the too-large examples ----

RERUN_A = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region"
RERUN_B = "SELECT region, SUM(amount) AS total_b FROM main.sales.orders GROUP BY region"


def _verdict(outcome):
    return {
        "outcome": outcome,
        "reason": None if outcome == MATCH else "result reached the 10000-row comparison limit; not compared",
        "source_versions": {"main.sales.orders": 12},
        "baseline_row_count": 1,
        "mv_row_count": 1,
        "sample_diff": None,
        "join_hint": None,
    }


def _patch_full_check(monkeypatch, in_memory):
    """run_equivalence answers per original SQL; run_full_comparison answers MATCH. Returns the call log."""
    import src.validation_engine as ve

    calls = []

    def fake_equivalence(executor, original, rewritten, **kwargs):
        calls.append(("in_memory", original))
        return _verdict(in_memory[original])

    def fake_full(executor, original, rewritten, **kwargs):
        calls.append(("full", original))
        return _verdict(MATCH)

    monkeypatch.setattr(ve, "run_equivalence", fake_equivalence)
    monkeypatch.setattr(ve, "run_full_comparison", fake_full)
    monkeypatch.setattr(
        ve,
        "probe_materialization",
        lambda *a, **k: {"served_by": "base", "refresh_status": "Succeeded", "refresh_time": None},
    )
    monkeypatch.setattr(ve, "latest_commit_time", lambda executor, fqn: None)
    return calls


def test_full_compare_reruns_only_the_too_large_examples(client, monkeypatch):
    candidates = [{"sql": RERUN_A, "pattern_ids": []}, {"sql": RERUN_B, "pattern_ids": []}]
    monkeypatch.setattr(workflow_module, "_example_candidates_for_mv", lambda mv: (candidates, []))
    calls = _patch_full_check(monkeypatch, {RERUN_A: MATCH, RERUN_B: NOT_COMPARABLE_TOO_LARGE})
    body = client.post("/mv/validate", json={"mv_status_id": 7, "full_compare": True}).json()
    assert sorted(calls) == sorted([("in_memory", RERUN_A), ("in_memory", RERUN_B), ("full", RERUN_B)])
    assert [d["outcome"] for d in body["details"]] == [MATCH, MATCH]
    assert body["summary"]["full_compare_used"] is True


def test_full_compare_turns_a_too_large_example_into_proof(client, monkeypatch):
    monkeypatch.setattr(
        workflow_module, "_example_candidates_for_mv", lambda mv: ([{"sql": RERUN_B, "pattern_ids": []}], [])
    )
    calls = _patch_full_check(monkeypatch, {RERUN_B: NOT_COMPARABLE_TOO_LARGE})

    before = client.post("/mv/validate", json={"mv_status_id": 7}).json()
    assert before["details"][0]["outcome"] == NOT_COMPARABLE_TOO_LARGE
    assert before["status"] == "NOT_VALIDATED"
    assert "full_compare_used" not in before["summary"]
    assert calls == [("in_memory", RERUN_B)]

    after = client.post("/mv/validate", json={"mv_status_id": 7, "full_compare": True}).json()
    assert after["details"][0]["outcome"] == MATCH
    assert after["status"] == "VALIDATED"
    coverage = {f["name"]: f for f in after["summary"]["field_coverage"]}
    assert coverage["total_amount"]["proven_by"] == "example"
    assert after["summary"]["full_compare_used"] is True
