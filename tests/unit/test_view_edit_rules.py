"""Owner metadata-only edits, admin-only structure, strict document checks,
the built-in function allowlist (also enforced at generation), materialization validation, and the
FINALIZED and schedule admin gates. Route tests reuse the wf2 fixture from test_route_access_guards.
"""

from copy import deepcopy

import pytest
import yaml

import app.backend.routes.workflow as workflow_module
from src.ast_parser import parse_query
from src.ddl_guard import (
    DDLRejected,
    check_expression,
    check_top_level_keys,
    function_violations,
    metric_view_doc_tables,
    parse_metric_view_ddl,
    reference_errors,
    structural_edit_violations,
    validate_materialization,
)
from src.metric_view_generator import _validate_yaml_doc
from src.spjg_extractor import REASON_UDF_OR_UNSUPPORTED_FUNCTION, extract_spjg
from tests.unit.identity_helpers import auth_headers
from tests.unit.test_identity_authorization import MV_ROW
from tests.unit.test_route_access_guards import SPLog

OWNER_STRUCTURE_MSG = "structural changes need an admin; regenerate the view instead"


def _doc() -> dict:
    return {
        "version": 1.1,
        "source": "main.sales.orders",
        "dimensions": [{"name": "region", "expr": "region"}],
        "measures": [
            {"name": "total", "expr": "SUM(amount)", "display_name": "Total"},
            {"name": "avg_total", "expr": "MEASURE(total) / COUNT(*)"},
        ],
    }


def _ddl(doc: dict) -> str:
    body = yaml.safe_dump(doc, sort_keys=False)
    return f"CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n{body}$$"


def _with_stored(wf2, doc: dict, **extra):
    stored = _ddl(doc)
    wf2.rec.mv = dict(MV_ROW, **{"ddl": stored, "approved_ddl": stored, **extra})


# --- parsing and document shape -------------------------------------------------------------


@pytest.mark.parametrize("extra", ["parameters:\n  - name: p\n    type: string\n", "unexpected_key: 1\n"])
def test_parameters_and_unknown_top_level_keys_are_refused(extra):
    body = yaml.safe_dump(_doc(), sort_keys=False) + extra
    ddl = f"CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n{body}$$"
    with pytest.raises(DDLRejected):
        parse_metric_view_ddl(ddl)


def test_duplicate_mapping_keys_are_refused_at_any_depth():
    body = (
        "version: 1.1\nsource: main.sales.orders\nmeasures:\n  - name: m\n    expr: SUM(amount)\n    expr: COUNT(*)\n"
    )
    ddl = f"CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n{body}$$"
    with pytest.raises(DDLRejected, match="duplicate key"):
        parse_metric_view_ddl(ddl)


def test_an_unquoted_on_join_key_is_still_checked_as_a_condition():
    doc = _doc()
    doc["joins"] = [{"name": "r", "source": "main.sales.regions", "on": "my_udf(region) = 1"}]
    body = (
        "version: 1.1\nsource: main.sales.orders\njoins:\n  - name: r\n    source: main.sales.regions\n"
        "    on: my_udf(region) = 1\n"
    )
    parsed = parse_metric_view_ddl(
        f"CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n{body}$$"
    )
    assert "on" in parsed.doc["joins"][0]
    with pytest.raises(DDLRejected, match="not allowed"):
        metric_view_doc_tables(parsed.doc)


def test_check_top_level_keys_names_the_unknown_key():
    with pytest.raises(DDLRejected, match="foo"):
        check_top_level_keys({"version": 1.1, "source": "a.b.c", "foo": 1})


# --- function allowlist ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "expr",
    [
        "cat.sch.my_fn(amount)",
        "main.default.lower(name)",
        "my_udf(amount)",
        "pmod_custom(amount, 2)",
        "hash_udf(amount)",
    ],
)
def test_udfs_and_qualified_calls_are_refused(expr):
    with pytest.raises(DDLRejected, match="not allowed"):
        check_expression(expr, label="measure")


@pytest.mark.parametrize(
    "expr",
    [
        "date_trunc('month', order_date)",
        "coalesce(amount, 0)",
        "nvl2(amount, 1, 0)",
        "split_part(name, ',', 1)",
        "try_divide(SUM(amount), COUNT(*))",
        "MEASURE(total) / MEASURE(count_all)",
        "approx_count_distinct(customer_id)",
        "address.city",
        "CAST(amount AS DOUBLE)",
    ],
)
def test_builtin_functions_and_struct_access_are_allowed(expr):
    check_expression(expr, label="measure")


def test_function_violations_name_the_qualified_call_and_the_udf():
    from sqlglot import parse_one

    assert function_violations(parse_one("cat.sch.fn(x) + my_udf(y)", read="databricks"))
    assert function_violations(parse_one("date_trunc('month', d)", read="databricks")) == []


# --- materialization block -------------------------------------------------------------------


def _with_materialization(**block):
    doc = _doc()
    doc["materialization"] = {
        "schedule": "CRON '0 15 7 * * ?' AT TIME ZONE 'UTC'",
        "mode": "relaxed",
        "materialized_views": [
            {"name": "grain_1", "type": "aggregated", "dimensions": ["region"], "measures": ["total"]}
        ],
    }
    doc["materialization"].update(block)
    return doc


def test_a_well_formed_materialization_block_is_accepted():
    assert metric_view_doc_tables(_with_materialization()) == ["main.sales.orders"]


@pytest.mark.parametrize(
    "block, message",
    [
        ({"schedule": "every 0 hours"}, "schedule must be"),
        ({"schedule": "every 1 hours"}, "refreshes 24 times a day"),
        ({"schedule": "tomorrow"}, "schedule must be"),
        ({"mode": "strict"}, "mode must be"),
        ({"extra": 1}, "Unknown materialization key"),
    ],
)
def test_bad_schedule_mode_and_unknown_keys_are_refused(block, message):
    with pytest.raises(DDLRejected, match=message):
        validate_materialization(_with_materialization(**block))


def test_too_many_refreshes_are_capped_by_the_planner_config():
    with pytest.raises(DDLRejected, match="limit is 2"):
        validate_materialization(
            _with_materialization(schedule="every 6 hours"), planner_config={"max_refreshes_per_day": "2"}
        )


@pytest.mark.parametrize(
    "view, message",
    [
        ({"name": "grain 1"}, "simple identifier"),
        ({"type": "bogus"}, "type must be"),
        ({"dimensions": ["nope"]}, "not defined"),
        ({"measures": ["nope"]}, "not defined"),
        ({"surprise": True}, "unknown key"),
    ],
)
def test_materialized_view_names_types_and_references_are_checked(view, message):
    doc = _with_materialization()
    doc["materialization"]["materialized_views"][0].update(view)
    with pytest.raises(DDLRejected, match=message):
        validate_materialization(doc)


def test_too_many_materialized_views_are_refused():
    doc = _with_materialization()
    doc["materialization"]["materialized_views"] = [
        {"name": f"grain_{i}", "type": "aggregated", "measures": ["total"]} for i in range(4)
    ]
    with pytest.raises(DDLRejected, match="materialized views"):
        validate_materialization(doc)


# --- references and the metadata-only rule ---------------------------------------------------


def test_a_measure_composed_from_a_missing_measure_is_refused():
    doc = _doc()
    doc["measures"] = [doc["measures"][1]]
    assert reference_errors(doc)
    with pytest.raises(DDLRejected, match="MEASURE\\(total\\)"):
        metric_view_doc_tables(doc)


def test_a_window_ordered_by_a_non_dimension_is_refused():
    doc = _doc()
    doc["measures"][0]["window"] = [{"order": "nope", "range": "trailing 7 day"}]
    assert reference_errors(doc)


def test_metadata_edits_and_removal_of_an_unreferenced_measure_are_not_structural():
    stored = _doc()
    edited = deepcopy(stored)
    edited["comment"] = "Orders"
    edited["measures"][0].update(display_name="Revenue", synonyms=["sales"], format={"type": "currency"})
    edited["measures"] = [edited["measures"][0]]
    assert structural_edit_violations(stored, edited) == []


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d["measures"][0].update(expr="SUM(amount) + 1"),
        lambda d: d["measures"].append({"name": "added", "expr": "COUNT(*)"}),
        lambda d: d.update(source="main.sales.other"),
        lambda d: d.update(joins=[{"name": "r", "source": "main.sales.regions", "on": "a = b"}]),
        lambda d: d.update(filter="amount > 0"),
        lambda d: d["measures"][0].update(window=[{"order": "region"}]),
        lambda d: d.update(materialization={"schedule": "every 6 hours", "materialized_views": []}),
        lambda d: d["measures"][0].update(name="renamed"),
    ],
)
def test_structural_changes_are_detected(change):
    stored = _doc()
    edited = deepcopy(stored)
    change(edited)
    assert structural_edit_violations(stored, edited)


# --- routes: owner edits ---------------------------------------------------------------------


def test_owner_metadata_only_edit_is_allowed(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["comment"] = "Orders view"
    edited["measures"][0].update(display_name="Revenue")
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d["measures"].append({"name": "added", "expr": "COUNT(*)"}),
        lambda d: d.update(source="main.sales.orders_v2"),
        lambda d: d.update(joins=[{"name": "r", "source": "main.sales.regions", "on": "source.region = r.region"}]),
        lambda d: d.update(
            materialization={
                "schedule": "every 6 hours",
                "mode": "relaxed",
                "materialized_views": [
                    {"name": "grain_1", "type": "aggregated", "dimensions": ["region"], "measures": ["total"]}
                ],
            }
        ),
    ],
)
def test_owner_structural_edit_is_refused_with_the_regenerate_message(wf2, change):
    _with_stored(wf2, _doc())
    edited = _doc()
    change(edited)
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert resp.json()["detail"] == OWNER_STRUCTURE_MSG
    assert SPLog.sp_statements() == []


def test_owner_may_remove_an_unreferenced_measure(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["measures"] = [edited["measures"][0]]
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text


def test_owner_removal_of_a_measure_a_composed_measure_uses_is_refused_with_a_reason(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["measures"] = [edited["measures"][1]]
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 400
    assert "MEASURE(total)" in resp.json()["detail"]


def test_owner_removal_of_a_dimension_a_materialization_grain_uses_is_refused(wf2):
    doc = _with_materialization()
    doc["dimensions"] = []  # the grain still names region
    _with_stored(wf2, _with_materialization())
    edited = deepcopy(doc)
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 400
    assert "region" in resp.json()["detail"]
    assert SPLog.sp_statements() == []


def test_an_owner_cannot_smuggle_a_udf_in_as_a_metadata_edit(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["measures"][0]["display_name"] = "cat.sch.fn(amount)"
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text  # display_name is text, not SQL: stored as metadata


# --- routes: admin edits and defense in depth ------------------------------------------------


def test_admin_structural_edit_is_allowed_and_becomes_the_approved_structure(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["measures"].append({"name": "orders", "expr": "COUNT(*)"})
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200, resp.text
    update = [(sql, params) for sql, params in wf2.rec.sql if "approved_ddl" in sql]
    assert update and update[0][1][-2] == _ddl(edited)


def test_owner_edit_leaves_the_approved_structure_untouched(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["comment"] = "x"
    wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-owner"))
    assert not [sql for sql, _ in wf2.rec.sql if "approved_ddl" in sql]


@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda d: d.update(parameters=[{"name": "p", "type": "string"}]), "parameters are not allowed"),
        (lambda d: d.update(surprise=1), "Unknown top-level key"),
        (lambda d: d["measures"][0].update(expr="cat.sch.fn(amount)"), "not allowed"),
        (lambda d: d["measures"][0].update(expr="my_udf(amount)"), "not allowed"),
    ],
)
def test_admin_edits_are_still_checked_by_the_strict_rules(wf2, mutate, message):
    _with_stored(wf2, _doc())
    edited = _doc()
    mutate(edited)
    resp = wf2.put("/mv/7/ddl", json={"ddl": _ddl(edited)}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert message in resp.json()["detail"]


def test_admin_duplicate_key_is_refused(wf2):
    _with_stored(wf2, _doc())
    body = "version: 1.1\nsource: main.sales.orders\ncomment: a\ncomment: b\n"
    ddl = f"CREATE OR REPLACE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$\n{body}$$"
    resp = wf2.put("/mv/7/ddl", json={"ddl": ddl}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert "duplicate key" in resp.json()["detail"]


# --- routes: create with the approved structure ----------------------------------------------


def test_owner_create_of_a_metadata_only_edit_is_allowed(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["measures"][0]["display_name"] = "Revenue"
    wf2.rec.mv = dict(wf2.rec.mv, ddl=_ddl(edited))
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 200, resp.text


def test_owner_create_of_a_structural_difference_is_refused_before_any_sp_statement(wf2):
    _with_stored(wf2, _doc())
    edited = _doc()
    edited["measures"][0]["expr"] = "SUM(amount) * 9"
    wf2.rec.mv = dict(wf2.rec.mv, ddl=_ddl(edited))
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert resp.json()["detail"] == OWNER_STRUCTURE_MSG
    assert SPLog.sp_statements() == []


def test_owner_create_without_an_approved_structure_is_refused(wf2):
    _with_stored(wf2, _doc(), approved_ddl=None)
    resp = wf2.post("/mv/create", json={"mv_status_id": 7}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403
    assert SPLog.sp_statements() == []


# --- schedule override -----------------------------------------------------------------------


def _scheduled_row(wf2):
    doc = _doc()
    doc["measures"] = [doc["measures"][0]]
    plan = {
        "materialization": {
            "schedule": "every 6 hours",
            "mode": "relaxed",
            "materialized_views": [
                {"name": "grain_1", "type": "aggregated", "dimensions": ["region"], "measures": ["total"]}
            ],
        },
        "schedule": "every 6 hours",
        "rationale": [],
    }
    import json

    _with_stored(wf2, doc, materialization_plan=json.dumps(plan))


def test_schedule_override_is_admin_only(wf2):
    _scheduled_row(wf2)
    resp = wf2.put("/mv/7/schedule", json={"schedule": "every 6 hours"}, headers=auth_headers("tok-owner"))
    assert resp.status_code == 403


def test_schedule_override_is_capped_and_revalidated_for_admins(wf2):
    _scheduled_row(wf2)
    resp = wf2.put("/mv/7/schedule", json={"schedule": "every 1 hours"}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 400
    assert "refreshes" in resp.json()["detail"]
    assert not [s for s, _ in wf2.rec.sql if "materialization_plan" in s]


def test_schedule_override_by_admin_writes_the_approved_structure(wf2):
    _scheduled_row(wf2)
    cron = "CRON '0 15 7 * * ?' AT TIME ZONE 'UTC'"
    resp = wf2.put("/mv/7/schedule", json={"schedule": cron}, headers=auth_headers("tok-admin"))
    assert resp.status_code == 200, resp.text
    update = [params for sql, params in wf2.rec.sql if "materialization_plan = %s::jsonb" in sql]
    assert update and cron in update[0][0]
    assert update[0][2] == update[0][0]  # approved_ddl follows the rewritten DDL


# --- generation: UDFs are never mined or emitted ---------------------------------------------


def test_a_udf_inside_an_aggregate_is_skipped_with_the_reason():
    prof = extract_spjg(parse_query("SELECT region, SUM(my_udf(amount)) AS s FROM cat.sch.orders GROUP BY region"))
    reasons = [reason for _snippet, reason in prof.skipped_measures]
    assert REASON_UDF_OR_UNSUPPORTED_FUNCTION in reasons
    assert not [f for f in prof.feature_vector if f.startswith("A:func(SUM,")]


def test_a_qualified_function_inside_an_aggregate_is_skipped():
    prof = extract_spjg(parse_query("SELECT region, SUM(cat.sch.fn(amount)) AS s FROM cat.sch.orders GROUP BY region"))
    assert REASON_UDF_OR_UNSUPPORTED_FUNCTION in [reason for _s, reason in prof.skipped_measures]


def test_a_builtin_inside_an_aggregate_is_still_mined():
    prof = extract_spjg(parse_query("SELECT region, SUM(coalesce(amount, 0)) AS s FROM cat.sch.orders GROUP BY region"))
    assert REASON_UDF_OR_UNSUPPORTED_FUNCTION not in [reason for _s, reason in prof.skipped_measures]


def test_generation_drops_udf_measures_and_composed_measures_that_use_them():
    doc = {
        "version": 1.1,
        "source": "main.sales.orders",
        "measures": [
            {"name": "bad", "expr": "SUM(my_udf(amount))"},
            {"name": "ratio", "expr": "MEASURE(bad) / COUNT(*)"},
            {"name": "good", "expr": "SUM(amount)"},
        ],
        "materialization": {
            "schedule": "every 6 hours",
            "materialized_views": [{"name": "grain_1", "type": "aggregated", "measures": ["good"]}],
        },
    }
    out = _validate_yaml_doc(doc)
    assert [m["name"] for m in out["measures"]] == ["good"]
    assert "materialization" not in out


def test_check_expression_still_refuses_subqueries_with_the_udf_rules_in_place():
    with pytest.raises(DDLRejected):
        check_expression("(SELECT 1)", label="measure")


def test_workflow_routes_import_the_strict_checks():
    assert workflow_module.structural_edit_violations is structural_edit_violations
