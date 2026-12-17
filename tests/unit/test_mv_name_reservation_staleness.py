"""A preview reserves its name for 7 days from its last status change, not from its creation.

There is no database in the unit suite, so these tests check the SQL the routes send: the staleness predicate
uses GREATEST(created_at, COALESCE(status_changed_at, created_at)), and every write that moves a row into a
preview state (the DDL edit and schedule revalidation, validate, and a failed catalog check) stamps
status_changed_at.
"""

import inspect
import re

import app.backend.routes.workflow as workflow_module


def _captured_active_rows_sql(monkeypatch):
    seen = {}

    def fake_fetch_all(sql, params=None):
        seen["sql"], seen["params"] = sql, params
        return []

    monkeypatch.setattr(workflow_module, "fetch_all", fake_fetch_all)
    workflow_module._active_rows_named("main.metric_views.sales")
    return seen["sql"]


def test_staleness_is_measured_from_the_later_of_creation_and_last_status_change(monkeypatch):
    sql = _captured_active_rows_sql(monkeypatch)
    assert "GREATEST(created_at, COALESCE(status_changed_at, created_at)) < NOW() - make_interval(days => %s)" in sql


def test_an_old_row_moved_into_a_preview_state_still_reserves_its_name(monkeypatch):
    # The predicate is the only age test, so a row whose last change is recent is never treated as stale.
    sql = _captured_active_rows_sql(monkeypatch)
    assert "created_at < NOW() - make_interval" not in sql
    assert "status_changed_at" in sql


def test_revalidate_sql_stamps_status_changed_at_on_every_edit():
    # Every DDL or schedule edit is a write, so an owner who keeps editing a preview keeps its name reserved.
    revalidate = workflow_module._REVALIDATE_SQL
    assert re.search(r"status_changed_at = NOW\(\)$", revalidate)


def test_the_ddl_edit_and_the_schedule_update_both_use_the_stamping_revalidate_sql():
    for fn in (workflow_module._update_ddl, workflow_module._update_materialization_schedule):
        assert "_REVALIDATE_SQL" in inspect.getsource(fn), fn.__name__


def test_validate_records_status_changed_at_with_its_status():
    source = inspect.getsource(workflow_module._execute_validate_mv_core)
    assert "status = %s, status_changed_at = NOW()" in source


def test_a_failed_catalog_check_stamps_status_changed_at():
    source = inspect.getsource(workflow_module._execute_create_mv)
    assert "status = 'GENERATION_FAILED', status_changed_at = NOW()" in source


def test_the_reservation_window_is_still_seven_days():
    assert workflow_module.PREVIEW_NAME_RESERVATION_DAYS == 7
