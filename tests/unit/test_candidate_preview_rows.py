"""Regeneration reuses the caller's live preview row, and live previews per candidate are capped."""

import pytest
from fastapi import HTTPException

import app.backend.routes.workflow as workflow_module


def test_own_preview_row_is_looked_up_per_caller_and_live_statuses(monkeypatch):
    seen = {}

    def fake_fetch_one(sql, params=None):
        seen["sql"] = sql
        seen["params"] = params
        return {"id": 42, "mv_name": "main.metric_views.sales"}

    monkeypatch.setattr(workflow_module, "fetch_one", fake_fetch_one)
    row = workflow_module._own_preview_row(7, None, "alice@example.com")

    assert row["id"] == 42
    assert seen["params"] == (7, "alice@example.com")
    assert "candidate_id = %s" in seen["sql"]
    assert "created_by = %s" in seen["sql"]
    assert "('PREVIEWING', 'GENERATION_FAILED')" in seen["sql"]


def test_group_regeneration_keys_on_the_group_id(monkeypatch):
    seen = {}
    monkeypatch.setattr(
        workflow_module, "fetch_one", lambda sql, params=None: seen.update(sql=sql, params=params) or None
    )
    assert workflow_module._own_preview_row(None, "grp-1", "alice@example.com") is None
    assert "group_id = %s" in seen["sql"]
    assert seen["params"] == ("grp-1", "alice@example.com")


def test_preview_cap_refuses_a_new_row_with_429(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_one", lambda sql, params=None: {"n": 10})
    with pytest.raises(HTTPException) as info:
        workflow_module._check_preview_row_cap(7, None)
    assert info.value.status_code == 429
    assert "10 live previews" in info.value.detail


def test_preview_cap_allows_the_row_below_the_limit(monkeypatch):
    monkeypatch.setattr(workflow_module, "fetch_one", lambda sql, params=None: {"n": 9})
    workflow_module._check_preview_row_cap(7, None)


def test_regeneration_does_not_count_its_own_name_as_taken(monkeypatch):
    # Row 42 already holds "sales". Without the exclusion the regeneration would take "sales_2" and
    # would keep consuming a new suffix on every retry.
    rows = {"main.metric_views.sales": [{"id": 42, "status": "PREVIEWING"}]}

    def fake_active(name, *, exclude_id=None):
        return [r for r in rows.get(name, []) if r["id"] != exclude_id]

    monkeypatch.setattr(workflow_module, "_active_rows_named", fake_active)
    monkeypatch.setattr(workflow_module, "_uc_object_exists", lambda executor, fqn: False)

    assert workflow_module._free_view_name(None, "main.metric_views.sales", own_row_id=42) == (
        "main.metric_views.sales"
    )
    assert workflow_module._free_view_name(None, "main.metric_views.sales") == "main.metric_views.sales_2"


def test_name_exhaustion_is_reported_as_409(monkeypatch):
    monkeypatch.setattr(workflow_module, "_active_rows_named", lambda name, *, exclude_id=None: [{"id": 1}])
    monkeypatch.setattr(workflow_module, "_uc_object_exists", lambda executor, fqn: False)
    with pytest.raises(HTTPException) as info:
        workflow_module._free_view_name(None, "main.metric_views.sales")
    assert info.value.status_code == 409


# ---- Duplicate create claim ----


def test_a_live_create_claim_refuses_a_second_create(monkeypatch):
    seen = {}

    def fake_fetch_val(sql, params=None):
        seen["sql"], seen["params"] = sql, params
        return 1

    monkeypatch.setattr(workflow_module, "fetch_val", fake_fetch_val)
    assert workflow_module._create_claim_is_live(7) is True
    assert "status_changed_at" in seen["sql"] and "make_interval(mins" in seen["sql"]
    assert seen["params"] == (7, workflow_module.CREATE_CLAIM_WINDOW_MINUTES) == (7, 30)


def test_a_claim_older_than_the_window_is_stale_and_can_be_taken(monkeypatch):
    # The SQL decides staleness; a claim outside the 30 minute window matches no row.
    monkeypatch.setattr(workflow_module, "fetch_val", lambda sql, params=None: None)
    assert workflow_module._create_claim_is_live(7) is False
    assert workflow_module._claim_mv_for_create(7) is False


def test_the_claim_is_one_atomic_update_that_skips_a_live_claim(monkeypatch):
    seen = {}

    def fake_fetch_val(sql, params=None):
        seen["sql"] = sql
        return 7

    monkeypatch.setattr(workflow_module, "fetch_val", fake_fetch_val)
    assert workflow_module._claim_mv_for_create(7) is True
    assert seen["sql"].lstrip().startswith("UPDATE")
    assert "status_changed_at = NOW()" in seen["sql"] and "RETURNING id" in seen["sql"]


# ---- Name exhaustion by one user ----


def test_one_user_cannot_hold_more_than_25_live_previews_across_candidates(monkeypatch):
    def fake_fetch_one(sql, params=None):
        return {"n": 25} if "created_by" in sql else {"n": 0}

    monkeypatch.setattr(workflow_module, "fetch_one", fake_fetch_one)
    with pytest.raises(HTTPException) as info:
        workflow_module._check_preview_row_cap(7, None, "alice@example.com")
    assert info.value.status_code == 429
    assert "25 live metric view previews" in info.value.detail


def test_a_user_below_the_per_user_cap_can_still_add_a_preview(monkeypatch):
    def fake_fetch_one(sql, params=None):
        return {"n": 24} if "created_by" in sql else {"n": 0}

    monkeypatch.setattr(workflow_module, "fetch_one", fake_fetch_one)
    workflow_module._check_preview_row_cap(7, None, "alice@example.com")


def test_stale_previews_stop_reserving_their_name(monkeypatch):
    seen = {}

    def fake_fetch_all(sql, params=None):
        seen["sql"], seen["params"] = sql, params
        return []

    monkeypatch.setattr(workflow_module, "fetch_all", fake_fetch_all)
    assert workflow_module._active_rows_named("main.metric_views.sales") == []
    assert "NOT (status IN ('PREVIEWING', 'GENERATION_FAILED')" in seen["sql"]
    assert workflow_module.PREVIEW_NAME_RESERVATION_DAYS == 7
    assert seen["params"] == ("main.metric_views.sales", 7)


def test_a_name_held_only_by_a_stale_preview_is_free_to_use(monkeypatch):
    # The name is checked through _active_rows_named, which the database filters by age. A query that returns no
    # row for it leaves the name free, so the suffix is not consumed.
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(workflow_module, "_uc_object_exists", lambda executor, fqn: False)
    assert workflow_module._free_view_name(None, "main.metric_views.sales") == "main.metric_views.sales"


# ---- Measure token key loaded by the app ----


def test_the_app_loads_the_token_key_from_discovery_config_once(monkeypatch):
    from app.backend import db
    from src import measure_tokens

    reads = []
    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", None)
    monkeypatch.setattr(db, "fetch_val", lambda sql, params=None: reads.append(sql) or "stored-key")
    assert db.ensure_measure_token_key_loaded() is True
    assert measure_tokens.measure_token_key_is_set() is True
    assert db.ensure_measure_token_key_loaded() is True
    assert len(reads) == 1 and "token_key" in reads[0]


def test_a_missing_token_key_is_logged_not_raised(monkeypatch):
    from app.backend import db
    from src import measure_tokens

    monkeypatch.setattr(measure_tokens, "_TOKEN_KEY", None)
    monkeypatch.setattr(db, "fetch_val", lambda sql, params=None: None)
    assert db.ensure_measure_token_key_loaded() is False
    assert measure_tokens.measure_token_key_is_set() is False
