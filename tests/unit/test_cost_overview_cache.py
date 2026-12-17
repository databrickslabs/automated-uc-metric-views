from fastapi import BackgroundTasks

from app.backend.routes import cost as cost_module
from tests.unit.identity_helpers import make_request, run_handler


def test_get_cost_overview_returns_cached_payload_without_queueing_refresh(monkeypatch, identities):
    document = {
        "payload": {
            "summary": {
                "period_days": 30,
                "total_spend_usd": 10.0,
                "total_estimated_value_usd": 20.0,
                "net_value_usd": 10.0,
                "cached_at": "2026-04-16 10:00:00",
            },
            "categories": {},
            "details": {},
        },
        "meta": {
            "cache_key": "cost_overview",
            "period_days": 30,
            "has_data": True,
            "refresh_status": "IDLE",
            "refreshing": False,
            "stale": False,
            "cached_at": "2026-04-16 10:00:00",
            "last_error": None,
            "refresh_started_at": None,
            "refresh_finished_at": "2026-04-16 10:00:00",
        },
    }
    monkeypatch.setattr(cost_module, "_get_cost_overview_document", lambda days: document)
    monkeypatch.setattr(
        cost_module,
        "queue_cached_refresh",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("should not queue refresh")),
    )

    result = run_handler(
        cost_module.get_cost_overview(background_tasks=BackgroundTasks(), request=make_request("tok-other"), days=30)
    )

    assert result["summary"]["total_spend_usd"] == 10.0
    assert result["meta"]["has_data"] is True
    assert result["meta"]["refreshing"] is False
    assert result["meta"]["cached_at"] == "2026-04-16 10:00:00"


def test_get_cost_overview_queues_background_refresh_on_cache_miss(monkeypatch, identities):
    documents = iter(
        [
            {
                "payload": cost_module._default_cost_overview(30),
                "meta": {
                    "cache_key": "cost_overview",
                    "period_days": 30,
                    "has_data": False,
                    "refresh_status": "IDLE",
                    "refreshing": False,
                    "stale": True,
                    "cached_at": None,
                    "last_error": None,
                    "refresh_started_at": None,
                    "refresh_finished_at": None,
                },
            },
            {
                "payload": cost_module._default_cost_overview(30),
                "meta": {
                    "cache_key": "cost_overview",
                    "period_days": 30,
                    "has_data": False,
                    "refresh_status": "RUNNING",
                    "refreshing": True,
                    "stale": True,
                    "cached_at": None,
                    "last_error": None,
                    "refresh_started_at": "2026-04-16 10:00:00",
                    "refresh_finished_at": None,
                },
            },
        ]
    )
    calls = {"queued": 0}
    monkeypatch.setattr(cost_module, "_get_cost_overview_document", lambda days: next(documents))
    monkeypatch.setattr(
        cost_module,
        "queue_cached_refresh",
        lambda *args, **kwargs: calls.__setitem__("queued", calls["queued"] + 1) or True,
    )

    result = run_handler(
        cost_module.get_cost_overview(background_tasks=BackgroundTasks(), request=make_request("tok-other"), days=30)
    )

    assert calls["queued"] == 1
    assert result["meta"]["has_data"] is False
    assert result["meta"]["refreshing"] is True
    assert result["summary"]["period_days"] == 30


def test_trigger_cost_refresh_returns_immediate_status(monkeypatch):
    monkeypatch.setattr(cost_module, "queue_cached_refresh", lambda *args, **kwargs: True)
    monkeypatch.setattr(
        cost_module,
        "_get_cost_overview_document",
        lambda days: {
            "payload": cost_module._default_cost_overview(days),
            "meta": {
                "cache_key": "cost_overview",
                "period_days": days,
                "has_data": True,
                "refresh_status": "RUNNING",
                "refreshing": True,
                "stale": True,
                "cached_at": "2026-04-16 10:00:00",
                "last_error": None,
                "refresh_started_at": "2026-04-16 10:05:00",
                "refresh_finished_at": "2026-04-16 10:00:00",
            },
        },
    )

    result = run_handler(cost_module.trigger_cost_refresh(background_tasks=BackgroundTasks(), days=30))

    assert result == {
        "queued": True,
        "refreshing": True,
        "has_data": True,
        "stale": True,
        "cached_at": "2026-04-16 10:00:00",
        "last_error": None,
    }
