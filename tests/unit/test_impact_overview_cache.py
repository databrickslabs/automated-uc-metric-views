from fastapi import BackgroundTasks

from app.backend.routes import impact as impact_module
from tests.unit.identity_helpers import make_request, run_handler


def test_get_mv_impact_returns_cached_payload_without_queueing_refresh(monkeypatch, identities):
    document = {
        "payload": {
            "summary": {
                "total_mvs": 3,
                "total_compute_saved_sec": 42.0,
                "total_queries_accelerated": 12,
                "total_unique_users": 4,
                "best_speedup_mv": "main.sales.orders_mv",
                "best_speedup_factor": 3.1,
                "total_materialization_cost_dbus": 2.5,
                "total_materialization_cost_usd": 1.2,
                "cached_at": "2026-04-16 10:00:00",
            },
            "details": [],
        },
        "meta": {
            "cache_key": "mv_impact",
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
    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: document)
    monkeypatch.setattr(
        impact_module,
        "queue_cached_refresh",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("should not queue refresh")),
    )

    result = run_handler(
        impact_module.get_mv_impact(background_tasks=BackgroundTasks(), request=make_request("tok-admin"))
    )

    assert result["summary"]["total_mvs"] == 3
    assert result["meta"]["has_data"] is True
    assert result["meta"]["refreshing"] is False


def test_get_mv_impact_queues_background_refresh_on_cache_miss(monkeypatch, identities):
    documents = iter(
        [
            {
                "payload": impact_module._default_mv_impact_payload(30),
                "meta": {
                    "cache_key": "mv_impact",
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
                "payload": impact_module._default_mv_impact_payload(30),
                "meta": {
                    "cache_key": "mv_impact",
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
    monkeypatch.setattr(impact_module, "_get_mv_impact_document", lambda: next(documents))
    monkeypatch.setattr(
        impact_module,
        "queue_cached_refresh",
        lambda *args, **kwargs: calls.__setitem__("queued", calls["queued"] + 1) or True,
    )

    result = run_handler(
        impact_module.get_mv_impact(background_tasks=BackgroundTasks(), request=make_request("tok-admin"))
    )

    assert calls["queued"] == 1
    assert result["meta"]["has_data"] is False
    assert result["meta"]["refreshing"] is True
    assert result["summary"]["total_mvs"] == 0
