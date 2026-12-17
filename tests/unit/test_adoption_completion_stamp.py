"""GET /api/adoption/status reports when the adoption job last completed, including runs that found zero reads.

The adoption job writes discovery_config "adoption_last_completed_at" at the end of every successful run. The
endpoint returns that stamp and falls back to MAX(mv_usage_daily.refreshed_at) for runs that have no stamp."""

import re
from pathlib import Path

from app.backend.routes import adoption as adoption_routes
from src.adoption import ADOPTION_LAST_COMPLETED_KEY

REPO = Path(__file__).resolve().parents[2]
ADOPTION_NOTEBOOK = (REPO / "app/notebooks/refresh_mv_adoption.py").read_text(encoding="utf-8")


class _Store:
    def __init__(self, *, stamp=None, max_refreshed=None):
        self.stamp = stamp
        self.max_refreshed = max_refreshed
        self.sql = []

    def fetch_val(self, sql, params=None):
        self.sql.append(sql)
        if params and params[0] == ADOPTION_LAST_COMPLETED_KEY:
            return self.stamp
        if "MAX(refreshed_at)" in sql:
            return self.max_refreshed
        return None


def _squash(text: str) -> str:
    """Source text without whitespace, so the checks do not depend on how a statement is wrapped."""
    return re.sub(r"\s+", "", text)


def _status(monkeypatch, store):
    monkeypatch.setattr(adoption_routes, "resolve_adoption_job_id", lambda: None)
    monkeypatch.setattr(adoption_routes, "fetch_val", store.fetch_val)
    return adoption_routes.get_adoption_status(request=None)


def test_key_is_the_documented_name():
    assert ADOPTION_LAST_COMPLETED_KEY == "adoption_last_completed_at"


def test_stamp_is_reported_when_the_last_run_read_nothing(monkeypatch):
    # MAX(refreshed_at) is null after a zero-read run; the stamp still shows the completion time.
    store = _Store(stamp="2026-10-24T06:04:12+00:00", max_refreshed=None)
    payload = _status(monkeypatch, store)
    assert payload["last_refreshed_at"] == "2026-10-24T06:04:12+00:00"


def test_stamp_wins_over_an_older_usage_refresh(monkeypatch):
    store = _Store(stamp="2026-10-24T06:04:12+00:00", max_refreshed="2026-10-20 06:00:00")
    payload = _status(monkeypatch, store)
    assert payload["last_refreshed_at"] == "2026-10-24T06:04:12+00:00"


def test_falls_back_to_the_usage_refresh_when_no_stamp_exists(monkeypatch):
    store = _Store(stamp=None, max_refreshed="2026-10-20 06:00:00")
    payload = _status(monkeypatch, store)
    assert payload["last_refreshed_at"] == "2026-10-20 06:00:00"


def test_no_stamp_and_no_usage_refresh_is_null(monkeypatch):
    payload = _status(monkeypatch, _Store())
    assert payload["last_refreshed_at"] is None


def test_notebook_writes_the_stamp_on_the_successful_path_only():
    code = _squash(ADOPTION_NOTEBOOK)
    write = code.index(_squash("(ADOPTION_LAST_COMPLETED_KEY, datetime.now(timezone.utc)"))
    exit_call = code.index(_squash("dbutils.notebook.exit(json.dumps({"))
    cache_mark = code.index(_squash("mark_impact_cache_stale_sql(S)"))
    assert cache_mark < write < exit_call
    assert "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value" in ADOPTION_NOTEBOOK
    assert "ADOPTION_LAST_COMPLETED_KEY," in ADOPTION_NOTEBOOK
