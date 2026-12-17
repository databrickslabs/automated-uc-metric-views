"""The app creates the Default pipeline from the bundle job and the Settings."""

import json
from types import SimpleNamespace

import pytest

from app.backend import discovery_pipelines as dp
from src.pipeline_jobs import template_fingerprint

TEMPLATE = {
    "name": "Automated UC Metric Views - discovery",
    "schedule": {"quartz_cron_expression": "0 15 4 * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"},
    "tasks": [{"task_key": "t", "notebook_task": {"notebook_path": "/n", "base_parameters": {}}}],
}


class _Jobs:
    def __init__(self, settings):
        self.settings = settings

    def get(self, job_id):
        return SimpleNamespace(settings=SimpleNamespace(as_dict=lambda: json.loads(json.dumps(self.settings))))


class _Db:
    def __init__(self, config=None, default=None):
        self.config = dict(config or {})
        self.default = default
        self.executed = []
        self.inserted = []

    def fetch_all(self, sql, params=None):
        return [{"key": k, "value": v} for k, v in self.config.items()]

    def fetch_one(self, sql, params=None):
        return self.default

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "discovery_config" in sql and params:
            self.config[params[0]] = "true"
        if sql.startswith(f"UPDATE {dp.S}.discovery_pipelines"):
            self.default = {**self.default, "job_id": params[0], "template_fingerprint": params[1]}

    def insert(self, table, sql, params=None, fetch="none"):
        self.inserted.append((table, sql, params))
        name, job_id, settings, cron, paused, fingerprint = params
        self.default = {
            "id": 1,
            "name": name,
            "job_id": job_id,
            "settings": json.loads(settings),
            "schedule_cron": cron,
            "paused": paused,
            "template_fingerprint": fingerprint,
        }


@pytest.fixture
def db(monkeypatch):
    fake = _Db()
    monkeypatch.setenv("DISCOVERY_JOB_ID", "42")
    for name in ("fetch_all", "fetch_one", "execute"):
        monkeypatch.setattr(dp, name, getattr(fake, name))
    monkeypatch.setattr(dp, "insert_with_generated_id", fake.insert)
    return fake


def test_default_is_created_from_the_settings_and_the_bundle_jobs_cron_paused(db):
    db.config = {"default_schema": "sales", "output_schema": "mv"}
    row = dp.ensure_default_pipeline(SimpleNamespace(jobs=_Jobs(TEMPLATE)))
    assert row["name"] == "Default" and row["job_id"] == 42
    assert row["settings"]["default_schema"] == "sales"
    assert "output_schema" not in row["settings"]
    assert (row["schedule_cron"], row["paused"]) == ("0 15 4 * * ?", True)
    assert row["template_fingerprint"] == template_fingerprint(TEMPLATE)
    assert "is_default" in db.inserted[0][1] and "TRUE" in db.inserted[0][1]


def test_a_job_without_a_schedule_gets_the_default_cron_paused():
    assert dp.initial_default_schedule({}) == ("0 0 3 * * ?", True)


def test_existing_default_follows_a_recreated_bundle_job(db):
    db.default = {"id": 1, "job_id": 7, "template_fingerprint": "old"}
    row = dp.ensure_default_pipeline(SimpleNamespace(jobs=_Jobs(TEMPLATE)))
    assert row["job_id"] == 42 and row["template_fingerprint"] == template_fingerprint(TEMPLATE)
    assert not db.inserted


def test_existing_default_up_to_date_is_left_alone(db):
    db.default = {"id": 1, "job_id": 42, "template_fingerprint": template_fingerprint(TEMPLATE)}
    dp.ensure_default_pipeline(SimpleNamespace(jobs=_Jobs(TEMPLATE)))
    assert db.executed == [] and db.inserted == []


def test_bootstrap_errors_are_logged_not_raised(db, caplog):
    class _Broken:
        def get(self, job_id):
            raise RuntimeError("jobs api down")

    with caplog.at_level("ERROR"):
        dp.bootstrap_pipelines(SimpleNamespace(jobs=_Broken()))
    assert "Discovery pipeline bootstrap failed" in caplog.text


def test_startup_starts_the_bootstrap_after_the_schema():
    from pathlib import Path

    main = (Path(__file__).resolve().parents[2] / "app/main.py").read_text(encoding="utf-8")
    assert main.index("ensure_schema()") < main.index("start_bootstrap_thread()")


def test_bootstrap_stores_the_wiring_and_syncs_the_pipeline_jobs(db, monkeypatch):
    stored, synced = [], []
    db.default = {"id": 1, "job_id": 42, "template_fingerprint": template_fingerprint(TEMPLATE)}
    monkeypatch.setattr(dp, "list_pipelines", lambda: [{"job_id": 42}, {"job_id": 77}, {"job_id": None}])
    monkeypatch.setattr(dp, "persist_job_ids", lambda ids: stored.append(list(ids)))
    monkeypatch.setattr(dp, "sync_all", lambda ws: synced.append(ws))
    ws = SimpleNamespace(jobs=_Jobs(TEMPLATE))
    dp.bootstrap_pipelines(ws)
    assert stored == [[42, 77]] and synced == [ws]


def test_a_template_change_alone_updates_the_default_fingerprint(db):
    db.default = {"id": 1, "job_id": 42, "template_fingerprint": "old"}
    row = dp.ensure_default_pipeline(SimpleNamespace(jobs=_Jobs(TEMPLATE)))
    assert row["template_fingerprint"] == template_fingerprint(TEMPLATE) and row["job_id"] == 42
