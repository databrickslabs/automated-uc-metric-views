"""App-side background group naming: scheduling, Lakebase claims, guarded writes, failure cool-down."""

import json
import re

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.backend.group_naming as naming
import app.backend.routes.workflow as workflow_module


def _row(group_id, source="fallback", name="Mechanical name", claimed=None):
    return {
        "group_id": group_id,
        "naming_source": source,
        "display_name": name,
        "description": "Deterministic description.",
        "naming_claimed_at": claimed,
        "source_tables": ["main.sales.orders"],
        "dimensions": ["region"],
        "measures": ["SUM,amount"],
        "composed_components": {},
        "example_sql": "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region",
    }


class FakeLakebase:
    """Just enough of the claim, select and guarded UPDATE statements used by app.backend.group_naming."""

    def __init__(self, rows):
        self.rows = {r["group_id"]: dict(r) for r in rows}

    def fetch_all(self, sql, params=None):
        text = " ".join(sql.split())
        if text.startswith("UPDATE") and "SET display_name" in text:
            display, description, source, gid, expected = params
            row = self.rows.get(gid)
            if row and row["naming_source"] == expected:
                row.update(
                    display_name=display,
                    description=description or row["description"],
                    naming_source=source,
                    naming_claimed_at=None,
                )
                return [{"group_id": gid}]
            return []
        if text.startswith("UPDATE") and "RETURNING group_id" in text:
            claimed = []
            for gid in params[0]:
                row = self.rows.get(gid)
                if row and row["naming_source"] == params[1] and row["naming_claimed_at"] is None:
                    row["naming_claimed_at"] = "now"
                    claimed.append({"group_id": gid})
            return claimed
        if text.startswith("SELECT"):
            return [dict(self.rows[g]) for g in params[0] if g in self.rows]
        raise AssertionError(f"unexpected fetch: {text}")

    def execute(self, sql, params=None):
        text = " ".join(sql.split())
        if "SET naming_claimed_at = NULL" in text:
            ids, expected = params
            for gid in ids:
                row = self.rows.get(gid)
                if row and row["naming_source"] == expected:
                    row["naming_claimed_at"] = None
        else:
            raise AssertionError(f"unexpected execute: {text}")


class FakeLLM:
    def __init__(self, reply=None, error=None, on_call=None):
        self.prompts = []
        self._reply = reply
        self._error = error
        self._on_call = on_call

    def generate(self, prompt, temperature=None, max_tokens=None, **kwargs):
        self.prompts.append(prompt)
        if self._on_call:
            self._on_call()
        if self._error:
            raise self._error
        if self._reply:
            return self._reply(prompt)
        ids = re.findall(r'group_id="([^"]+)"', prompt)
        return json.dumps(
            [{"group_id": gid, "name": f"Named group {gid}", "description": f"Business view for {gid}."} for gid in ids]
        )


class FakeBackgroundTasks:
    def __init__(self):
        self.tasks = []

    def add_task(self, func, *args, **kwargs):
        self.tasks.append((func, args, kwargs))


@pytest.fixture(autouse=True)
def _reset_state():
    with naming._STATE_LOCK:
        naming._INFLIGHT.clear()
        naming._COOLDOWN_UNTIL.clear()
    yield
    with naming._STATE_LOCK:
        naming._INFLIGHT.clear()
        naming._COOLDOWN_UNTIL.clear()


def _install(monkeypatch, rows):
    db = FakeLakebase(rows)
    monkeypatch.setattr(naming, "fetch_all", db.fetch_all)
    monkeypatch.setattr(naming, "execute", db.execute)
    return db


def test_schedule_queues_only_fallback_groups_and_skips_named_ones(monkeypatch):
    _install(monkeypatch, [])
    tasks = FakeBackgroundTasks()
    rows = [_row("g1"), _row("g2", source="llm", name="Revenue by region"), _row("g3", source=None, name="Legacy")]

    queued = naming.schedule_group_naming(tasks, rows, make_llm=lambda: None)

    assert queued == ["g1"]
    assert len(tasks.tasks) == 1 and tasks.tasks[0][1] == (["g1"],)
    assert naming.schedule_group_naming(tasks, [_row("g2", source="llm")], make_llm=lambda: None) == []


def test_background_naming_writes_llm_names_and_flips_the_marker(monkeypatch):
    db = _install(monkeypatch, [_row("g1"), _row("g2", source="llm", name="Revenue by region")])
    llm = FakeLLM()

    named = naming.name_groups(["g1", "g2"], make_llm=lambda: llm)

    assert named == 1
    assert len(llm.prompts) == 1 and 'group_id="g2"' not in llm.prompts[0]
    assert db.rows["g1"]["display_name"] == "Named group g1"
    assert db.rows["g1"]["description"] == "Business view for g1."
    assert db.rows["g1"]["naming_source"] == "llm"
    assert db.rows["g1"]["naming_claimed_at"] is None
    assert db.rows["g2"]["display_name"] == "Revenue by region"


def test_names_are_sent_in_batches_of_six(monkeypatch):
    rows = [_row(f"g{i}") for i in range(13)]
    db = _install(monkeypatch, rows)
    llm = FakeLLM()

    named = naming.name_groups([f"g{i}" for i in range(13)], make_llm=lambda: llm)

    assert named == 13
    assert len(llm.prompts) == 3
    assert all(db.rows[f"g{i}"]["naming_source"] == "llm" for i in range(13))


def test_a_group_claimed_by_another_worker_is_not_named_twice(monkeypatch):
    db = _install(monkeypatch, [_row("g1", claimed="other-worker")])
    llm = FakeLLM()

    assert naming.name_groups(["g1"], make_llm=lambda: llm) == 0
    assert llm.prompts == []
    assert db.rows["g1"]["naming_source"] == "fallback"


def test_an_in_flight_group_in_this_process_is_skipped(monkeypatch):
    _install(monkeypatch, [_row("g1")])
    llm = FakeLLM()
    with naming._STATE_LOCK:
        naming._INFLIGHT.add("g1")

    assert naming.name_groups(["g1"], make_llm=lambda: llm) == 0
    assert llm.prompts == []
    assert naming._INFLIGHT == {"g1"}


def test_a_name_written_by_someone_else_is_never_overwritten(monkeypatch):
    db = _install(monkeypatch, [_row("g1")])

    def another_worker_names_it():
        db.rows["g1"].update(display_name="Named elsewhere", naming_source="llm")

    llm = FakeLLM(on_call=another_worker_names_it)

    assert naming.name_groups(["g1"], make_llm=lambda: llm) == 0
    assert db.rows["g1"]["display_name"] == "Named elsewhere"
    assert db.rows["g1"]["naming_source"] == "llm"


def test_llm_failure_releases_the_claim_and_cools_down_without_raising(monkeypatch):
    db = _install(monkeypatch, [_row("g1")])
    llm = FakeLLM(error=RuntimeError("gateway unavailable"))

    assert naming.name_groups(["g1"], make_llm=lambda: llm) == 0
    assert db.rows["g1"]["naming_source"] == "fallback"
    assert db.rows["g1"]["naming_claimed_at"] is None
    assert naming._INFLIGHT == set()

    tasks = FakeBackgroundTasks()
    assert naming.schedule_group_naming(tasks, [_row("g1")], make_llm=lambda: llm) == []


def test_unparseable_answer_leaves_the_group_on_its_fallback_name(monkeypatch):
    db = _install(monkeypatch, [_row("g1")])
    llm = FakeLLM(reply=lambda prompt: "Sorry, I cannot name these.")

    assert naming.name_groups(["g1"], make_llm=lambda: llm) == 0
    assert db.rows["g1"]["display_name"] == "Mechanical name"
    assert db.rows["g1"]["naming_source"] == "fallback"
    assert db.rows["g1"]["naming_claimed_at"] is None


def test_metric_views_list_queues_naming_only_for_fallback_rows(monkeypatch):
    rows = [_row("g1"), _row("g2", source="llm", name="Revenue by region")]
    queued = []
    monkeypatch.setattr(naming, "name_groups", lambda ids, *, make_llm, reserved=False: queued.append(list(ids)) or 0)
    monkeypatch.setattr(workflow_module, "fetch_all", lambda sql, params=None: [dict(r) for r in rows])
    monkeypatch.setattr(workflow_module, "fetch_val", lambda *a, **k: 2)

    app = FastAPI()
    app.include_router(workflow_module.router)
    resp = TestClient(app).get("/metric-views")

    assert resp.status_code == 200
    assert resp.json()["total"] == 2
    assert queued == [["g1"]]
