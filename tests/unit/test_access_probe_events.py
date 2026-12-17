"""The app's own source-access probes are recorded as access_probe statement events."""

import pytest
from fastapi import HTTPException

import app.backend.access as access
import app.backend.routes.workflow as workflow_module
from src.sql_executor import StatementApiError


def _patch_executor(monkeypatch, outcomes):
    """outcomes: table -> "ok:<statement id>" | "denied:<statement id>" | "denied-submit"."""

    class _Exec:
        def __init__(self, host, warehouse, token):
            pass

        def execute(self, sql, **kwargs):
            table = None
            for name, outcome in outcomes.items():
                if access.quote_fqn(name) in sql:
                    table = outcome
                    break
            if table == "denied-submit":
                raise StatementApiError(
                    status_code=403, response_text="PERMISSION_DENIED", statement_kind="select", statement_preview=sql
                )
            kind, _, sid = table.partition(":")
            if kind == "ok":
                return {"statement_id": sid}
            err = RuntimeError("PERMISSION_DENIED: you cannot select")
            err.statement_id = sid
            raise err

    monkeypatch.setattr("src.sql_executor.SQLExecutor", _Exec)
    monkeypatch.setattr("app.backend.auth.get_workspace_host", lambda: "https://host")
    monkeypatch.setattr("app.backend.auth.get_warehouse_id", lambda: "wh")


def test_every_probe_that_ran_is_recorded_including_refused_ones(monkeypatch):
    _patch_executor(
        monkeypatch,
        {
            "main.sales.orders": "ok:stmt-ok",
            "main.hr.secret": "denied:stmt-denied",
        },
    )
    recorded = []
    with pytest.raises(HTTPException) as err:
        access.enforce_source_read_access(
            ["main.sales.orders", "main.hr.secret"],
            token="tok-other",
            on_statement=lambda sid, phase: recorded.append((sid, phase)),
        )
    assert err.value.status_code == 403
    assert sorted(recorded) == [("stmt-denied", "access_probe"), ("stmt-ok", "access_probe")]


def test_a_refused_submission_has_no_statement_to_record(monkeypatch):
    _patch_executor(monkeypatch, {"main.hr.secret": "denied-submit"})
    recorded = []
    with pytest.raises(HTTPException):
        access.enforce_source_read_access(
            ["main.hr.secret"], token="tok-other", on_statement=lambda sid, phase: recorded.append(sid)
        )
    assert recorded == []


def test_access_without_a_recorder_still_decides(monkeypatch):
    _patch_executor(monkeypatch, {"main.sales.orders": "ok:stmt-ok"})
    assert access.enforce_source_read_access(["main.sales.orders"], token="tok-owner") == ["main.sales.orders"]


def test_probe_recorder_writes_an_access_probe_event_without_a_status_id(monkeypatch):
    calls = []
    monkeypatch.setattr(workflow_module, "_record_mv_statement_event", lambda **kwargs: calls.append(kwargs))
    workflow_module._access_probe_recorder(None)("stmt-probe", "access_probe")
    assert calls == [
        {
            "mv_status_id": None,
            "mv_name": "",
            "phase": "access_probe",
            "statement_id": "stmt-probe",
            "statement_kind": "access_probe",
        }
    ]


def test_schema_allows_events_without_a_status_id():
    import inspect

    import app.backend.schema as schema

    source = inspect.getsource(schema)
    assert "mv_status_id INTEGER,\n" in source
