"""Statements that raise after submission still reach the adoption exclusion record."""

import pytest

import app.backend.routes.workflow as workflow_module
import src.sql_executor as sql_executor
from src.sql_executor import SQLExecutor


class _Resp:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code
        self.text = ""

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


@pytest.fixture
def no_sleep(monkeypatch):
    monkeypatch.setattr(sql_executor.time, "sleep", lambda s: None)


def _executor():
    return SQLExecutor("https://example.test", "wh-1", "tok")


def test_failed_statement_carries_its_id(monkeypatch, no_sleep):
    monkeypatch.setattr(
        sql_executor.requests,
        "post",
        lambda *a, **k: _Resp(
            {"statement_id": "stmt-failed", "status": {"state": "FAILED", "error": {"message": "boom"}}}
        ),
    )
    with pytest.raises(RuntimeError) as info:
        _executor().execute("SELECT 1")
    assert info.value.statement_id == "stmt-failed"


def test_poll_error_carries_the_statement_id(monkeypatch, no_sleep):
    monkeypatch.setattr(
        sql_executor.requests,
        "post",
        lambda *a, **k: _Resp({"statement_id": "stmt-poll", "status": {"state": "RUNNING"}}),
    )

    def broken_status(self, statement_id):
        raise OSError("connection reset")

    monkeypatch.setattr(SQLExecutor, "_get_status", broken_status)
    with pytest.raises(OSError) as info:
        _executor().execute("SELECT 1")
    assert info.value.statement_id == "stmt-poll"


def test_timeout_carries_the_statement_id(monkeypatch, no_sleep):
    monkeypatch.setattr(
        sql_executor.requests,
        "post",
        lambda *a, **k: _Resp({"statement_id": "stmt-slow", "status": {"state": "RUNNING"}}),
    )
    monkeypatch.setattr(sql_executor, "MAX_POLL_SECONDS", -1)
    monkeypatch.setattr(SQLExecutor, "_cancel", lambda self, statement_id: None)
    with pytest.raises(TimeoutError) as info:
        _executor().execute("SELECT 1")
    assert info.value.statement_id == "stmt-slow"


class _RecordingInner:
    """Stands in for SQLExecutor: optionally fails with a tagged error or polls a cancelled statement."""

    def __init__(self, *, fail_with=None, poll_ids=()):
        self._fail_with = fail_with
        self._poll_ids = poll_ids
        self.cancelled = []

    def execute(self, sql, on_poll=None, **kwargs):
        for sid in self._poll_ids:
            on_poll(sid, "RUNNING", 1.0)
        if self._fail_with is not None:
            raise self._fail_with
        return {"statement_id": "stmt-ok", "result": {"data_array": []}}

    def _cancel(self, statement_id):
        self.cancelled.append(statement_id)


def _recorder():
    events = []
    return events, (lambda statement_id, kind: events.append((statement_id, kind)))


def test_caller_executor_records_a_failed_statement_before_reraising():
    failure = RuntimeError("SQL failed: nope")
    failure.statement_id = "stmt-bad"
    events, on_statement = _recorder()
    executor = workflow_module._CallerExecutor(
        _RecordingInner(fail_with=failure), cancel_event=None, on_statement=on_statement
    )
    with pytest.raises(RuntimeError) as info:
        executor.execute("DESCRIBE t")
    assert info.value is failure
    assert events == [("stmt-bad", "describe")]


def test_caller_executor_records_the_statement_on_poll_cancel():
    import threading

    cancel = threading.Event()
    inner = _RecordingInner(poll_ids=("stmt-cancel",))

    def disconnect_while_polling(sql, on_poll=None, **kwargs):
        # The client goes away while the statement is in flight: the next poll sees the cancel event.
        cancel.set()
        for sid in inner._poll_ids:
            on_poll(sid, "RUNNING", 1.0)

    inner.execute = disconnect_while_polling
    events, on_statement = _recorder()
    executor = workflow_module._CallerExecutor(inner, cancel_event=cancel, on_statement=on_statement)
    with pytest.raises(workflow_module.CallerCancelled) as info:
        executor.execute("EXPLAIN EXTENDED SELECT 1")
    assert info.value.statement_id == "stmt-cancel"
    assert inner.cancelled == ["stmt-cancel"]
    assert events == [("stmt-cancel", "probe")]


def test_caller_executor_still_records_a_successful_statement():
    events, on_statement = _recorder()
    executor = workflow_module._CallerExecutor(_RecordingInner(), cancel_event=None, on_statement=on_statement)
    executor.execute("SELECT 1")
    assert events == [("stmt-ok", "validation_query")]


def test_statement_id_is_tagged_when_an_accepted_response_is_not_json(monkeypatch):
    # The warehouse accepted the statement (HTTP 200), so it ran under the caller's token even though the body
    # does not parse. The id is read from the raw text and travels with the error, so it is still recorded.
    import pytest

    from src import sql_executor

    class _AcceptedBadBody:
        status_code = 200
        text = '{"statement_id": "stmt-123", "status": {"state": "PEND'

        def raise_for_status(self):
            return None

        def json(self):
            raise ValueError("Expecting value")

    monkeypatch.setattr(sql_executor.requests, "post", lambda *a, **k: _AcceptedBadBody())
    executor = sql_executor.SQLExecutor("https://example.com", "wh", "token")
    with pytest.raises(RuntimeError) as info:
        executor.execute("SELECT 1")
    assert info.value.statement_id == "stmt-123"
