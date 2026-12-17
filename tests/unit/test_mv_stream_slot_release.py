"""Stream slot release, and the shared cap for non-stream generate, create and validate."""

import asyncio
import json
import threading
import time
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

import app.backend.routes.workflow as workflow_module

USER = "slot-test@example.com"


@pytest.fixture(autouse=True)
def clean_slots():
    """Every test starts and ends with no held slots, whatever it does."""

    def held():
        return {k: v for k, v in workflow_module._stream_user_counts.items() if v}

    assert not held()
    yield
    deadline = time.monotonic() + 3
    while held() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert not held(), f"slots still held after the test: {held()}"


@pytest.fixture
def disconnect_checks_on(monkeypatch):
    monkeypatch.setattr(workflow_module, "_mv_stream_check_disconnect_enabled", lambda: True)
    monkeypatch.setattr(workflow_module, "_mv_stream_heartbeat_interval_sec", lambda: 0.05)


def _request(user=USER, disconnected=False):
    async def is_disconnected():
        return disconnected

    return SimpleNamespace(headers={"x-forwarded-email": user}, is_disconnected=is_disconnected)


def _silent_worker(delay):
    def execute_fn(request, body, on_progress=None):
        time.sleep(delay)
        return {"ok": True}

    return execute_fn


def _asgi_scope():
    return {"type": "http", "asgi": {"spec_version": "2.4", "version": "3.0"}, "method": "POST", "headers": []}


def _user_count(user=USER):
    return workflow_module._stream_user_counts.get(user, 0)


def test_send_failing_before_headers_releases_every_slot(monkeypatch):
    # The probe scenario: the client goes away before http.response.start, so the body never runs.
    monkeypatch.setattr(workflow_module, "get_user_email", lambda request: request.headers["x-forwarded-email"])

    async def run():
        for user in ("a1@x", "a2@x", "a3@x", "a4@x"):
            for _ in range(2):
                resp = workflow_module._stream_generate_mv(_request(user), {"candidate_id": 1})

                async def receive():
                    await asyncio.sleep(3600)

                async def send(message):
                    if message["type"] == "http.response.start":
                        raise OSError("client disconnected before headers")

                # The probe scope has no ASGI 2.4 marker, so the send error propagates as is.
                scope = {"type": "http", "method": "POST", "headers": []}
                with pytest.raises(OSError):
                    await resp(scope, receive, send)

    asyncio.run(run())
    assert workflow_module._STREAM_GLOBAL_SLOTS._value == workflow_module.MV_STREAM_WORKERS_GLOBAL
    assert all(_user_count(u) == 0 for u in ("a1@x", "a2@x", "a3@x", "a4@x"))
    # A later caller is admitted, which the leaked slots would have prevented.
    workflow_module.acquire_mv_stream_slot("victim@x").release()


def test_slot_stays_held_while_a_disconnected_worker_still_runs(disconnect_checks_on):
    slot = workflow_module.acquire_mv_stream_slot(USER)
    stream = workflow_module._mv_ndjson_stream(
        _request(disconnected=True),
        {},
        "test_op",
        _silent_worker(0.4),
        slot=slot,
    )
    resp = workflow_module._ndjson_streaming_response(stream, slot=slot)
    sent = []

    async def receive():
        await asyncio.sleep(3600)

    async def send(message):
        sent.append(message)

    asyncio.run(resp(_asgi_scope(), receive, send))
    # The client left, so the stream ended, but the worker thread still runs and still counts.
    assert _user_count() == 1
    assert not slot._held or slot._claimed
    deadline = time.monotonic() + 3
    while _user_count() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert _user_count() == 0


def test_route_error_after_acquire_releases_the_slot(monkeypatch):
    monkeypatch.setattr(workflow_module, "get_user_email", lambda request: USER)

    def boom(*args, **kwargs):
        raise RuntimeError("response could not be built")

    monkeypatch.setattr(workflow_module, "_ndjson_streaming_response", boom)
    with pytest.raises(RuntimeError):
        workflow_module._stream_generate_mv(_request(), {"candidate_id": 1})
    assert _user_count() == 0
    assert workflow_module._STREAM_GLOBAL_SLOTS._value == workflow_module.MV_STREAM_WORKERS_GLOBAL


def test_a_stream_whose_body_ran_to_completion_releases_once(disconnect_checks_on):
    slot = workflow_module.acquire_mv_stream_slot(USER)
    stream = workflow_module._mv_ndjson_stream(_request(), {}, "test_op", _silent_worker(0.0), slot=slot)
    resp = workflow_module._ndjson_streaming_response(stream, slot=slot)
    sent = []

    async def receive():
        await asyncio.sleep(3600)

    async def send(message):
        sent.append(message)

    asyncio.run(resp(_asgi_scope(), receive, send))
    body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    events = [json.loads(line) for line in body.decode().splitlines() if line]
    assert events[-1]["type"] == "complete"
    deadline = time.monotonic() + 3
    while _user_count() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert _user_count() == 0
    slot.release()  # a second release is a no-op
    assert workflow_module._STREAM_GLOBAL_SLOTS._value == workflow_module.MV_STREAM_WORKERS_GLOBAL


# ---- non-stream generate, create and validate share the stream caps ----


def _blocking_execute(gate: threading.Event, started: list):
    def execute(request, body, on_progress=None):
        started.append(1)
        gate.wait(5)
        return {"ok": True}

    return execute


@pytest.fixture
def json_route(monkeypatch):
    monkeypatch.setattr(workflow_module, "get_user_email", lambda request: request.headers["x-forwarded-email"])

    async def read_body(request, limit):
        return {}

    monkeypatch.setattr(workflow_module, "_read_json_capped", read_body)
    return monkeypatch


@pytest.mark.parametrize(
    "route_name, execute_name",
    [
        ("generate_mv", "_execute_generate_mv"),
        ("create_mv", "_execute_create_mv"),
        ("validate_mv", "_execute_validate_mv"),
    ],
)
def test_third_concurrent_json_request_from_one_user_gets_429(json_route, route_name, execute_name):
    gate = threading.Event()
    started: list = []
    json_route.setattr(workflow_module, execute_name, _blocking_execute(gate, started))
    route = getattr(workflow_module, route_name)

    async def run():
        first = [asyncio.create_task(route(_request())) for _ in range(2)]
        while len(started) < 2:
            await asyncio.sleep(0.01)
        with pytest.raises(HTTPException) as info:
            await route(_request())
        assert info.value.status_code == 429
        gate.set()
        await asyncio.gather(*first)

    asyncio.run(run())
    assert _user_count() == 0


def test_json_and_stream_requests_share_the_per_user_cap(json_route, disconnect_checks_on):
    gate = threading.Event()
    started: list = []
    json_route.setattr(workflow_module, "_execute_generate_mv", _blocking_execute(gate, started))

    async def run():
        json_task = asyncio.create_task(workflow_module.generate_mv(_request()))
        while not started:
            await asyncio.sleep(0.01)
        # One stream (held as an open response) plus one JSON request use the two per-user slots.
        stream_resp = workflow_module._stream_generate_mv(_request(), {"candidate_id": 1})
        assert _user_count() == 2
        with pytest.raises(HTTPException) as info:
            workflow_module._stream_create_mv(_request(), {"mv_status_id": 1})
        assert info.value.status_code == 429
        with pytest.raises(HTTPException) as info:
            await workflow_module.validate_mv(_request())
        assert info.value.status_code == 429
        stream_resp._slot.release()
        gate.set()
        await json_task

    asyncio.run(run())
    assert _user_count() == 0


def test_cancelled_json_handler_keeps_the_slot_until_the_thread_exits(monkeypatch):
    # A cancelled handler must not free the slot while the worker thread is still running.
    import asyncio
    import threading

    from app.backend.routes import workflow as wf

    started, finish = threading.Event(), threading.Event()

    def slow():
        started.set()
        finish.wait(5)
        return {"ok": True}

    class _Req:
        headers = {"x-forwarded-email": "cancel@example.com"}

    monkeypatch.setattr(wf, "get_user_email", lambda request: "cancel@example.com")

    async def scenario():
        task = asyncio.ensure_future(wf._run_capped_in_threadpool(_Req(), slow))
        while not started.is_set():
            await asyncio.sleep(0.01)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        held_while_running = wf._stream_user_counts.get("cancel@example.com", 0)
        finish.set()
        for _ in range(200):
            if "cancel@example.com" not in wf._stream_user_counts:
                break
            await asyncio.sleep(0.01)
        return held_while_running, wf._stream_user_counts.get("cancel@example.com", 0)

    held, after = asyncio.run(scenario())
    assert held == 1
    assert after == 0
