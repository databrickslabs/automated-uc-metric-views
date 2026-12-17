"""NDJSON stream loop: silent workers, concurrent streams and executor starvation."""

import asyncio
import json
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

import app.backend.routes.workflow as workflow_module


@pytest.fixture
def fast_heartbeat(monkeypatch):
    # A 50 ms cadence makes a 0.5 s silent worker span many heartbeat intervals.
    monkeypatch.setattr(workflow_module, "_mv_stream_heartbeat_interval_sec", lambda: 0.05)


def _silent_worker(delay: float):
    """Reports one progress event, then stays silent until *delay* seconds have passed."""

    def execute_fn(request, body, on_progress=None):
        on_progress("start", "begin")
        time.sleep(delay)
        return {"ok": True}

    return execute_fn


async def _collect(execute_fn):
    events = []
    stream = workflow_module._mv_ndjson_stream(SimpleNamespace(), {}, "test_op", execute_fn)
    async for chunk in stream:
        events.append(json.loads(chunk))
    return events


def test_silent_worker_delivers_init_progress_and_complete(fast_heartbeat):
    events = asyncio.run(_collect(_silent_worker(0.5)))

    assert events[0]["type"] == "init"
    assert events[1] == {"type": "progress", "stage": "start", "message": "begin"}
    heartbeats = [e for e in events if e.get("stage") == "heartbeat"]
    assert len(heartbeats) >= 3
    assert events[-1]["type"] == "complete"
    assert events[-1]["result"] == {"ok": True}


def test_three_concurrent_silent_streams_all_complete(fast_heartbeat):
    async def scenario():
        return await asyncio.gather(*(_collect(_silent_worker(0.4)) for _ in range(3)))

    results = asyncio.run(scenario())
    for events in results:
        assert events[0]["type"] == "init"
        assert events[-1]["type"] == "complete"


def test_unrelated_executor_job_runs_promptly_while_streams_are_silent(fast_heartbeat):
    async def scenario():
        loop = asyncio.get_running_loop()
        # Two executor threads: per-poll getters would occupy both and starve this job.
        loop.set_default_executor(ThreadPoolExecutor(max_workers=2))
        streams = asyncio.gather(*(_collect(_silent_worker(0.6)) for _ in range(3)))
        await asyncio.sleep(0.15)
        started = time.monotonic()
        value = await asyncio.wait_for(loop.run_in_executor(None, lambda: "ran"), timeout=2.0)
        elapsed = time.monotonic() - started
        await streams
        return value, elapsed

    value, elapsed = asyncio.run(scenario())
    assert value == "ran"
    assert elapsed < 0.3


# ---- Stream worker caps, slot release and worker exits ----


def _wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_stream_slots_cap_each_user_and_the_whole_process():
    from fastapi import HTTPException

    held = []
    try:
        held += [workflow_module.acquire_mv_stream_slot("alice@example.com") for _ in range(2)]
        with pytest.raises(HTTPException) as info:
            workflow_module.acquire_mv_stream_slot("alice@example.com")
        assert info.value.status_code == 429
        assert "maximum number of metric view jobs" in info.value.detail
        for i in range(workflow_module.MV_STREAM_WORKERS_GLOBAL - 2):
            held.append(workflow_module.acquire_mv_stream_slot(f"user{i}@example.com"))
        with pytest.raises(HTTPException) as info:
            workflow_module.acquire_mv_stream_slot("late@example.com")
        assert info.value.status_code == 429
        assert "busy with other jobs" in info.value.detail
    finally:
        for slot in held:
            slot.release()
    assert not any(k.endswith("@example.com") for k in workflow_module._stream_user_counts)


def test_releasing_a_slot_twice_gives_the_capacity_back_once():
    first = workflow_module.acquire_mv_stream_slot("erin@example.com")
    first.release()
    first.release()
    assert "erin@example.com" not in workflow_module._stream_user_counts


def test_slot_is_released_when_the_worker_thread_exits(fast_heartbeat):
    slot = workflow_module.acquire_mv_stream_slot("carol@example.com")

    async def run():
        stream = workflow_module._mv_ndjson_stream(SimpleNamespace(), {}, "test_op", _silent_worker(0.1), slot=slot)
        async for _ in stream:
            pass

    asyncio.run(run())
    assert _wait_until(lambda: "carol@example.com" not in workflow_module._stream_user_counts)


def test_slot_is_released_when_the_stream_closes_before_a_worker_starts():
    slot = workflow_module.acquire_mv_stream_slot("dave@example.com")

    async def run():
        stream = workflow_module._mv_ndjson_stream(SimpleNamespace(), {}, "test_op", _silent_worker(0.1), slot=slot)
        first = await stream.__anext__()
        assert json.loads(first)["type"] == "init"
        await stream.aclose()

    asyncio.run(run())
    assert "dave@example.com" not in workflow_module._stream_user_counts


def test_a_base_exception_in_the_worker_still_ends_the_stream_with_an_error_event(monkeypatch):
    class _Stop(BaseException):
        pass

    def execute_fn(request, body, on_progress=None):
        raise _Stop("worker stopped")

    monkeypatch.setattr(workflow_module, "caller_is_admin_or_false", lambda request: False)
    events = asyncio.run(_collect(execute_fn))
    assert events[-1]["type"] == "error"
    assert events[-1]["error_id"]
    assert "worker stopped" not in events[-1]["detail"]


def test_aborted_stream_reads_its_status_off_the_event_loop(monkeypatch):
    import threading

    seen = {}

    def fake_status(mv_status_id):
        seen["id"] = mv_status_id
        seen["thread"] = threading.current_thread().name
        return {"status": "CREATING"}

    monkeypatch.setattr(workflow_module, "_abort_status_row", fake_status)

    async def run():
        stream = workflow_module._mv_ndjson_stream(
            SimpleNamespace(),
            {"mv_status_id": 5},
            "test_op",
            _silent_worker(0.1),
        )
        await stream.__anext__()
        await stream.aclose()

    asyncio.run(run())
    assert seen["id"] == 5
    assert seen["thread"] != threading.main_thread().name


def test_the_caller_bound_executor_refuses_sql_methods_it_does_not_wrap():
    wrapper = workflow_module._CallerExecutor(SimpleNamespace(), None)
    with pytest.raises(AttributeError):
        wrapper.probe_statement
    with pytest.raises(AttributeError):
        wrapper.execute_unwrapped
