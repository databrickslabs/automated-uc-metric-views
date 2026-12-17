"""Mutating /api requests must be application/json and size-capped while they are read."""

import asyncio
import json

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

import app.backend.routes.workflow as workflow_module
from app.backend.api import API_BODY_LIMIT, JsonApiBodyGuard


def _echo_app(limit: int = 1024) -> FastAPI:
    app = FastAPI()
    app.add_middleware(JsonApiBodyGuard, limit=limit)

    @app.post("/api/echo")
    async def echo(request: Request):
        return {"body": json.loads(await request.body() or b"{}")}

    @app.put("/api/echo")
    async def echo_put(request: Request):
        return {"body": json.loads(await request.body() or b"{}")}

    @app.get("/api/echo")
    async def echo_get():
        return {"ok": True}

    @app.post("/other/echo")
    async def other(request: Request):
        return {"ok": True}

    return app


def test_form_post_is_refused_with_415():
    client = TestClient(_echo_app())
    resp = client.post(
        "/api/echo",
        content=b"candidate_id=1",
        headers={"content-type": "application/x-www-form-urlencoded"},
    )
    assert resp.status_code == 415


def test_text_plain_post_is_refused_with_415():
    client = TestClient(_echo_app())
    resp = client.post("/api/echo", content=b'{"a": 1}', headers={"content-type": "text/plain"})
    assert resp.status_code == 415


def test_missing_content_type_is_refused_with_415():
    client = TestClient(_echo_app())
    resp = client.post("/api/echo", content=b"")
    assert resp.status_code == 415


def test_json_post_passes_and_the_body_reaches_the_route_unchanged():
    client = TestClient(_echo_app())
    resp = client.put(
        "/api/echo",
        content=b'{"items": [1, 2, 3]}',
        headers={"content-type": "application/json; charset=utf-8"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"body": {"items": [1, 2, 3]}}


def test_oversized_declared_body_is_refused_with_413():
    client = TestClient(_echo_app(limit=64))
    resp = client.post(
        "/api/echo", content=b'{"pad": "' + b"x" * 200 + b'"}', headers={"content-type": "application/json"}
    )
    assert resp.status_code == 413


def test_get_and_non_api_paths_are_not_guarded():
    client = TestClient(_echo_app())
    assert client.get("/api/echo").status_code == 200
    assert client.post("/other/echo", content=b"x", headers={"content-type": "text/plain"}).status_code == 200


def test_chunked_body_is_capped_while_it_is_read():
    """Without a Content-Length the total is checked chunk by chunk and the route is never called."""
    calls = []

    async def inner_app(scope, receive, send):
        calls.append("route")

    guard = JsonApiBodyGuard(inner_app, limit=100)
    chunks = [
        {"type": "http.request", "body": b"x" * 60, "more_body": True},
        {"type": "http.request", "body": b"x" * 60, "more_body": True},
        {"type": "http.request", "body": b"x" * 60, "more_body": False},
    ]
    sent = []

    async def receive():
        return chunks.pop(0)

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/api/config",
        "headers": [(b"content-type", b"application/json")],
    }
    asyncio.run(guard(scope, receive, send))
    assert calls == []
    assert sent[0]["status"] == 413
    # The third chunk was never read: the cap tripped as soon as the running total passed the limit.
    assert chunks and chunks[0]["body"] == b"x" * 60


def test_default_limit_is_the_api_cap():
    assert JsonApiBodyGuard(lambda s, r, t: None).limit == API_BODY_LIMIT


# --- workflow route-level reader -------------------------------------------------------


def _req(raw: bytes, content_type: str | None = "application/json", chunk: int | None = None):
    headers = {"content-type": content_type} if content_type is not None else {}
    pieces = [raw[i : i + chunk] for i in range(0, len(raw), chunk)] if chunk else [raw]

    class _Req:
        def __init__(self):
            self.headers = headers
            self.consumed = 0

        async def stream(self):
            for piece in pieces:
                self.consumed += len(piece)
                yield piece

    return _Req()


def test_route_reader_refuses_a_missing_or_foreign_content_type():
    with pytest.raises(HTTPException) as err:
        asyncio.run(workflow_module._read_json_capped(_req(b'{"a": 1}', content_type=None), 1024))
    assert err.value.status_code == 415
    with pytest.raises(HTTPException) as err:
        asyncio.run(workflow_module._read_json_capped(_req(b'{"a": 1}', "text/plain"), 1024))
    assert err.value.status_code == 415


def test_route_reader_stops_reading_once_the_limit_is_passed():
    req = _req(b"x" * 1000, chunk=100)
    with pytest.raises(HTTPException) as err:
        asyncio.run(workflow_module._read_json_capped(req, 250))
    assert err.value.status_code == 413
    assert req.consumed == 300


def test_route_reader_accepts_an_empty_and_a_normal_body():
    assert asyncio.run(workflow_module._read_json_capped(_req(b""), 1024)) == {}
    assert asyncio.run(workflow_module._read_json_capped(_req(b'{"k": "v"}', chunk=3), 1024)) == {"k": "v"}


def test_route_reader_rejects_a_non_object_json_body():
    with pytest.raises(HTTPException) as err:
        asyncio.run(workflow_module._read_json_capped(_req(b"[1, 2]"), 1024))
    assert err.value.status_code == 400
