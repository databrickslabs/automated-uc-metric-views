"""Fake Databricks identities for route tests (OBO token -> SCIM Me and app permissions)."""

import asyncio
import inspect

import requests
from starlette.requests import Request

FAKE_IDENTITIES = {
    "tok-admin": {
        "userName": "admin@example.com",
        "emails": [{"value": "admin@example.com"}],
        "groups": [{"display": "admins"}, {"display": "users"}],
    },
    "tok-owner": {
        "userName": "owner@example.com",
        "emails": [{"value": "owner@example.com"}],
        "groups": [{"display": "users"}],
    },
    "tok-other": {
        "userName": "other@example.com",
        "emails": [{"value": "other@example.com"}],
        "groups": [{"display": "users"}],
    },
    "tok-app-manager": {
        "userName": "manager@example.com",
        "emails": [{"value": "manager@example.com"}],
        "groups": [{"display": "users"}],
    },
}

# Only the manager holds CAN_MANAGE on the app; the fake ACL is shared by every caller token.
FAKE_APP_ACL = {
    "access_control_list": [
        {
            "user_name": "manager@example.com",
            "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": False}],
        },
    ]
}


def auth_headers(token: str = "tok-admin", email: str | None = None) -> dict:
    user = FAKE_IDENTITIES[token]["userName"]
    return {"x-forwarded-access-token": token, "x-forwarded-email": email or user}


def make_request(token: str | None = None) -> Request:
    headers = []
    if token:
        headers.append((b"x-forwarded-access-token", token.encode()))
    return Request({"type": "http", "method": "GET", "path": "/", "headers": headers, "query_string": b""})


def _status_error(status: int) -> requests.HTTPError:
    resp = requests.Response()
    resp.status_code = status
    return requests.HTTPError(response=resp)


def install_fake_identities(monkeypatch):
    """Patch the two identity reads in app.backend.auth and reset the per-token cache."""
    import app.backend.auth as auth

    def fake_me(token):
        if token not in FAKE_IDENTITIES:
            raise _status_error(401)
        return FAKE_IDENTITIES[token]

    monkeypatch.setattr(auth, "_fetch_scim_me", fake_me)
    monkeypatch.setattr(auth, "_fetch_app_acl", lambda token, name: FAKE_APP_ACL)
    monkeypatch.setattr(auth, "app_name", lambda: "automated-uc-metric-views")
    with auth._CONTEXT_LOCK:
        auth._CONTEXT_CACHE.clear()
    return auth


def run_handler(value):
    """Route handlers are sync (run in FastAPI's threadpool) or async (main.py exception handlers, scenarios).

    A coroutine is awaited to completion; any other result is returned as is.
    """
    if inspect.isawaitable(value):
        return asyncio.run(value)
    return value


def assert_generated_id_insert(sql: str, params) -> None:
    """``insert_with_generated_id`` binds the new id first: the SQL needs one more placeholder than *params*."""
    count = len(params) if isinstance(params, (tuple, list)) else (0 if params is None else 1)
    assert sql.count("%s") == count + 1, f"generated-id INSERT needs {count + 1} placeholders: {sql}"
