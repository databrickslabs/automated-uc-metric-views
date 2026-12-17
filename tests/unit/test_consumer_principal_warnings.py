"""Broad consumer groups are saved but flagged: the PUT /config response carries the warning, nothing is blocked."""

from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.backend.models import ConfigItem
from app.backend.routes import settings as settings_module
from tests.unit.identity_helpers import auth_headers

WARNING = settings_module.BROAD_CONSUMER_WARNING


def _items(value):
    return [SimpleNamespace(key="consumer_principals", value=value)]


@pytest.mark.parametrize(
    "value",
    [
        "account users",
        "Account Users",
        "  ACCOUNT   USERS  ",
        "users",
        "Users",
        "analyst@example.com, users",
        "finance_team,ACCOUNT users",
    ],
)
def test_broad_groups_are_flagged_case_insensitively(value):
    assert settings_module._consumer_principal_warnings(_items(value)) == [WARNING]


@pytest.mark.parametrize(
    "value",
    [
        "",
        "analyst@example.com",
        "users-team",
        "all users in finance",
        "0577b3ef-403c-4dbd-8185-05be6ad2625d",
        "finance_team, ops-team.emea",
    ],
)
def test_narrow_groups_produce_no_warning(value):
    assert settings_module._consumer_principal_warnings(_items(value)) == []


def test_other_keys_never_trigger_the_principal_warning():
    assert (
        settings_module._consumer_principal_warnings(
            [SimpleNamespace(key="output_schema", value="users")],
        )
        == []
    )


def test_warning_text_matches_the_settings_page_copy():
    # Settings.tsx carries the same sentence for the inline warning; keep the two in step.
    page = Path(__file__).resolve().parents[2] / "app/frontend/src/pages/Settings.tsx"
    assert WARNING in page.read_text(encoding="utf-8")


def _client(monkeypatch, *, rows):
    saved = []
    monkeypatch.setattr(settings_module, "execute", lambda sql, params=None: saved.append(params))
    monkeypatch.setattr(settings_module, "_editable_config_rows", lambda: rows)
    app = FastAPI()
    app.include_router(settings_module.router, prefix="/api")
    app.dependency_overrides[settings_module.require_admin] = lambda: None
    return TestClient(app, headers=auth_headers("tok-admin")), saved


def test_put_with_a_broad_group_saves_and_returns_the_warning(monkeypatch):
    rows = [{"key": "consumer_principals", "value": "account users", "updated_at": None, "updated_by": None}]
    client, saved = _client(monkeypatch, rows=rows)
    resp = client.put("/api/config", json={"items": [{"key": "consumer_principals", "value": "account users"}]})
    assert resp.status_code == 200
    body = resp.json()
    assert body["warnings"] == [WARNING]
    assert body["items"] == rows
    # The save is not blocked: the value was written.
    assert saved and saved[0][0] == "consumer_principals" and saved[0][1] == "account users"


def test_put_with_a_narrow_group_returns_no_warning(monkeypatch):
    rows = [{"key": "consumer_principals", "value": "analyst@example.com", "updated_at": None, "updated_by": None}]
    client, _ = _client(monkeypatch, rows=rows)
    resp = client.put("/api/config", json={"items": [{"key": "consumer_principals", "value": "analyst@example.com"}]})
    assert resp.status_code == 200
    assert resp.json()["warnings"] == []


def test_put_still_refuses_a_malformed_principal_with_400(monkeypatch):
    client, saved = _client(monkeypatch, rows=[])
    resp = client.put("/api/config", json={"items": [{"key": "consumer_principals", "value": "users,,ops"}]})
    assert resp.status_code == 400
    assert saved == []


def test_config_response_defaults_to_no_warnings():
    # Reads leave warnings empty; the field is additive, so existing consumers of the response are unaffected.
    model = settings_module.ConfigResponse(items=[ConfigItem(key="output_schema", value="x")])
    assert model.warnings == []
