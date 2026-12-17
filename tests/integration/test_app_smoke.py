"""A deployed app answers with a healthy database and lists its discovery pipelines."""

import json
import urllib.request

import pytest


@pytest.fixture
def app_get(env_or_skip, bearer_token):
    url = env_or_skip("AUMV_TEST_APP_URL").rstrip("/")

    def get(path):
        req = urllib.request.Request(url + path, headers={"Authorization": f"Bearer {bearer_token}"})
        with urllib.request.urlopen(req, timeout=120) as resp:
            return resp.status, json.loads(resp.read())

    return get


def test_health_reports_the_database(app_get):
    status, body = app_get("/api/health")
    assert status == 200 and body["db"] == "ok" and body["schema"] == "ok"


def test_the_default_pipeline_is_listed(app_get):
    status, body = app_get("/api/pipelines")
    assert status == 200
    assert [p["name"] for p in body["pipelines"] if p["is_default"]] == ["Default"]
