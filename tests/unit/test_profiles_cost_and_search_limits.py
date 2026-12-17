"""Consumption profile disclosure, GET /cost default period, patterns ids cap and search, DESCRIBE quoting, pinned
sqlglot and the bootstrap entry point."""

import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

import app.backend.routes.cost as cost_module
import app.backend.routes.patterns as patterns_module
import app.backend.routes.workflow as workflow_module
from app.backend.routes import management as management_module
from src.consumption_profile import profile_for_non_admin

ROOT = Path(__file__).resolve().parents[2]


def _profile():
    return {
        "window_days": 30,
        "reads": 12,
        "hour_histogram": [0] * 9 + [12] + [0] * 14,
        "distinct_consumers": 2,
        "consumer_hashes": ["a1b2c3d4e5f60718", "0f1e2d3c4b5a6978"],
        "consumer_hashes_truncated": False,
        "periodic_sources": [
            {"kind": "job", "id": "987654321", "reads": 9, "median_interval_sec": 3600.0, "typical_hour_utc": 9.0}
        ],
    }


def test_profile_for_non_admin_keeps_counts_and_histograms_only_of_the_rhythm():
    out = profile_for_non_admin(_profile())
    assert "consumer_hashes" not in out
    assert out["reads"] == 12 and out["hour_histogram"][9] == 12 and out["distinct_consumers"] == 2
    assert out["periodic_sources"] == [
        {"kind": "job", "reads": 9, "median_interval_sec": 3600.0, "typical_hour_utc": 9.0}
    ]
    assert "987654321" not in repr(out)


def test_profile_for_non_admin_accepts_json_text_and_refuses_junk():
    import json

    assert profile_for_non_admin(json.dumps(_profile()))["reads"] == 12
    assert profile_for_non_admin("not json") is None
    assert profile_for_non_admin(None) is None


def test_group_rows_strip_the_profile_for_non_admins_and_keep_it_for_admins(monkeypatch):
    rows = [{"group_id": "g1", "metric_view_yaml": "y", "consumption_profile": _profile()}]
    monkeypatch.setattr(workflow_module, "caller_is_admin_or_false", lambda request: False)
    non_admin = workflow_module._group_rows_for_caller(rows, None)[0]
    assert "consumer_hashes" not in non_admin["consumption_profile"]
    assert "987654321" not in repr(non_admin)
    assert non_admin["metric_view_yaml"] is None

    monkeypatch.setattr(workflow_module, "caller_is_admin_or_false", lambda request: True)
    admin = workflow_module._group_rows_for_caller(rows, None)[0]
    assert admin["consumption_profile"]["consumer_hashes"] == _profile()["consumer_hashes"]


def test_candidate_profile_is_stripped_for_non_admins(monkeypatch):
    monkeypatch.setattr(management_module, "redact_payload", lambda row, *a, **k: dict(row))
    out = management_module._candidate_for_non_admin({"id": 7, "consumption_profile": _profile()})
    assert "consumer_hashes" not in out["consumption_profile"]
    assert out["consumption_profile"]["periodic_sources"][0].get("id") is None


# --- GET /cost ------------------------------------------------------------------------------


def test_cost_summary_non_admins_get_the_default_period_only(monkeypatch, identities):
    monkeypatch.setattr(cost_module, "_build_refresh_cost_summary", lambda days: {"period_days": days})
    app = FastAPI()
    app.include_router(cost_module.router)
    client = TestClient(app)
    from tests.unit.identity_helpers import auth_headers

    assert client.get("/cost?days=7", headers=auth_headers("tok-other")).status_code == 403
    assert client.get("/cost", headers=auth_headers("tok-other")).status_code == 200
    assert client.get("/cost?days=90", headers=auth_headers("tok-admin")).status_code == 200


# --- pattern search ---------------------------------------------------------------------------


def test_pattern_search_uses_example_sql_for_admins_and_structure_for_others(monkeypatch):
    seen = []
    monkeypatch.setattr(patterns_module, "fetch_val", lambda sql, params=None: 0)
    monkeypatch.setattr(patterns_module, "fetch_all", lambda sql, params=None: seen.append((sql, params)) or [])
    monkeypatch.setattr(patterns_module, "caller_is_admin_or_false", lambda request: True)
    args = dict(min_frequency=1, min_impact=0.0, state="", ids="", include_archived=False, limit=100, offset=0)
    patterns_module.list_patterns(SimpleNamespace(), search="orders", **args)
    assert "example_sql ILIKE %s" in seen[-1][0]
    monkeypatch.setattr(patterns_module, "caller_is_admin_or_false", lambda request: False)
    patterns_module.list_patterns(SimpleNamespace(), search="orders", **args)
    assert "feature_path::text ILIKE %s" in seen[-1][0]
    assert "example_sql" not in seen[-1][0]


# --- ids cap ------------------------------------------------------------------------------


def test_ids_filter_above_500_entries_is_refused(monkeypatch):
    monkeypatch.setattr(patterns_module, "fetch_val", lambda sql, params=None: 0)
    monkeypatch.setattr(patterns_module, "fetch_all", lambda sql, params=None: [])
    monkeypatch.setattr(patterns_module, "caller_is_admin_or_false", lambda request: True)
    app = FastAPI()
    app.include_router(patterns_module.router)
    client = TestClient(app)
    ok = ",".join(str(i) for i in range(500))
    assert client.get("/patterns", params={"ids": ok}).status_code == 200
    too_many = ",".join(str(i) for i in range(501))
    resp = client.get("/patterns", params={"ids": too_many})
    assert resp.status_code == 400
    assert "500" in resp.json()["detail"]


# --- DESCRIBE statements quote the three-part name -----------------------------------------


def test_metric_view_generator_describes_use_quote_fqn():
    source = (ROOT / "app" / "src" / "metric_view_generator.py").read_text()
    assert 'DESCRIBE {quote_fqn(f\'{catalog}.{schema}.{table}\')}' in source
    assert 'DESCRIBE TABLE EXTENDED {quote_fqn(f\'{catalog}.{schema}.{table}\')}' in source
    assert "DESCRIBE `{catalog}`" not in source


# --- sqlglot is pinned without the [rs] extra --------------------------------------------


def test_requirements_dev_pins_plain_sqlglot():
    lines = [line.strip() for line in (ROOT / "requirements-dev.txt").read_text().splitlines()]
    assert "sqlglot==30.23.0" in lines
    assert not any(line.startswith("sqlglot[") for line in lines)


# --- the bootstrap entry point works from the repo root ----------------------------------


def test_bootstrap_schema_help_runs_from_the_repo_root_without_connecting():
    result = subprocess.run(
        [sys.executable, "-I", "app/scripts/bootstrap_schema.py", "--help"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "Create or upgrade the app schema" in result.stdout
