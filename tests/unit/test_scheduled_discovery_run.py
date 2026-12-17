"""A discovery run started by the job schedule runs like a run the app starts.

The app starts a run with a run id and the stored settings as notebook parameters. The schedule starts the job with
its base parameters only, so the notebook registers the run itself, reads the stored settings, and mines a window
of the configured length that ends on the run day. The app stores the deployment wiring (adoption job id, app
principals) that such a run needs, in internal discovery_config keys."""

import re
from datetime import date
from pathlib import Path

import yaml

from app.backend.discovery_job_params import (
    ADOPTION_JOB_ID_CONFIG_KEY,
    deployment_config_rows,
    editable_config_keys,
)
from src.discovery_filters import APP_PRINCIPAL_IDS_CONFIG_KEY, encode_app_principal_ids
from src.discovery_runtime import JOB_WIRED_PARAMS, rolling_analysis_range, scheduled_run_params

REPO = Path(__file__).resolve().parents[2]
NOTEBOOK = (REPO / "app/notebooks/run_discovery.py").read_text(encoding="utf-8")
JOBS = yaml.safe_load((REPO / "resources/jobs.yml").read_text(encoding="utf-8"))
TODAY = date(2026, 10, 25)
APP = "bbbbbbbb-0000-4000-8000-000000000002"


def _squash(text: str) -> str:
    return re.sub(r"\s+", "", text)


def test_rolling_window_keeps_the_stored_length_and_ends_today():
    assert rolling_analysis_range("2026-01-01", "2026-01-15", today=TODAY) == ("2026-10-11", "2026-10-25")


def test_rolling_window_of_a_single_day_still_spans_one_day():
    assert rolling_analysis_range("2026-01-01", "2026-01-01", today=TODAY) == ("2026-10-24", "2026-10-25")


def test_rolling_window_without_valid_dates_is_the_default_week():
    assert rolling_analysis_range("", "not a date", today=TODAY) == ("2026-10-18", "2026-10-25")


def test_stored_settings_override_the_widgets_and_the_window_rolls():
    params = scheduled_run_params(
        {
            "min_frequency": " 5 ",
            "default_catalog": "sales",
            "skip_schema": "",
            "analysis_start_date": "2026-01-01",
            "analysis_end_date": "2026-01-08",
            ADOPTION_JOB_ID_CONFIG_KEY: "77",
        },
        today=TODAY,
    )
    assert params["min_frequency"] == "5"
    assert params["default_catalog"] == "sales"
    assert params[ADOPTION_JOB_ID_CONFIG_KEY] == "77"
    # An empty stored value leaves the widget default in place.
    assert "skip_schema" not in params
    assert (params["analysis_start_date"], params["analysis_end_date"]) == ("2026-10-18", "2026-10-25")


def test_parameters_the_job_wires_are_never_taken_from_the_settings():
    stored = {key: "from-settings" for key in JOB_WIRED_PARAMS}
    assert not set(scheduled_run_params(stored, today=TODAY)) & JOB_WIRED_PARAMS
    assert {
        "run_id",
        "lakebase_endpoint",
        "lakebase_database",
        "self_job_id",
        "job_run_id",
        "pipeline_id",
    } == JOB_WIRED_PARAMS


def test_adoption_job_id_key_is_internal():
    assert ADOPTION_JOB_ID_CONFIG_KEY == "adoption_job_id"
    assert ADOPTION_JOB_ID_CONFIG_KEY not in editable_config_keys()


def test_deployment_rows_store_the_adoption_job_and_the_app_principal(monkeypatch):
    monkeypatch.setenv("ADOPTION_JOB_ID", "77")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", APP)
    rows = dict(deployment_config_rows({}))
    assert rows[ADOPTION_JOB_ID_CONFIG_KEY] == "77"
    assert APP in rows[APP_PRINCIPAL_IDS_CONFIG_KEY]


def test_deployment_rows_are_empty_when_nothing_changed(monkeypatch):
    monkeypatch.setenv("ADOPTION_JOB_ID", "77")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", APP)
    stored = {ADOPTION_JOB_ID_CONFIG_KEY: "77", APP_PRINCIPAL_IDS_CONFIG_KEY: encode_app_principal_ids([APP])}
    assert deployment_config_rows(stored) == []


def test_deployment_rows_skip_an_unbound_adoption_job(monkeypatch):
    monkeypatch.delenv("ADOPTION_JOB_ID", raising=False)
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    assert deployment_config_rows({}) == []


def test_the_discovery_job_passes_its_own_run_id():
    params = JOBS["resources"]["jobs"]["automated_uc_metric_views_discovery"]["tasks"][0]["notebook_task"][
        "base_parameters"
    ]
    assert params["job_run_id"] == "{{job.run_id}}"
    assert "run_id" not in params


def test_notebook_registers_a_scheduled_run_before_reading_any_parameter():
    code = _squash(NOTEBOOK)
    register = code.index(_squash("_scheduled_params = _register_scheduled_run()"))
    first_read = code.index(_squash('run_id = _widget("run_id")'))
    assert register < first_read
    assert _squash('if not (dbutils.widgets.get("run_id") or "").strip():') in code
    assert "assert run_id" not in NOTEBOOK


def test_notebook_reads_every_parameter_through_the_settings_aware_accessor():
    # dbutils.widgets.get appears only in the accessor itself and in the scheduled-run bootstrap.
    calls = re.findall(r"dbutils\.widgets\.get\(([^)]*)\)", NOTEBOOK)
    assert sorted(calls) == ['"job_run_id"', '"pipeline_id"', '"run_id"', '"self_job_id"', "key"]


def test_scheduled_run_row_uses_the_app_id_allocation_and_says_it_came_from_the_schedule():
    code = _squash(NOTEBOOK)
    assert _squash('cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (table_fqn,))') in code
    assert _squash('f"{S}.pipeline_runs"') in code
    assert _squash("VALUES (%s, %s, %s, NOW(), 'RUNNING', 'schedule', %s, %s)") in code
    assert _squash("params = scheduled_run_params(settings, snapshot=pipeline[\"settings\"] or {})") in code
    assert _squash("'PIPELINE_STARTED'") in code


def test_scheduled_run_resolves_its_pipeline_and_refuses_another_jobs_pipeline():
    code = _squash(NOTEBOOK)
    assert _squash('WHERE id = %s", (int(pipeline_param),)') in code
    assert _squash("FROM {S}.discovery_pipelines WHERE is_default") in code
    assert _squash("int(pipeline[\"job_id\"]) != int(job_id)") in code


def test_a_retried_scheduled_attempt_continues_the_same_run_record():
    code = _squash(NOTEBOOK)
    lookup = code.index(_squash("WHERE databricks_run_id = %s ORDER BY started_at LIMIT 1"))
    reuse = code.index(_squash("SET status = 'RUNNING', completed_at = NULL WHERE run_id = %s"))
    insert = code.index(_squash("VALUES (%s, %s, %s, NOW(), 'RUNNING', 'schedule', %s, %s)"))
    assert lookup < reuse < insert
