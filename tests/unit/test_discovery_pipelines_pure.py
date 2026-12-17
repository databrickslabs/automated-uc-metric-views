"""Pure building blocks of discovery pipelines: snapshots, pipeline job settings, lifecycle SQL, retention, job ids."""

import json
from datetime import date

import pytest
import sqlglot

from app.backend.discovery_job_params import (
    NOTEBOOK_PARAM_DEFAULTS,
    PIPELINE_SETTING_KEYS,
    deployment_config_rows,
    notebook_params_from_config,
    pipeline_settings,
    pipeline_settings_diff,
)
from src import pipeline_lifecycle as lc
from src.discovery_filters import DISCOVERY_JOB_IDS_CONFIG_KEY, merge_job_ids, parse_job_ids
from src.discovery_runtime import is_pipeline_setting, scheduled_run_params
from src.discovery_staging import select_retained_run_ids
from src.pipeline_jobs import (
    JOB_NAME_PREFIX,
    TemplateRunsAsUser,
    clone_job_settings,
    job_schedule,
    pipeline_app_tag,
    template_fingerprint,
    template_service_principal,
)

TODAY = date(2026, 10, 25)
SP = "11111111-2222-4333-8444-555555555555"


def _template(**extra):
    template = {
        "name": "[dev someone] Automated UC Metric Views - discovery",
        "deployment": {"kind": "BUNDLE", "metadata_file_path": "/x"},
        "edit_mode": "UI_LOCKED",
        "tags": {"dev": "someone"},
        "schedule": {"quartz_cron_expression": "0 0 3 * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"},
        "max_concurrent_runs": 1,
        "run_as": {"service_principal_name": SP},
        "environments": [{"environment_key": "default", "spec": {"client": "3"}}],
        "tasks": [
            {
                "task_key": "discovery_notebook",
                "environment_key": "default",
                "notebook_task": {
                    "notebook_path": "/Workspace/app/notebooks/run_discovery",
                    "source": "WORKSPACE",
                    "base_parameters": {
                        "self_job_id": "{{job.id}}",
                        "job_run_id": "{{job.run_id}}",
                        "output_catalog": "main",
                    },
                },
            }
        ],
    }
    template.update(extra)
    return template


# ---------------------------------------------------------------------------
# Snapshots
# ---------------------------------------------------------------------------


def test_snapshot_keys_leave_out_the_output_and_staging_locations():
    assert "default_catalog" in PIPELINE_SETTING_KEYS and "min_frequency" in PIPELINE_SETTING_KEYS
    assert not [key for key in PIPELINE_SETTING_KEYS if key.startswith(("output_", "staging_"))]
    assert set(PIPELINE_SETTING_KEYS) == {key for key in NOTEBOOK_PARAM_DEFAULTS if is_pipeline_setting(key)}
    assert not is_pipeline_setting("pipeline_id") and not is_pipeline_setting("run_id")


def test_snapshot_is_complete_and_fills_defaults():
    snap = pipeline_settings({"min_frequency": " 5 ", "default_schema": "", "output_catalog": "x", "unknown": "y"})
    assert set(snap) == set(PIPELINE_SETTING_KEYS)
    assert snap["min_frequency"] == "5"
    assert snap["default_schema"] == NOTEBOOK_PARAM_DEFAULTS["default_schema"]
    assert snap["min_duration_sec"] == NOTEBOOK_PARAM_DEFAULTS["min_duration_sec"]


def test_diff_ignores_values_equal_to_their_default():
    current = {"min_frequency": NOTEBOOK_PARAM_DEFAULTS["min_frequency"], "default_schema": "sales"}
    assert pipeline_settings_diff(current, {"default_schema": "sales"}) == []
    assert pipeline_settings_diff({"default_schema": "finance"}, {"default_schema": "sales"}) == ["default_schema"]
    # Output and staging are deployment-wide, never a pipeline difference.
    assert pipeline_settings_diff({"output_schema": "a"}, {"output_schema": "b"}) == []


def test_app_run_parameters_take_the_snapshot_over_the_stored_settings(monkeypatch):
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/p/branches/b/endpoints/e")
    params = notebook_params_from_config(
        {"default_schema": "global", "output_schema": "mv"},
        "run1",
        snapshot={"default_schema": "sales"},
        pipeline_id=7,
    )
    assert params["default_schema"] == "sales"
    assert params["output_schema"] == "mv"
    assert params["pipeline_id"] == "7" and params["run_id"] == "run1"
    plain = notebook_params_from_config({"default_schema": "global"}, "run2")
    assert plain["default_schema"] == "global" and "pipeline_id" not in plain


def test_scheduled_run_takes_the_snapshot_including_empty_values_and_rolls_the_window():
    params = scheduled_run_params(
        {"default_schema": "global", "output_schema": "mv", "analysis_start_date": "2026-01-01"},
        snapshot={
            "default_schema": "",
            "output_schema": "ignored",
            "pipeline_id": "9",
            "analysis_start_date": "2026-01-01",
            "analysis_end_date": "2026-01-03",
        },
        today=TODAY,
    )
    assert params["default_schema"] == ""
    assert params["output_schema"] == "mv"
    assert "pipeline_id" not in params
    assert (params["analysis_start_date"], params["analysis_end_date"]) == ("2026-10-23", "2026-10-25")


# ---------------------------------------------------------------------------
# Pipeline job settings
# ---------------------------------------------------------------------------


def test_clone_has_its_own_name_tags_schedule_and_pipeline_parameter():
    clone = clone_job_settings(
        _template(), pipeline_id=4, pipeline_name="sales", cron="0 30 2 * * ?", paused=False, app_tag="app/db"
    )
    assert clone["name"] == JOB_NAME_PREFIX + "sales"
    assert clone["tags"] == {"aumv_app": "app/db", "aumv_pipeline_id": "4"}
    assert clone["schedule"] == {
        "quartz_cron_expression": "0 30 2 * * ?",
        "timezone_id": "UTC",
        "pause_status": "UNPAUSED",
    }
    assert clone["queue"] == {"enabled": True} and clone["max_concurrent_runs"] == 1
    assert "deployment" not in clone and "edit_mode" not in clone
    params = clone["tasks"][0]["notebook_task"]["base_parameters"]
    assert params["pipeline_id"] == "4"
    # Dynamic values stay literal, so each job resolves its own id.
    assert params["self_job_id"] == "{{job.id}}" and params["job_run_id"] == "{{job.run_id}}"
    assert clone["run_as"] == {"service_principal_name": SP}


def test_clone_does_not_modify_the_template():
    template = _template()
    clone_job_settings(template, pipeline_id=4, pipeline_name="s", cron="0 0 3 * * ?", paused=True, app_tag="t")
    assert "pipeline_id" not in template["tasks"][0]["notebook_task"]["base_parameters"]
    assert template["deployment"]["kind"] == "BUNDLE"


def test_a_template_that_runs_as_a_user_has_no_pipeline_jobs():
    template = _template()
    template.pop("run_as")
    assert template_service_principal(template) is None
    with pytest.raises(TemplateRunsAsUser):
        clone_job_settings(template, pipeline_id=1, pipeline_name="s", cron="0 0 3 * * ?", paused=True, app_tag="t")
    with pytest.raises(TemplateRunsAsUser):
        clone_job_settings(
            _template(run_as={"user_name": "a@b.c"}),
            pipeline_id=1,
            pipeline_name="s",
            cron="0 0 3 * * ?",
            paused=True,
            app_tag="t",
        )


def test_a_template_owned_by_a_service_principal_gives_its_identity_to_pipeline_jobs():
    template = _template()
    template.pop("run_as")
    assert template_service_principal(template, "deployer@example.com") is None
    assert template_service_principal(template, SP) == SP
    clone = clone_job_settings(
        template, pipeline_id=2, pipeline_name="s", cron="0 0 3 * * ?", paused=True, app_tag="t", effective_run_as=SP
    )
    assert clone["run_as"] == {"service_principal_name": SP}


def test_resync_keeps_the_pipeline_jobs_own_compute():
    current = {
        "tasks": [{"task_key": "discovery_notebook", "existing_cluster_id": "0101-abc"}],
        "environments": [{"environment_key": "own"}],
    }
    clone = clone_job_settings(
        _template(), pipeline_id=4, pipeline_name="s", cron="0 0 3 * * ?", paused=True, app_tag="t", current=current
    )
    task = clone["tasks"][0]
    assert task["existing_cluster_id"] == "0101-abc"
    assert "environment_key" not in task
    assert clone["environments"] == [{"environment_key": "own"}]


def test_paused_schedule_keeps_its_cron():
    assert job_schedule("0 0 3 * * ?", True) == {
        "quartz_cron_expression": "0 0 3 * * ?",
        "timezone_id": "UTC",
        "pause_status": "PAUSED",
    }


def test_fingerprint_ignores_compute_schedule_name_and_pipeline_id():
    base = template_fingerprint(_template())
    serverless = _template()
    serverless["tasks"][0].pop("environment_key")
    serverless["tasks"][0]["existing_cluster_id"] = "0101-abc"
    assert template_fingerprint(serverless) == base
    assert template_fingerprint(_template(schedule={"pause_status": "UNPAUSED"}, name="other")) == base
    with_pipeline = _template()
    with_pipeline["tasks"][0]["notebook_task"]["base_parameters"]["pipeline_id"] = "3"
    assert template_fingerprint(with_pipeline) == base


@pytest.mark.parametrize(
    "change",
    [
        lambda t: t["tasks"][0]["notebook_task"].update(notebook_path="/Workspace/other"),
        lambda t: t["tasks"][0]["notebook_task"]["base_parameters"].update(output_catalog="other"),
        lambda t: t.update(run_as={"service_principal_name": "other"}),
        lambda t: t.update(timeout_seconds=60),
    ],
)
def test_fingerprint_changes_with_what_a_run_does(change):
    template = _template()
    change(template)
    assert template_fingerprint(template) != template_fingerprint(_template())


def test_pipeline_app_tag_names_the_app_and_its_database():
    assert pipeline_app_tag("aumv", "db1") == "aumv/db1"


# ---------------------------------------------------------------------------
# Lifecycle SQL
# ---------------------------------------------------------------------------


def _parses(sql: str) -> None:
    text = sql.replace("VALUES %s", "VALUES (1, 'p', 'k', 'r', 0, NULL, 'ACTIVE', NOW(), 1.0, 1)").replace("%s", "1")
    assert sqlglot.parse_one(text, read="postgres") is not None


@pytest.mark.parametrize("kind", [lc.PATTERN, lc.GROUP])
def test_lifecycle_sql_parses_as_postgres(kind):
    for sql in (
        lc.recompute_sql(kind),
        lc.recompute_sql(kind, by_keys=True),
        lc.archive_orphans_sql(kind),
    ):
        _parses(sql)
    for sql in (
        lc.UPSERT_MEMBERSHIPS,
        lc.SWEEP_MEMBERSHIPS,
        lc.DELETE_PIPELINE_MEMBERSHIPS,
        lc.PIPELINE_MEMBERSHIP_KEYS,
    ):
        _parses(sql)


def test_membership_template_matches_the_row_shape():
    assert lc.MEMBERSHIP_TEMPLATE.count("%s") == 6
    assert lc.UPSERT_MEMBERSHIPS.count("%s") == 1


def test_sweep_is_scoped_to_the_pipeline_and_archives_on_the_fifth_miss():
    sql = lc.SWEEP_MEMBERSHIPS
    assert "WHERE pipeline_id = %s AND last_seen_run_id != %s AND state IN ('ACTIVE', 'STALE')" in sql
    assert "WHEN missed_run_count >= 4 THEN 'ARCHIVED' WHEN missed_run_count >= 1 THEN 'STALE'" in sql
    assert "missed_run_count = missed_run_count + 1" in sql


def test_recompute_takes_the_best_membership_and_leaves_states_it_does_not_own():
    sql = lc.recompute_sql(lc.GROUP)
    assert "CASE m.state WHEN 'ACTIVE' THEN 0 WHEN 'STALE' THEN 1 ELSE 2 END, m.missed_run_count" in sql
    assert "c.group_state IN ('ACTIVE', 'SUGGESTED', 'STALE', 'ARCHIVED')" in sql
    assert "COVERED" not in sql and "INVALID" not in sql and "FINALIZED" not in sql
    assert "archived_at = CASE WHEN b.state = 'ARCHIVED' THEN COALESCE(c.archived_at, NOW()) ELSE NULL END" in sql
    assert "pipeline_id = %s AND kind = 'group'" in sql
    pattern = lc.recompute_sql(lc.PATTERN, by_keys=True)
    assert "c.candidate_state IN ('ACTIVE', 'STALE', 'ARCHIVED')" in pattern and "m.candidate_key = ANY(%s)" in pattern


def test_orphans_are_archived_only_when_no_pipeline_tracks_them():
    sql = lc.archive_orphans_sql(lc.PATTERN)
    assert "candidate_state IN ('ACTIVE', 'STALE')" in sql
    assert "NOT EXISTS (SELECT 1 FROM automated_uc_metric_views.pipeline_candidates m WHERE m.kind = 'pattern'" in sql


def test_unknown_kind_is_refused():
    with pytest.raises(ValueError):
        lc.recompute_sql("view")


# ---------------------------------------------------------------------------
# Staging retention and job ids
# ---------------------------------------------------------------------------


def test_retention_keeps_runs_of_other_pipelines_still_in_progress():
    stamps = [(f"r{i}", 100 - i) for i in range(8)]
    kept = select_retained_run_ids(stamps, "cur", keep_n=2, running_run_ids=["r7", "bad id"])
    assert kept == sorted(["cur", "r0", "r1", "r7"])


def test_job_id_list_is_digits_only_and_append_only():
    assert parse_job_ids('["12", "x", 3, ""]') == ["3", "12"]
    assert parse_job_ids("not json") == []
    assert merge_job_ids('["12"]', ["5", "abc", None]) == ["5", "12"]


def test_deployment_rows_add_discovery_job_ids_without_dropping_stored_ones(monkeypatch):
    monkeypatch.setenv("DISCOVERY_JOB_ID", "100")
    monkeypatch.delenv("ADOPTION_JOB_ID", raising=False)
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    rows = dict(deployment_config_rows({DISCOVERY_JOB_IDS_CONFIG_KEY: '["7"]'}, job_ids=[200]))
    assert json.loads(rows[DISCOVERY_JOB_IDS_CONFIG_KEY]) == ["7", "100", "200"]
    assert deployment_config_rows({DISCOVERY_JOB_IDS_CONFIG_KEY: '["7", "100"]'}) == []


def test_columns_cache_rows_are_written_once_per_table_in_key_order():
    from pathlib import Path

    notebook = (Path(__file__).resolve().parents[2] / "app/notebooks/run_discovery.py").read_text(encoding="utf-8")
    assert "by_key[(catalog, schema, table)] = (" in notebook
    assert "rows = [by_key[key] for key in sorted(by_key)]" in notebook


def test_fingerprint_does_not_depend_on_key_order_and_is_short():
    template = _template(timeout_seconds=60, health={"rules": []})
    reordered = dict(reversed(list(template.items())))
    reordered["tasks"] = [dict(reversed(list(template["tasks"][0].items())))]
    assert template_fingerprint(reordered) == template_fingerprint(template)
    assert len(template_fingerprint(template)) == 16


def test_membership_rows_are_unique_per_candidate_and_the_last_one_wins():
    rows = [(1, "group", "g1", "r", 1.0, 1.0), (1, "group", "g2", "r", 2.0, 2.0), (1, "group", "g1", "r", 9.0, 9.0)]
    assert lc.unique_memberships(rows) == [(1, "group", "g1", "r", 9.0, 9.0), (1, "group", "g2", "r", 2.0, 2.0)]
    assert lc.unique_memberships([]) == []
