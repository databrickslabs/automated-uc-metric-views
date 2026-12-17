"""The discovery notebook runs one pipeline: its snapshot, its memberships, the write lock, Default-only work."""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
NOTEBOOK = (REPO / "app/notebooks/run_discovery.py").read_text(encoding="utf-8")
ADOPTION = (REPO / "app/notebooks/refresh_mv_adoption.py").read_text(encoding="utf-8")


def _squash(text: str) -> str:
    return re.sub(r"\s+", "", text)


CODE = _squash(NOTEBOOK)


def _at(snippet: str) -> int:
    return CODE.index(_squash(snippet))


def test_spark_work_runs_before_the_write_lock_and_the_delta_append_after_it():
    lock = _at("_acquire_write_lock()\n    if not lb_fetch(")
    assert _at(".applyInPandas(_profile_one_fingerprint") < lock
    assert _at("per_query.extend(attribute_join_keys(_sql") < lock
    assert _at("merged_groups = drop_system_source_groups(") < lock
    release = _at("    _release_write_lock()\n\n    # Per-predicate join attribution rows")
    assert lock < _at("INSERT INTO {S}.mv_candidates") < release
    assert lock < _at("INSERT INTO {S}.metric_view_candidates") < release
    assert release < _at("_attr_df.withColumn(")


def test_the_run_checks_its_pipeline_still_exists_under_the_lock():
    lock = _at("_acquire_write_lock()\n    if not lb_fetch(")
    assert lock < _at("was deleted during this run") < _at("INSERT INTO {S}.mv_candidates")


def test_lifecycle_sweeps_only_this_pipeline_and_recomputes_from_memberships():
    sweep = _at("lb_exec(lifecycle.SWEEP_MEMBERSHIPS, (discovery_pipeline_id, run_id))")
    assert sweep < _at("lb_exec(lifecycle.recompute_sql(_kind), (discovery_pipeline_id,))")
    assert "WHERE last_seen_run_id != %s AND candidate_state IN" not in NOTEBOOK
    assert "WHERE run_id != %s AND group_state IN" not in NOTEBOOK
    assert _at("_pattern_memberships.append(") < _at("lifecycle.unique_memberships(_pattern_memberships)")


def test_the_lock_is_released_on_every_path():
    tail = NOTEBOOK[NOTEBOOK.rindex("\nfinally:") :]
    assert "_release_write_lock()" in tail
    assert "pg_try_advisory_lock" not in NOTEBOOK  # the SQL comes from src/pipeline_lifecycle.py
    assert (
        _squash("cur.execute(TRY_LOCK_SQL, WRITE_LOCK)") in CODE
        and _squash("cur.execute(UNLOCK_SQL, WRITE_LOCK)") in CODE
    )


def test_feature_support_settings_come_from_the_run_parameters():
    select = NOTEBOOK[
        NOTEBOOK.index("_discovery_cfg_rows = lb_fetch(") : NOTEBOOK.index("_discovery_cfg = discovery_config_map")
    ]
    assert "feature_support" not in select
    assert "DISCOVERY_JOB_IDS_CONFIG_KEY" in select


def test_every_discovery_job_is_excluded_from_mining_and_adoption():
    assert _squash("*parse_job_ids(_discovery_cfg.get(DISCOVERY_JOB_IDS_CONFIG_KEY))") in CODE
    assert _squash("excluded_job_ids = sorted({*excluded_job_ids, *_stored_discovery_job_ids()})") in _squash(ADOPTION)
    assert ADOPTION.index("def lb_fetch(") < ADOPTION.index("excluded_job_ids = sorted({")


def test_cost_sync_and_the_adoption_hand_off_run_for_the_default_pipeline_only():
    assert _squash("if discovery_pipeline_is_default\n            else []") in CODE
    assert _squash("if _adoption_job_id.isdigit() and discovery_pipeline_is_default:") in CODE


def test_each_run_records_its_pipeline_and_the_lock_timings():
    assert _squash("UPDATE {S}.pipeline_runs SET pipeline_id = %s WHERE run_id = %s") in CODE
    assert _squash('"pipeline_id": discovery_pipeline_id,') in CODE
    assert _squash('"write_lock": dict(_write_lock_timings),') in CODE


def test_staging_retention_keeps_runs_in_progress():
    assert _squash("running_run_ids=[row[\"run_id\"] for row in running_rows]") in CODE
    assert "WHERE status = 'RUNNING' AND started_at > NOW() - INTERVAL '2 days'" in NOTEBOOK


def test_bundle_jobs_queue_a_run_started_while_another_runs():
    import yaml

    jobs = yaml.safe_load((REPO / "resources/jobs.yml").read_text(encoding="utf-8"))["resources"]["jobs"]
    for key in ("automated_uc_metric_views_discovery", "automated_uc_metric_views_adoption"):
        assert jobs[key]["queue"] == {"enabled": True}
        assert jobs[key]["max_concurrent_runs"] == 1


def test_membership_upserts_send_one_row_per_candidate():
    assert CODE.count(_squash("lifecycle.unique_memberships(")) == 2
