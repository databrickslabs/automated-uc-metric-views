"""Discovery pipelines: the Default pipeline (the bundle's discovery job) and the pipeline jobs made from it.

Every pipeline is a row in discovery_pipelines with its snapshot of the discovery settings and its schedule, and runs
on its own job. The Default pipeline's job is the bundle job; it is the template of the others
(src/pipeline_jobs.py). On start, in a background thread, the app grants the jobs' Postgres role access to its
tables, bootstraps the Default row and brings the pipeline jobs in line with the bundle job.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from typing import Any, Dict, Mapping, Optional

from src import pipeline_lifecycle as lifecycle
from src.pipeline_jobs import (
    DEFAULT_PIPELINE_CRON,
    TemplateRunsAsUser,
    clone_job_settings,
    job_schedule,
    pipeline_app_tag,
    template_fingerprint,
    template_service_principal,
)

from .db import execute, fetch_all, fetch_one, get_conn, insert_with_generated_id
from .discovery_compute import resolve_adoption_job_id, resolve_discovery_job_id
from .discovery_job_params import deployment_config_rows, pipeline_settings
from .schema import grant_job_roles

logger = logging.getLogger(__name__)

S = "automated_uc_metric_views"
DEFAULT_PIPELINE_NAME = "Default"


def config_map() -> Dict[str, str]:
    return {r["key"]: r["value"] for r in fetch_all(f"SELECT key, value FROM {S}.discovery_config")}


def job_settings(ws: Any, job_id: int) -> Dict[str, Any]:
    """The job's settings in the Jobs API 2.2 shape."""
    return ws.jobs.get(job_id=job_id).settings.as_dict()


def initial_default_schedule(template: Mapping[str, Any]) -> tuple[str, bool]:
    """(cron, paused) of a new Default row: the bundle job's cron, paused until an admin resumes the pipeline."""
    cron = str(((template.get("schedule") or {}).get("quartz_cron_expression")) or "").strip()
    return cron or DEFAULT_PIPELINE_CRON, True


def default_pipeline() -> Optional[Dict[str, Any]]:
    return fetch_one(f"SELECT * FROM {S}.discovery_pipelines WHERE is_default")


def ensure_default_pipeline(ws: Any) -> Dict[str, Any]:
    """Create the Default row from the current Settings, or point it at the bundle job and its fingerprint."""
    job_id = resolve_discovery_job_id()
    template = job_settings(ws, job_id)
    fingerprint = template_fingerprint(template)
    row = default_pipeline()
    if row is None:
        cfg = config_map()
        cron, paused = initial_default_schedule(template)
        insert_with_generated_id(
            f"{S}.discovery_pipelines",
            f"INSERT INTO {S}.discovery_pipelines "
            "(id, name, job_id, is_default, status, settings, schedule_cron, paused, template_fingerprint, "
            "created_by, created_at) "
            "VALUES (%s, %s, %s, TRUE, 'READY', %s::jsonb, %s, %s, %s, 'bootstrap', NOW()) "
            "ON CONFLICT DO NOTHING",
            (DEFAULT_PIPELINE_NAME, job_id, json.dumps(pipeline_settings(cfg)), cron, paused, fingerprint),
        )
        logger.info("Created the Default discovery pipeline on job %s", job_id)
    elif int(row.get("job_id") or 0) != job_id or row.get("template_fingerprint") != fingerprint:
        # A re-created bundle job has a new id; a deploy can change what the template runs.
        execute(
            f"UPDATE {S}.discovery_pipelines SET job_id = %s, template_fingerprint = %s, updated_at = NOW() "
            "WHERE id = %s",
            (job_id, fingerprint, row["id"]),
        )
    return default_pipeline() or {}


def job_identities(ws: Any) -> list[str]:
    """Application IDs of the service principals the discovery and adoption jobs run as (none when they run as a user)."""
    identities: list[str] = []
    for job_id in (resolve_discovery_job_id(), resolve_adoption_job_id()):
        if job_id is None:
            continue
        job = ws.jobs.get(job_id=job_id)
        principal = template_service_principal(job.settings.as_dict(), str(getattr(job, "run_as_user_name", "") or ""))
        if principal and principal not in identities:
            identities.append(principal)
    return identities


def bootstrap_pipelines(ws: Any = None) -> None:
    """The jobs' Postgres role grants, the Default row, then the pipeline jobs brought in line with the template.

    Errors are logged; the app keeps serving.
    """
    try:
        if ws is None:
            from databricks.sdk import WorkspaceClient

            ws = WorkspaceClient()
        try:
            grant_job_roles(job_identities(ws))
        except Exception:
            logger.exception("Job role grants failed")
        row = ensure_default_pipeline(ws)
        if row.get("id") is not None:
            # Scheduled runs read the deployment wiring (adoption job, app principals, discovery jobs) from here.
            persist_job_ids([p["job_id"] for p in list_pipelines() if p.get("job_id")])
            sync_all(ws)
    except Exception:
        logger.exception("Discovery pipeline bootstrap failed")


# ---------------------------------------------------------------------------
# Pipeline jobs
# ---------------------------------------------------------------------------

# One app process runs these: an in-process lock per job keeps a re-sync and a Run now compute patch apart.
_job_locks: Dict[int, threading.Lock] = {}
_job_locks_guard = threading.Lock()


def job_lock(job_id: int) -> threading.Lock:
    with _job_locks_guard:
        return _job_locks.setdefault(int(job_id), threading.Lock())


def app_tag() -> str:
    """Tag that ties pipeline jobs to this deployment: the app name and its Lakebase database."""
    return pipeline_app_tag(
        (os.getenv("DATABRICKS_APP_NAME") or "automated-uc-metric-views").strip(),
        (os.getenv("PGDATABASE") or "databricks_postgres").strip(),
    )


def template_job(ws: Any) -> tuple[Dict[str, Any], str]:
    """(settings, run_as_user_name) of the bundle discovery job, the template of every pipeline job."""
    job = ws.jobs.get(job_id=resolve_discovery_job_id())
    return job.settings.as_dict(), str(getattr(job, "run_as_user_name", "") or "")


def pipelines_supported(ws: Any) -> Optional[str]:
    """None when the app can create pipeline jobs, else the reason (the template runs as a user)."""
    template, effective = template_job(ws)
    if template_service_principal(template, effective) is None:
        return (
            "The discovery job runs as a user, so the app cannot create pipeline jobs. Deploy the bundle with a "
            "run-as service principal (target prod) to add pipelines; the Default pipeline still runs."
        )
    return None


def apply_job_schedule(ws: Any, job_id: int, cron: str, paused: bool) -> None:
    """Set a job's schedule with an explicit pause status (jobs.update is a partial update)."""
    from databricks.sdk.service.jobs import CronSchedule, JobSettings, PauseStatus

    schedule = CronSchedule(
        quartz_cron_expression=cron,
        timezone_id="UTC",
        pause_status=PauseStatus.PAUSED if paused else PauseStatus.UNPAUSED,
    )
    ws.jobs.update(job_id=job_id, new_settings=JobSettings(schedule=schedule))


def template_acl_for_pipeline_job(acl: list, app_principal: str) -> list:
    """The template job's direct permissions as entries for a pipeline job.

    The app's own principal is skipped: it creates the pipeline job, so it owns it, and a CAN_MANAGE entry for it would
    replace that ownership. The template's owner (the deployer) gets CAN_MANAGE, so it can see and delete the job.
    """
    entries = []
    for entry in acl:
        principal = {k: entry[k] for k in ("user_name", "group_name", "service_principal_name") if entry.get(k)}
        service_principal = str(principal.get("service_principal_name") or "").lower()
        if not principal or (app_principal and service_principal == app_principal.lower()):
            continue
        levels = [p.get("permission_level") for p in entry.get("all_permissions") or [] if not p.get("inherited")]
        level = "CAN_MANAGE" if "IS_OWNER" in levels else next((lvl for lvl in levels if lvl), None)
        if level:
            entries.append({**principal, "permission_level": level})
    return entries


def _copy_template_acl(ws: Any, job_id: int) -> None:
    """Give the pipeline job the template's permissions, so the deployer and the groups it trusts can see it."""
    acl = ws.permissions.get("jobs", str(resolve_discovery_job_id())).as_dict().get("access_control_list") or []
    entries = template_acl_for_pipeline_job(acl, (os.getenv("DATABRICKS_CLIENT_ID") or "").strip())
    if entries:
        ws.api_client.do("PATCH", f"/api/2.0/permissions/jobs/{job_id}", body={"access_control_list": entries})


def _job_body(row: Mapping[str, Any], template: Mapping[str, Any], effective: str, current=None) -> dict:
    return clone_job_settings(
        template,
        pipeline_id=int(row["id"]),
        pipeline_name=str(row["name"]),
        cron=str(row.get("schedule_cron") or DEFAULT_PIPELINE_CRON),
        paused=bool(row.get("paused")),
        app_tag=app_tag(),
        current=current,
        effective_run_as=effective,
    )


def persist_job_ids(job_ids) -> None:
    for key, value in deployment_config_rows(config_map(), job_ids=job_ids):
        execute(
            f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) VALUES (%s, %s, NOW(), 'app') "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at, "
            "updated_by = EXCLUDED.updated_by",
            (key, value),
        )


def get_pipeline(pipeline_id: int) -> Optional[Dict[str, Any]]:
    return fetch_one(f"SELECT * FROM {S}.discovery_pipelines WHERE id = %s", (pipeline_id,))


def list_pipelines() -> list:
    return fetch_all(f"SELECT * FROM {S}.discovery_pipelines ORDER BY is_default DESC, name")


def create_pipeline(
    ws: Any, *, name: str, settings: Mapping[str, Any], cron: str, paused: bool, user: str
) -> Dict[str, Any]:
    """Insert the row (PROVISIONING), create its job from the template, then mark it READY with the job id.

    A failure deletes the job if it was created and leaves the row in ERROR with the reason.
    """
    template, effective = template_job(ws)
    if template_service_principal(template, effective) is None:
        raise TemplateRunsAsUser(pipelines_supported(ws) or "the discovery job runs as a user")
    pipeline_id = insert_with_generated_id(
        f"{S}.discovery_pipelines",
        f"INSERT INTO {S}.discovery_pipelines "
        "(id, name, is_default, status, settings, schedule_cron, paused, created_by, created_at) "
        "VALUES (%s, %s, FALSE, 'PROVISIONING', %s::jsonb, %s, %s, %s, NOW()) RETURNING id",
        (name, json.dumps(pipeline_settings(settings)), cron, paused, user),
        fetch="val",
    )
    row = get_pipeline(int(pipeline_id)) or {}
    job_id = None
    try:
        body = _job_body(row, template, effective)
        job_id = int(ws.api_client.do("POST", "/api/2.2/jobs/create", body=body)["job_id"])
        _copy_template_acl(ws, job_id)
        execute(
            f"UPDATE {S}.discovery_pipelines SET job_id = %s, status = 'READY', error = NULL, "
            "template_fingerprint = %s, updated_at = NOW(), updated_by = %s WHERE id = %s",
            (job_id, template_fingerprint(template), user, pipeline_id),
        )
        persist_job_ids([job_id])
    except Exception as exc:
        logger.exception("Creating the job of pipeline %s failed", pipeline_id)
        if job_id is not None:
            try:
                ws.jobs.delete(job_id=job_id)
            except Exception:  # noqa: BLE001 - cleanup after a failed create; the pipeline is marked ERROR either way
                logger.warning("Could not delete job %s of the failed pipeline %s", job_id, pipeline_id)
        execute(
            f"UPDATE {S}.discovery_pipelines SET status = 'ERROR', error = %s, updated_at = NOW() WHERE id = %s",
            (str(exc)[:500], pipeline_id),
        )
    return get_pipeline(int(pipeline_id)) or {}


def sync_pipeline_job(ws: Any, row: Mapping[str, Any], template=None, effective: str = "") -> None:
    """Bring a pipeline job in line with the template and its row (name, schedule, parameters), keeping its compute."""
    if template is None:
        template, effective = template_job(ws)
    job_id = int(row["job_id"])
    with job_lock(job_id):
        current = job_settings(ws, job_id)
        body = _job_body(row, template, effective, current=current)
        ws.api_client.do("POST", "/api/2.2/jobs/reset", body={"job_id": job_id, "new_settings": body})
        _copy_template_acl(ws, job_id)
    execute(
        f"UPDATE {S}.discovery_pipelines SET template_fingerprint = %s, status = 'READY', error = NULL, "
        "updated_at = NOW() WHERE id = %s",
        (template_fingerprint(template), row["id"]),
    )


def sync_all(ws: Any) -> None:
    """On start: re-apply the Default schedule after a deploy, and re-sync pipeline jobs whose template changed."""
    template, effective = template_job(ws)
    fingerprint = template_fingerprint(template)
    for row in list_pipelines():
        try:
            if row.get("is_default"):
                current = template.get("schedule") or {}
                wanted = job_schedule(str(row["schedule_cron"]), bool(row["paused"]))
                if {k: current.get(k) for k in wanted} != wanted:
                    apply_job_schedule(ws, int(row["job_id"]), str(row["schedule_cron"]), bool(row["paused"]))
            elif row.get("job_id") and row.get("status") == "READY" and row.get("template_fingerprint") != fingerprint:
                sync_pipeline_job(ws, row, template, effective)
        except Exception as exc:  # noqa: BLE001 - one pipeline's sync failure must not stop the others
            logger.warning("Pipeline %s could not be synced with its job: %s", row.get("id"), exc)
            if not row.get("is_default"):
                execute(
                    f"UPDATE {S}.discovery_pipelines SET status = 'ERROR', error = %s, updated_at = NOW() WHERE id = %s",
                    (str(exc)[:500], row["id"]),
                )


def update_pipeline(ws: Any, row: Mapping[str, Any], changes: Mapping[str, Any], user: str) -> Dict[str, Any]:
    """Store the changed fields, then apply them to the job (the Default job only takes its schedule)."""
    merged = dict(row)
    merged.update(changes)
    if "settings" in changes:
        merged["settings"] = pipeline_settings(changes["settings"])
    execute(
        f"UPDATE {S}.discovery_pipelines SET name = %s, settings = %s::jsonb, schedule_cron = %s, paused = %s, "
        "updated_at = NOW(), updated_by = %s WHERE id = %s",
        (
            merged["name"],
            json.dumps(merged["settings"] or {}),
            merged["schedule_cron"],
            bool(merged["paused"]),
            user,
            row["id"],
        ),
    )
    fresh = get_pipeline(int(row["id"])) or {}
    if fresh.get("is_default"):
        apply_job_schedule(ws, int(fresh["job_id"]), str(fresh["schedule_cron"]), bool(fresh["paused"]))
    elif fresh.get("job_id"):
        sync_pipeline_job(ws, fresh)
    return get_pipeline(int(row["id"])) or {}


def _cancel_and_wait(ws: Any, job_id: int, timeout_sec: int = 180) -> None:
    ws.jobs.cancel_all_runs(job_id=job_id)
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if not list(ws.jobs.list_runs(job_id=job_id, active_only=True)):
            return
        time.sleep(5)
    raise TimeoutError(f"runs of job {job_id} did not stop within {timeout_sec} s")


def forget_pipeline_candidates(pipeline_id: int) -> None:
    """Drop a pipeline's memberships and recompute its candidates, under the candidate write lock.

    Candidates no other pipeline tracks are archived.
    """
    with get_conn() as conn:
        if conn is None:
            raise RuntimeError("Lakebase is not configured")
        with conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '300s'")
            cur.execute(lifecycle.XACT_LOCK_SQL, lifecycle.WRITE_LOCK)
            cur.execute(lifecycle.PIPELINE_MEMBERSHIP_KEYS, (pipeline_id,))
            keys = cur.fetchall()
            cur.execute(lifecycle.DELETE_PIPELINE_MEMBERSHIPS, (pipeline_id,))
            for kind in (lifecycle.PATTERN, lifecycle.GROUP):
                kind_keys = [key for row_kind, key in keys if row_kind == kind]
                if kind_keys:
                    cur.execute(lifecycle.recompute_sql(kind, by_keys=True), (kind_keys,))
                    cur.execute(lifecycle.archive_orphans_sql(kind), (kind_keys,))
            cur.execute(f"DELETE FROM {S}.discovery_pipelines WHERE id = %s", (pipeline_id,))
        conn.commit()


def delete_pipeline(ws: Any, row: Mapping[str, Any]) -> None:
    """Stop the pipeline's runs, delete its job, then its memberships and its row."""
    job_id = row.get("job_id")
    if job_id:
        try:
            _cancel_and_wait(ws, int(job_id))
            ws.jobs.delete(job_id=int(job_id))
        except Exception as exc:
            if "does not exist" not in str(exc).lower() and "not found" not in str(exc).lower():
                raise
    forget_pipeline_candidates(int(row["id"]))


def start_bootstrap_thread() -> threading.Thread:
    """Run bootstrap_pipelines off the startup path: it calls the Jobs API."""
    thread = threading.Thread(target=bootstrap_pipelines, name="aumv-pipelines-bootstrap", daemon=True)
    thread.start()
    return thread
