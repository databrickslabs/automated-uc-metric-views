"""Pipeline: trigger discovery via Databricks Job and monitor progress."""

import json
import logging
import uuid

from fastapi import APIRouter, Body, Depends, HTTPException, Request

from src.failure_reasons import failure_reason
from src.pipeline_jobs import template_fingerprint

from .. import discovery_pipelines as pipelines_service
from ..auth import caller_context_or_none, caller_is_admin_or_false, get_user_email, require_admin
from ..db import execute, fetch_all, fetch_one, insert_with_generated_id
from ..discovery_compute import (
    list_clusters,
    list_node_types,
    update_discovery_job_compute,
)
from ..discovery_job_params import deployment_config_rows, notebook_params_from_config
from ..models import PipelineRunRequest
from ..redact import error_text_for, identity_view, new_error_id

logger = logging.getLogger(__name__)
router = APIRouter()

S = "automated_uc_metric_views"
# Stored run errors are generic plus an error_id. The job's own message can echo statement text, so the
# full text is logged under the id and never written to pipeline_runs.stats.
RUN_FAILED_REASON = "the discovery job failed"
TRIGGER_FAILED_REASON = "the discovery job could not be started"

_MAX_NUM_WORKERS = 256


def _run_error_text(run_id, state_message, fallback: str) -> str:
    """Stored error for a failed run: the generic reason and an error_id. The job's message is logged, not stored."""
    return failure_reason(RUN_FAILED_REASON, state_message or fallback, context=f"pipeline run {run_id}")


def _trigger_error_text(run_id, exc) -> str:
    return failure_reason(TRIGGER_FAILED_REASON, exc, context=f"pipeline run {run_id}")


def _effective_num_workers(cfg: dict, body: PipelineRunRequest) -> int:
    """Worker count for the discovery cluster: the request's value or the saved setting, clamped to 1..256."""
    if body.num_workers is not None:
        return max(1, min(_MAX_NUM_WORKERS, int(body.num_workers)))
    raw = (cfg.get("discovery_num_workers") or "8").strip()
    try:
        return max(1, min(_MAX_NUM_WORKERS, int(raw)))
    except ValueError:
        return 8


def _resolve_compute_target(cfg: dict, body: PipelineRunRequest) -> dict:
    """Return {kind: serverless|classic|existing, ...} for discovery job compute."""
    cm = (body.compute_mode or "").strip().lower()
    if cm == "serverless":
        return {"kind": "serverless"}
    if cm in ("new_cluster", "classic"):
        nid = (body.cluster_type or cfg.get("discovery_cluster_node_type_id") or "").strip()
        if not nid:
            raise ValueError("cluster_type (node_type_id) is required for new_cluster mode")
        return {
            "kind": "classic",
            "node_type_id": nid,
            "num_workers": _effective_num_workers(cfg, body),
        }
    if cm == "existing_cluster":
        eid = (body.existing_cluster_id or cfg.get("discovery_existing_cluster_id") or "").strip()
        if not eid:
            raise ValueError("existing_cluster_id is required for existing_cluster mode")
        return {"kind": "existing", "existing_cluster_id": eid}

    # Requests that set only cluster_type (no compute_mode)
    if body.cluster_type is not None and str(body.cluster_type).strip() != "":
        ct = str(body.cluster_type).strip()
        if ct.lower() == "serverless":
            return {"kind": "serverless"}
        return {
            "kind": "classic",
            "node_type_id": ct,
            "num_workers": _effective_num_workers(cfg, body),
        }

    mode = (cfg.get("discovery_compute_mode") or "serverless").strip().lower()
    if mode == "existing_cluster":
        eid = (cfg.get("discovery_existing_cluster_id") or "").strip()
        if eid:
            return {"kind": "existing", "existing_cluster_id": eid}
    if mode in ("classic", "new_cluster"):
        nid = (cfg.get("discovery_cluster_node_type_id") or "").strip()
        if nid:
            return {
                "kind": "classic",
                "node_type_id": nid,
                "num_workers": _effective_num_workers(cfg, body),
            }
    return {"kind": "serverless"}


def _persist_compute_prefs(
    cfg: dict,
    *,
    resolved: dict,
    num_workers: int,
    user_email: str,
) -> None:
    kind = resolved["kind"]
    if kind == "serverless":
        store_mode = "serverless"
        node_id = ""
        eid = ""
    elif kind == "classic":
        store_mode = "new_cluster"
        node_id = resolved["node_type_id"]
        eid = ""
    else:
        store_mode = "existing_cluster"
        node_id = ""
        eid = resolved["existing_cluster_id"]

    for key, val in (
        ("discovery_compute_mode", store_mode),
        ("discovery_cluster_node_type_id", node_id),
        ("discovery_existing_cluster_id", eid),
        ("discovery_num_workers", str(num_workers)),
    ):
        execute(
            f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
            "VALUES (%s, %s, NOW(), %s) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
            "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
            (key, val, user_email),
        )


def _get_sdk_client():
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def _enum_val(enum_or_str) -> str:
    """Extract the plain string value from a Databricks SDK enum or string."""
    if enum_or_str is None:
        return ""
    if hasattr(enum_or_str, "value"):
        return str(enum_or_str.value)
    return str(enum_or_str)


def _json_dict_or_none(raw):
    if not raw:
        return None
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _update_terminal_run_state(run_id: str, status: str, error_detail: str = "") -> None:
    if status == "COMPLETED" and not error_detail:
        execute(
            f"UPDATE {S}.pipeline_runs SET status = %s, completed_at = NOW() WHERE run_id = %s AND status = 'RUNNING'",
            (status, run_id),
        )
        return
    execute(
        f"UPDATE {S}.pipeline_runs SET status = %s, completed_at = NOW(), "
        f"stats = COALESCE(stats, '{{}}'::jsonb) || %s::jsonb "
        f"WHERE run_id = %s AND status = 'RUNNING'",
        (status, json.dumps({"error": error_detail[:2000]}), run_id),
    )


def _repair_false_failed_run(run_id: str) -> None:
    """Repair FAILED rows for notebook exits that actually completed successfully."""
    pr = fetch_one(f"SELECT status, stats FROM {S}.pipeline_runs WHERE run_id = %s", (run_id,))
    if not pr or pr.get("status") != "FAILED":
        return

    row = fetch_one(
        f"SELECT step_key, metrics FROM {S}.pipeline_steps "
        f"WHERE run_id = %s AND status = 'COMPLETED' "
        f"AND step_key IN ('SAVING_RESULTS', 'COMPLETE') "
        f"ORDER BY id DESC LIMIT 1",
        (run_id,),
    )
    if not row:
        return

    metrics = _json_dict_or_none(row.get("metrics")) or {}
    stats = _json_dict_or_none(pr.get("stats")) or {}
    error_payload = _json_dict_or_none(stats.get("error"))

    should_repair = row.get("step_key") == "SAVING_RESULTS"
    if row.get("step_key") == "COMPLETE" and metrics.get("reason") == "no_patterns_after_thresholds":
        should_repair = True
    if error_payload and error_payload.get("status") in {"empty", "completed"}:
        should_repair = True

    if not should_repair:
        return

    patched_stats = dict(stats)
    if error_payload and error_payload.get("status") in {"empty", "completed"}:
        patched_stats.pop("error", None)
        if error_payload.get("status") == "empty":
            patched_stats["empty_run"] = True

    execute(
        f"UPDATE {S}.pipeline_runs SET status = 'COMPLETED', stats = %s::jsonb WHERE run_id = %s",
        (json.dumps(patched_stats), run_id),
    )


def _job_run_indicates_success(job_run) -> bool:
    """Use notebook task outcome when parent multi-task run is misleading."""
    if not job_run or not job_run.state:
        return False
    rs = _enum_val(job_run.state.result_state)
    if rs == "SUCCESS":
        return True
    tasks = getattr(job_run, "tasks", None) or []
    for t in tasks:
        st = getattr(t, "state", None)
        trs = _enum_val(st.result_state) if st else ""
        if trs == "SUCCESS" and getattr(t, "notebook_task", None) is not None:
            return True
    return False


@router.get("/pipeline/node-types", dependencies=[Depends(require_admin)])
def get_pipeline_node_types(request: Request):
    """List cluster node types using the app service principal."""
    try:
        return list_node_types()
    except Exception as e:
        logger.exception("pipeline node-types failed")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/pipeline/clusters", dependencies=[Depends(require_admin)])
def get_pipeline_clusters(request: Request):
    """List interactive clusters that are up (RUNNING/PENDING/...) for attaching to the discovery job."""
    try:
        return list_clusters()
    except Exception as e:
        logger.exception("pipeline clusters failed")
        raise HTTPException(status_code=500, detail=str(e))


def _patch_compute(w, job_id, resolved) -> None:
    """Point the job's notebook task at the compute chosen for this run."""
    if resolved["kind"] == "serverless":
        update_discovery_job_compute(
            w,
            job_id,
            serverless=True,
            node_type_id=None,
            num_workers=8,
            existing_cluster_id=None,
        )
    elif resolved["kind"] == "classic":
        update_discovery_job_compute(
            w,
            job_id,
            serverless=False,
            node_type_id=resolved["node_type_id"],
            num_workers=resolved["num_workers"],
            existing_cluster_id=None,
        )
    else:
        update_discovery_job_compute(
            w,
            job_id,
            serverless=False,
            node_type_id=None,
            num_workers=8,
            existing_cluster_id=resolved["existing_cluster_id"],
        )


def _pipeline_for_run(pipeline_id):
    """The pipeline a run belongs to: the given one, or the Default pipeline (created on first use)."""
    if pipeline_id is None:
        row = pipelines_service.default_pipeline()
        if row is None:
            row = pipelines_service.ensure_default_pipeline(_get_sdk_client())
    else:
        row = pipelines_service.get_pipeline(int(pipeline_id))
        if row is None:
            raise HTTPException(status_code=404, detail="Discovery pipeline not found.")
    if not row or row.get("status") != "READY" or not row.get("job_id"):
        raise HTTPException(status_code=409, detail="The discovery pipeline is not ready to run.")
    return row


def _sync_if_template_changed(w, row) -> None:
    template, effective = pipelines_service.template_job(w)
    if row.get("template_fingerprint") != template_fingerprint(template):
        pipelines_service.sync_pipeline_job(w, row, template, effective)


def persist_deployment_config(cfg: dict) -> None:
    """Store the app principal and the adoption job id before a run, for this run and for scheduled runs.

    The app principal list keeps earlier deployments' principals, so their probes stay excluded from mining.
    Internal keys: never editable, never returned by /config.
    """
    for row in deployment_config_rows(cfg):
        execute(
            f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
            "VALUES (%s, %s, NOW(), 'app') "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
            "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
            row,
        )


@router.post("/pipeline/run", dependencies=[Depends(require_admin)])
def trigger_pipeline(
    request: Request,
    body: PipelineRunRequest = Body(default_factory=PipelineRunRequest),
):
    user_email = get_user_email(request)
    run_id = str(uuid.uuid4())[:12]

    config_rows = fetch_all(f"SELECT key, value FROM {S}.discovery_config")
    cfg = {r["key"]: r["value"] for r in config_rows}

    persist_deployment_config(cfg)

    try:
        resolved = _resolve_compute_target(cfg, body)
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err)) from err

    nw_persist = resolved["num_workers"] if resolved["kind"] == "classic" else _effective_num_workers(cfg, body)
    discovery_pipeline = _pipeline_for_run(body.pipeline_id)
    job_id = int(discovery_pipeline["job_id"])

    insert_with_generated_id(
        f"{S}.pipeline_runs",
        f"INSERT INTO {S}.pipeline_runs (id, run_id, job_id, started_at, status, triggered_by, pipeline_id) "
        "VALUES (%s, %s, %s, NOW(), 'RUNNING', %s, %s)",
        (run_id, job_id, user_email, int(discovery_pipeline["id"])),
    )

    insert_with_generated_id(
        f"{S}.activity_log",
        f"INSERT INTO {S}.activity_log (id, event_type, entity_type, message, user_email) "
        "VALUES (%s, 'PIPELINE_STARTED', 'pipeline', %s, %s)",
        (f"Pattern discovery started (run: {run_id})", user_email),
    )

    try:
        w = _get_sdk_client()
        notebook_params = notebook_params_from_config(
            cfg, run_id, snapshot=discovery_pipeline.get("settings") or {}, pipeline_id=int(discovery_pipeline["id"])
        )
        if not discovery_pipeline.get("is_default"):
            _sync_if_template_changed(w, discovery_pipeline)

        # A re-sync of the same job (app start) must not interleave with this compute patch.
        with pipelines_service.job_lock(job_id):
            _patch_compute(w, job_id, resolved)
            job_run = w.jobs.run_now(job_id=job_id, notebook_params=notebook_params)
        databricks_run_id = job_run.run_id

        execute(
            f"UPDATE {S}.pipeline_runs SET databricks_run_id = %s WHERE run_id = %s",
            (databricks_run_id, run_id),
        )
        logger.info(
            "Triggered job job_id=%s databricks_run_id=%s run_id=%s compute=%s",
            job_id,
            databricks_run_id,
            run_id,
            resolved["kind"],
        )

        _persist_compute_prefs(
            cfg,
            resolved=resolved,
            num_workers=nw_persist,
            user_email=user_email,
        )

    except Exception as e:
        logger.exception("Failed to trigger Databricks Job")
        execute(
            f"UPDATE {S}.pipeline_runs SET status='FAILED', completed_at=NOW(), stats=%s WHERE run_id=%s",
            (json.dumps({"error": _trigger_error_text(run_id, e)}), run_id),
        )
        raise HTTPException(status_code=500, detail=f"Failed to trigger discovery job: {e}")

    row = fetch_one(f"SELECT * FROM {S}.pipeline_runs WHERE run_id = %s", (run_id,))
    return {"run": row}


@router.get("/pipeline/{run_id}/steps")
def get_pipeline_steps(run_id: str, request: Request):
    # GET never writes for non-admins: repairs and terminal-state updates are admin-driven.
    admin = caller_is_admin_or_false(request)
    if admin:
        _repair_false_failed_run(run_id)

    steps = fetch_all(
        f"SELECT id, run_id, step_key, label, status, detail, started_at, completed_at, "
        f"duration_sec, metrics "
        f"FROM {S}.pipeline_steps WHERE run_id = %s ORDER BY id ASC",
        (run_id,),
    )
    run = fetch_one(
        _RUN_SUMMARY_SQL,
        (run_id,),
    )

    run_page_url = None
    if run and run.get("databricks_run_id"):
        try:
            w = _get_sdk_client()
            job_run = w.jobs.get_run(run_id=int(run["databricks_run_id"]))
            run_page_url = job_run.run_page_url

            fresh_run = fetch_one(
                f"SELECT status FROM {S}.pipeline_runs WHERE run_id = %s",
                (run_id,),
            )
            current_db_status = fresh_run.get("status") if fresh_run else run.get("status")

            if current_db_status == "RUNNING" and job_run.state:
                lcs = _enum_val(job_run.state.life_cycle_state)
                rs = _enum_val(job_run.state.result_state)
                if lcs in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
                    ok = _job_run_indicates_success(job_run)
                    new_status = "COMPLETED" if ok else "FAILED"
                    error_detail = (
                        ""
                        if ok
                        else _run_error_text(run_id, job_run.state.state_message, f"Job {lcs} with result {rs}")
                    )
                    if admin:
                        _update_terminal_run_state(run_id, new_status, error_detail)
                    elif run is not None:
                        # Non-admin reads report the reconciled status for this response only; nothing is stored.
                        run = {**run, "status": new_status}
            if admin:
                run = fetch_one(
                    _RUN_SUMMARY_SQL,
                    (run_id,),
                )
        except Exception as e:  # noqa: BLE001 - the stored run is returned when the Jobs API cannot be reached
            logger.warning("Failed to check job status: %s", e)

    if not admin:
        # Step detail and metrics can echo job or warehouse text; the Jobs run page link is an admin detail.
        steps = [{k: v for k, v in step.items() if k not in ("detail", "metrics")} for step in steps]
        run_page_url = None
    return {"steps": steps, "run": run, "run_page_url": run_page_url}


@router.get("/pipeline/{run_id}/job-status")
def get_job_status(run_id: str, request: Request):
    """Fallback: check job status directly from Jobs API. Read-only; the run page link is admin-only."""
    admin = caller_is_admin_or_false(request)
    run = fetch_one(
        f"SELECT databricks_run_id FROM {S}.pipeline_runs WHERE run_id = %s",
        (run_id,),
    )
    if not run or not run.get("databricks_run_id"):
        raise HTTPException(status_code=404, detail="No Databricks run ID found")

    try:
        w = _get_sdk_client()
        job_run = w.jobs.get_run(run_id=int(run["databricks_run_id"]))
        return {
            "databricks_run_id": run["databricks_run_id"],
            "state": _enum_val(job_run.state.life_cycle_state) if job_run.state else None,
            "result_state": _enum_val(job_run.state.result_state)
            if job_run.state and job_run.state.result_state
            else None,
            "run_page_url": job_run.run_page_url if admin else None,
        }
    except Exception as e:  # noqa: BLE001 - a Jobs API failure is answered with a generic error and an error id
        error_id = new_error_id()
        logger.warning("Failed to get job status error_id=%s: %s", error_id, e)
        detail = error_text_for(
            f"Failed to get job status: {e}",
            is_admin=admin,
            generic="Failed to get job status. Ask an app admin for the details.",
        )
        raise HTTPException(status_code=500, detail=f"{detail} (error_id {error_id})")


# A run with no pipeline id belongs to the Default pipeline.
_RUN_SUMMARY_SQL = (
    "SELECT r.run_id, r.status, r.queries_analyzed, r.patterns_found, r.elapsed_sec, r.databricks_run_id, "
    "COALESCE(p.name, d.name) AS pipeline_name "
    f"FROM {S}.pipeline_runs r "
    f"LEFT JOIN {S}.discovery_pipelines p ON p.id = r.pipeline_id "
    f"LEFT JOIN {S}.discovery_pipelines d ON d.is_default AND r.pipeline_id IS NULL "
    "WHERE r.run_id = %s"
)
_RUN_LIST_SQL = (
    "SELECT r.id, r.run_id, r.started_at, r.completed_at, r.status, r.queries_analyzed, r.patterns_found, "
    "r.trie_nodes, r.elapsed_sec, r.triggered_by, r.databricks_run_id, "
    "COALESCE(r.pipeline_id, d.id) AS pipeline_id, COALESCE(p.name, d.name) AS pipeline_name "
    f"FROM {S}.pipeline_runs r "
    f"LEFT JOIN {S}.discovery_pipelines p ON p.id = r.pipeline_id "
    f"LEFT JOIN {S}.discovery_pipelines d ON d.is_default AND r.pipeline_id IS NULL "
    "ORDER BY r.started_at DESC LIMIT 20"
)


@router.get("/pipeline/runs")
def list_pipeline_runs(request: Request):
    admin = caller_is_admin_or_false(request)
    rows = fetch_all(_RUN_LIST_SQL)

    # Repairing a run and writing its terminal state are admin actions: other callers read the stored state.
    if admin:
        for r in rows:
            if r.get("status") == "FAILED":
                _repair_false_failed_run(r["run_id"])
        rows = fetch_all(_RUN_LIST_SQL)

        running = [r for r in rows if r.get("status") == "RUNNING" and r.get("databricks_run_id")]
        if running:
            try:
                w = _get_sdk_client()
                for r in running:
                    try:
                        job_run = w.jobs.get_run(run_id=int(r["databricks_run_id"]))
                        if not job_run.state:
                            continue
                        lcs = _enum_val(job_run.state.life_cycle_state)
                        if lcs in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
                            ok = _job_run_indicates_success(job_run)
                            rs = _enum_val(job_run.state.result_state)
                            new_status = "COMPLETED" if ok else "FAILED"
                            error_msg = (
                                ""
                                if ok
                                else _run_error_text(r.get("run_id"), job_run.state.state_message, f"Job {lcs}/{rs}")
                            )
                            _update_terminal_run_state(r["run_id"], new_status, error_msg)
                            r["status"] = new_status
                    except Exception as e:  # noqa: BLE001 - one run's update failure must not stop the list
                        logger.warning("Error updating pipeline run %s: %s", r.get("run_id"), e)
            except Exception as e:  # noqa: BLE001 - the stored states are listed when polling fails
                logger.warning("Error polling pipeline run statuses: %s", e)

    # Who triggered a run is an admin detail: non-admins see is_owner instead.
    ctx = caller_context_or_none(request)
    admin = bool(ctx and ctx.is_admin)
    identities = ctx.identities if ctx else frozenset()
    rows = [identity_view(r, "triggered_by", is_admin=admin, identities=identities) for r in rows]
    return {"runs": rows}
