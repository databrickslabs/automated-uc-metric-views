"""Adoption job: trigger a refresh and report the last run.

POST /api/adoption/refresh  runs the adoption job (run_now) unless a run is still active.
GET  /api/adoption/status   reports the last run's state; a finished successful run marks the
                            impact snapshot stale so the next read of the Impact page rebuilds it.

Same trigger and poll pattern as the discovery job in routes/pipeline.py.
"""

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict

from fastapi import APIRouter, HTTPException, Request

from src.adoption import ADOPTION_LAST_COMPLETED_KEY

from ..auth import caller_is_admin_or_false, get_user_email
from ..cache_refresh import mark_cached_document_stale
from ..db import execute, fetch_one, fetch_val
from ..discovery_compute import resolve_adoption_job_id
from ..discovery_job_params import CONFIG_ONLY_DEFAULTS, adoption_notebook_params
from ..redact import error_text_for, new_error_id
from .impact import IMPACT_CACHE_KEY, IMPACT_PERIOD_DAYS
from .pipeline import _enum_val, _get_sdk_client

logger = logging.getLogger(__name__)
router = APIRouter()

S = "automated_uc_metric_views"
LAST_RUN_KEY = "adoption_last_run_id"
LAST_TRIGGER_KEY = "adoption_last_triggered_at"
LAST_INVALIDATED_RUN_KEY = "adoption_impact_invalidated_run_id"
TERMINAL_LIFECYCLE = ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")
# Any user may refresh, but not more than once per cooldown: each refresh is a job run on the SP.
ADOPTION_REFRESH_COOLDOWN_SEC = 600


def _config_value(key: str) -> str | None:
    value = fetch_val(f"SELECT value FROM {S}.discovery_config WHERE key = %s", (key,))
    return str(value).strip() if value not in (None, "") else None


def _store_config(key: str, value: str, user: str = "adoption") -> None:
    execute(
        f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
        "VALUES (%s, %s, NOW(), %s) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
        "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
        (key, value, user),
    )


def _run_state(w, run_id: int):
    run = w.jobs.get_run(run_id=run_id)
    state = getattr(run, "state", None)
    life = _enum_val(state.life_cycle_state) if state else None
    result = _enum_val(state.result_state) if state and state.result_state else None
    message = getattr(state, "state_message", None) if state else None
    return run, life, result, message


def _cooldown_remaining_sec(last_triggered_at: str | None) -> int:
    """Seconds left before another refresh may be triggered (0 when none is in the cooldown)."""
    if not last_triggered_at:
        return 0
    try:
        last = datetime.fromisoformat(last_triggered_at)
    except ValueError:
        return 0
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    elapsed = (datetime.now(timezone.utc) - last).total_seconds()
    return max(0, int(ADOPTION_REFRESH_COOLDOWN_SEC - elapsed))


# One conditional upsert on the trigger row. The new trigger time is written only when no trigger is
# recorded or the recorded one is at least a cooldown old. RETURNING yields a row only for the single
# caller that won, together with the value it replaced; a loser gets no row at all.
_CLAIM_REFRESH_SQL = (
    f"WITH previous AS (SELECT value FROM {S}.discovery_config WHERE key = %s) "
    f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
    "VALUES (%s, %s, NOW(), %s) "
    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
    "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by "
    "WHERE discovery_config.value IS NULL OR discovery_config.value = '' "
    "OR discovery_config.value::timestamptz <= %s::timestamptz "
    "RETURNING (SELECT value FROM previous) AS previous_value"
)


def _claim_refresh_slot(claimed_at: str, user: str) -> str | None:
    """Take the refresh slot atomically.

    Returns the previous trigger value ("" when there was none) to the one caller that wins, or None
    when another trigger is inside the cooldown.
    """
    cutoff = (datetime.fromisoformat(claimed_at) - timedelta(seconds=ADOPTION_REFRESH_COOLDOWN_SEC)).isoformat()
    row = fetch_one(_CLAIM_REFRESH_SQL, (LAST_TRIGGER_KEY, LAST_TRIGGER_KEY, claimed_at, user, cutoff))
    if row is None:
        return None
    return str(row.get("previous_value") or "")


def _release_refresh_slot(claimed_at: str, previous: str) -> None:
    """Give the slot back when no run was started, restoring the previous trigger value.

    Conditional on our own claim value, so a later claim is never overwritten.
    """
    try:
        execute(
            f"UPDATE {S}.discovery_config SET value = %s, updated_at = NOW() WHERE key = %s AND value = %s",
            (previous, LAST_TRIGGER_KEY, claimed_at),
        )
    except Exception:  # if the release itself fails, the claim just holds for the cooldown
        logger.exception("Could not release the adoption refresh slot claimed at %s", claimed_at)


def _invalidate_impact_for_run(run_id: int, life, result) -> None:
    """Mark the impact cache stale once, for a finished run that succeeded.

    Called by the refresh POST, which is where the outcome of the previous run is first read. GET
    /adoption/status only reads, so a status poll never writes.
    """
    if life not in TERMINAL_LIFECYCLE or result != "SUCCESS":
        return
    if _config_value(LAST_INVALIDATED_RUN_KEY) == str(run_id):
        return
    try:
        mark_cached_document_stale(IMPACT_CACHE_KEY, IMPACT_PERIOD_DAYS)
        _store_config(LAST_INVALIDATED_RUN_KEY, str(run_id))
    except Exception:  # a cache write must not block the refresh
        logger.warning("Could not mark the impact cache stale after adoption run %s", run_id, exc_info=True)


def _cooldown_refused(remaining: int) -> HTTPException:
    return HTTPException(
        status_code=429,
        detail=f"An adoption refresh was started recently. Try again in {remaining} seconds.",
        headers={"Retry-After": str(remaining)},
    )


@router.post("/adoption/refresh")
def trigger_adoption_refresh(request: Request):
    job_id = resolve_adoption_job_id()
    if job_id is None:
        raise HTTPException(status_code=503, detail="Adoption job is not configured (ADOPTION_JOB_ID).")

    # Fast path for the common case. The claim below is what serializes concurrent callers.
    remaining = _cooldown_remaining_sec(_config_value(LAST_TRIGGER_KEY))
    if remaining > 0:
        raise _cooldown_refused(remaining)

    user_email = get_user_email(request)
    claimed_at = datetime.now(timezone.utc).isoformat()
    previous = _claim_refresh_slot(claimed_at, user_email)
    if previous is None:
        raise _cooldown_refused(
            _cooldown_remaining_sec(_config_value(LAST_TRIGGER_KEY)) or ADOPTION_REFRESH_COOLDOWN_SEC
        )

    # Holding the slot: the running check and run_now happen only for this caller. Any refusal or
    # failure before a run exists gives the slot back, so the next caller is not blocked.
    try:
        w = _get_sdk_client()
        last_run = _config_value(LAST_RUN_KEY)
        if last_run and last_run.isdigit():
            try:
                _, life, result, _ = _run_state(w, int(last_run))
                if life and life not in TERMINAL_LIFECYCLE:
                    raise HTTPException(status_code=409, detail="An adoption refresh is already running.")
                _invalidate_impact_for_run(int(last_run), life, result)
            except HTTPException:
                raise
            except Exception as exc:  # noqa: BLE001 - an unreadable last run must not block a refresh
                logger.warning("Could not read last adoption run %s: %s", last_run, exc)

        params = adoption_notebook_params(run_tag=uuid.uuid4().hex[:12], triggered_by=user_email)
        job_run = w.jobs.run_now(job_id=job_id, notebook_params=params)
    except HTTPException:
        _release_refresh_slot(claimed_at, previous)
        raise
    except Exception as exc:
        _release_refresh_slot(claimed_at, previous)
        error_id = new_error_id()
        logger.exception("Failed to trigger adoption job error_id=%s", error_id)
        detail = error_text_for(
            f"Failed to trigger adoption job: {exc}",
            is_admin=caller_is_admin_or_false(request),
            generic="Failed to trigger the adoption job. Ask an app admin for the details.",
        )
        raise HTTPException(status_code=500, detail=f"{detail} (error_id {error_id})")

    # The claim already recorded the trigger time; only the run id is left to store.
    _store_config(LAST_RUN_KEY, str(job_run.run_id))
    logger.info("Triggered adoption job_id=%s run_id=%s", job_id, job_run.run_id)
    return {"status": "TRIGGERED", "databricks_run_id": int(job_run.run_id), "triggered_at": claimed_at}


@router.get("/adoption/status")
def get_adoption_status(request: Request):
    job_id = resolve_adoption_job_id()
    # The completion stamp is written at the end of every successful run, including runs with zero reads.
    # MAX(refreshed_at) stays null for those runs, so it is only the fallback for runs from before the stamp.
    completed_at = _config_value(ADOPTION_LAST_COMPLETED_KEY)
    last_refreshed = None if completed_at else fetch_val(f"SELECT MAX(refreshed_at) FROM {S}.mv_usage_daily")
    schedule = _config_value("adoption_schedule_cron") or CONFIG_ONLY_DEFAULTS["adoption_schedule_cron"]
    payload: Dict[str, Any] = {
        "configured": job_id is not None,
        "state": None,
        "result_state": None,
        "databricks_run_id": None,
        "run_page_url": None,
        "triggered_at": _config_value(LAST_TRIGGER_KEY),
        "last_refreshed_at": completed_at or (str(last_refreshed) if last_refreshed else None),
        "schedule_cron": schedule,
    }
    last_run = _config_value(LAST_RUN_KEY)
    if job_id is None or not last_run or not last_run.isdigit():
        return payload

    run_id = int(last_run)
    payload["databricks_run_id"] = run_id
    try:
        w = _get_sdk_client()
        run, life, result, _ = _run_state(w, run_id)
    except Exception as exc:  # noqa: BLE001
        error_id = new_error_id()
        logger.warning("Could not read adoption run %s error_id=%s: %s", run_id, error_id, exc)
        detail = error_text_for(
            f"Could not read the adoption job run: {exc}",
            is_admin=caller_is_admin_or_false(request),
            generic="Could not read the adoption job run. Ask an app admin for the details.",
        )
        raise HTTPException(status_code=502, detail=f"{detail} (error_id {error_id})")

    payload["state"] = life
    payload["result_state"] = result
    # The run page URL carries the workspace host: admins only, like the pipeline steps view.
    payload["run_page_url"] = getattr(run, "run_page_url", None) if caller_is_admin_or_false(request) else None
    return payload
