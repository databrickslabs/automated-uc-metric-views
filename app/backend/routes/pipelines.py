"""Discovery pipelines: list, create (from the current Settings), edit, pause, delete, and compare with Settings.

Every mutation is admin-only. The Default pipeline is the bundle's discovery job: it can be edited and paused, never
deleted. Other pipelines have their own job, which the app creates from the bundle job (src/pipeline_jobs.py).
"""

from __future__ import annotations

import logging
import re
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from src.pipeline_jobs import DEFAULT_PIPELINE_CRON, TemplateRunsAsUser

from .. import discovery_pipelines as service
from ..auth import caller_is_admin_or_false, get_user_email, require_admin
from ..db import fetch_all
from ..discovery_job_params import PIPELINE_SETTING_KEYS, pipeline_settings, pipeline_settings_diff
from ..models import ConfigItem
from ..redact import restrict_fields
from .settings import _validate_analysis_dates, _validate_identifier_items, _validate_quartz_cron

logger = logging.getLogger(__name__)

router = APIRouter()
S = service.S
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 _.\-]{0,79}$")
_ADMIN_FIELDS = ("job_id", "created_by", "updated_by", "error", "template_fingerprint")


class PipelineCreate(BaseModel):
    name: str
    # Snapshot values; keys left out take the current Settings.
    settings: Optional[Dict[str, Any]] = None
    schedule_cron: str = DEFAULT_PIPELINE_CRON
    paused: bool = True


class PipelineUpdate(BaseModel):
    name: Optional[str] = None
    settings: Optional[Dict[str, Any]] = None
    schedule_cron: Optional[str] = None
    paused: Optional[bool] = None


class PipelinePause(BaseModel):
    paused: bool


def _ws():
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def _clean_name(name: str) -> str:
    text = " ".join(str(name or "").split())
    if not _NAME_RE.match(text):
        raise HTTPException(
            status_code=400,
            detail="name must be 1 to 80 letters, digits, spaces, dots, dashes or underscores, starting with a "
            "letter or digit.",
        )
    return text


def _clean_cron(cron: str) -> str:
    text = " ".join(str(cron or "").split())
    _validate_quartz_cron(text)
    if text == "manual":
        raise HTTPException(status_code=400, detail="Pause the pipeline instead of setting its schedule to manual.")
    return text


def _clean_settings(values: Dict[str, Any]) -> Dict[str, str]:
    """A complete snapshot from the given values, checked like Settings. Output and staging keys are refused."""
    refused = sorted(key for key in values if key not in PIPELINE_SETTING_KEYS)
    if refused:
        raise HTTPException(
            status_code=400,
            detail=f"Not a pipeline setting: {', '.join(refused)} (output and staging locations stay in Settings).",
        )
    snapshot = pipeline_settings(values)
    items = [ConfigItem(key=key, value=value) for key, value in snapshot.items()]
    _validate_analysis_dates(items)
    _validate_identifier_items(items)
    return snapshot


def _view(row: Dict[str, Any], *, admin: bool, last_runs: Dict[int, Dict[str, Any]]) -> Dict[str, Any]:
    out = restrict_fields(dict(row), _ADMIN_FIELDS, allowed=admin)
    out["last_run"] = last_runs.get(int(row["id"]))
    return out


def _last_runs() -> Dict[int, Dict[str, Any]]:
    rows = fetch_all(
        f"SELECT DISTINCT ON (COALESCE(r.pipeline_id, d.id)) COALESCE(r.pipeline_id, d.id) AS pipeline_id, "
        "r.run_id, r.status, r.started_at, r.completed_at, r.triggered_by "
        f"FROM {S}.pipeline_runs r LEFT JOIN {S}.discovery_pipelines d ON d.is_default AND r.pipeline_id IS NULL "
        "ORDER BY COALESCE(r.pipeline_id, d.id), r.started_at DESC"
    )
    return {
        int(r["pipeline_id"]): {k: r[k] for k in ("run_id", "status", "started_at", "completed_at")}
        for r in rows
        if r.get("pipeline_id") is not None
    }


def _row_or_404(pipeline_id: int) -> Dict[str, Any]:
    row = service.get_pipeline(pipeline_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Discovery pipeline not found.")
    return row


@router.get("/pipelines")
def list_pipelines(request: Request):
    admin = caller_is_admin_or_false(request)
    last_runs = _last_runs()
    reason = None
    if admin:
        try:
            reason = service.pipelines_supported(_ws())
        except Exception as exc:  # noqa: BLE001 - listing still works; creation reports the error
            logger.warning("Could not read the discovery job to check pipeline support: %s", exc)
    return {
        "pipelines": [_view(row, admin=admin, last_runs=last_runs) for row in service.list_pipelines()],
        "create_blocked_reason": reason,
        # The settings a pipeline keeps in its snapshot (the dialog shows these fields).
        "setting_keys": list(PIPELINE_SETTING_KEYS),
    }


@router.post("/pipelines", dependencies=[Depends(require_admin)])
def create_pipeline(req: PipelineCreate, request: Request):
    user = get_user_email(request)
    name = _clean_name(req.name)
    cron = _clean_cron(req.schedule_cron)
    if any(str(p.get("name") or "").lower() == name.lower() for p in service.list_pipelines()):
        raise HTTPException(status_code=409, detail=f"A pipeline named {name!r} already exists.")
    values: Dict[str, Any] = {k: v for k, v in service.config_map().items() if k in PIPELINE_SETTING_KEYS}
    values.update(req.settings or {})
    snapshot = _clean_settings(values)
    try:
        row = service.create_pipeline(_ws(), name=name, settings=snapshot, cron=cron, paused=req.paused, user=user)
    except TemplateRunsAsUser as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if row.get("status") == "ERROR":
        raise HTTPException(status_code=502, detail=f"The pipeline job could not be created: {row.get('error')}")
    return _view(row, admin=True, last_runs={})


@router.put("/pipelines/{pipeline_id}", dependencies=[Depends(require_admin)])
def update_pipeline(pipeline_id: int, req: PipelineUpdate, request: Request):
    row = _row_or_404(pipeline_id)
    changes: Dict[str, Any] = {}
    if req.name is not None:
        name = _clean_name(req.name)
        if row.get("is_default") and name != row["name"]:
            raise HTTPException(status_code=400, detail="The Default pipeline keeps its name.")
        if any(
            str(p.get("name") or "").lower() == name.lower() and int(p["id"]) != pipeline_id
            for p in service.list_pipelines()
        ):
            raise HTTPException(status_code=409, detail=f"A pipeline named {name!r} already exists.")
        changes["name"] = name
    if req.settings is not None:
        merged = dict(row.get("settings") or {})
        merged.update(req.settings)
        changes["settings"] = _clean_settings(merged)
    if req.schedule_cron is not None:
        changes["schedule_cron"] = _clean_cron(req.schedule_cron)
    if req.paused is not None:
        changes["paused"] = req.paused
    if not changes:
        return _view(row, admin=True, last_runs={})
    fresh = service.update_pipeline(_ws(), row, changes, get_user_email(request))
    return _view(fresh, admin=True, last_runs={})


@router.post("/pipelines/{pipeline_id}/pause", dependencies=[Depends(require_admin)])
def pause_pipeline(pipeline_id: int, req: PipelinePause, request: Request):
    row = _row_or_404(pipeline_id)
    fresh = service.update_pipeline(_ws(), row, {"paused": req.paused}, get_user_email(request))
    return _view(fresh, admin=True, last_runs={})


@router.delete("/pipelines/{pipeline_id}", dependencies=[Depends(require_admin)])
def delete_pipeline(pipeline_id: int):
    row = _row_or_404(pipeline_id)
    if row.get("is_default"):
        raise HTTPException(status_code=409, detail="The Default pipeline cannot be deleted; pause it instead.")
    service.delete_pipeline(_ws(), row)
    return {"deleted": pipeline_id}


@router.get("/pipelines/{pipeline_id}/diff", dependencies=[Depends(require_admin)])
def pipeline_diff(pipeline_id: int):
    """Pipeline settings whose current Settings value differs from the pipeline's snapshot."""
    row = _row_or_404(pipeline_id)
    current = service.config_map()
    snapshot = row.get("settings") or {}
    keys = pipeline_settings_diff(current, snapshot)
    full_current, full_snapshot = pipeline_settings(current), pipeline_settings(snapshot)
    return {
        "pipeline_id": pipeline_id,
        "changed": [{"key": k, "settings": full_current[k], "pipeline": full_snapshot[k]} for k in keys],
    }
