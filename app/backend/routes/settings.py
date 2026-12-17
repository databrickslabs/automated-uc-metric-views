"""Settings: CRUD on discovery_config table + job schedule management."""

import logging
import re

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from src.discovery_metadata import validate_uc_ident
from src.discovery_runtime import resolve_analysis_time_range

from ..auth import caller_is_admin_or_false, get_user_email, require_admin
from ..db import execute, fetch_all, fetch_val
from ..discovery_compute import resolve_adoption_job_id
from ..discovery_job_params import CONFIG_ONLY_DEFAULTS, editable_config_keys
from ..models import ConfigItem, ConfigResponse, ConfigUpdateRequest
from ..redact import restrict_fields

logger = logging.getLogger(__name__)
router = APIRouter()

S = "automated_uc_metric_views"
EDITABLE_CONFIG_KEYS = editable_config_keys()

# Keys that name a catalog, schema or table. They are interpolated into SQL, so they must be plain
# identifiers. An empty value is allowed: the discovery job then falls back to its default.
IDENTIFIER_CONFIG_KEYS = frozenset(
    {
        "output_catalog",
        "output_schema",
        "staging_catalog",
        "staging_schema",
        "staging_table_filtered",
        "staging_table_parsed",
        "default_catalog",
        "default_schema",
        "skip_catalog",
        "skip_schema",
    }
)
_IDENTIFIER_MAX_CHARS = 255

# Quartz cron for the job schedule: 6 fields (seconds ... day-of-week) or 7 with an optional year.
# Each field is restricted to cron characters, so nothing else reaches the Jobs API.
_QUARTZ_FIELD = r"[A-Za-z0-9*?/,#\-]+"
_QUARTZ_CRON_RE = re.compile(rf"^{_QUARTZ_FIELD}(?: {_QUARTZ_FIELD}){{5}}(?: {_QUARTZ_FIELD})?$")


def _editable_config_rows() -> list[dict]:
    rows = fetch_all(f"SELECT * FROM {S}.discovery_config ORDER BY key")
    return [row for row in rows if row.get("key") in EDITABLE_CONFIG_KEYS]


# Keys that name compute, clusters, warehouses or the consumer grant list: deployment detail, admins only.
_INFRA_CONFIG_KEY_RE = re.compile(r"cluster|warehouse|compute|node_type|principal")


@router.get("/config", response_model=ConfigResponse)
def get_config(request: Request):
    """Settings are readable by every app user, except infrastructure keys (compute ids, node types,
    consumer principals), which are admin-only. Who last changed a setting is shown to admins only."""
    admin = caller_is_admin_or_false(request)
    rows = [
        restrict_fields(r, ("updated_by",), allowed=admin)
        for r in _editable_config_rows()
        if admin or not _INFRA_CONFIG_KEY_RE.search(str(r.get("key") or ""))
    ]
    return ConfigResponse(items=[ConfigItem(**r) for r in rows])


# consumer_principals: comma-separated entries, each an email, a UUID or an account-level group name. Consumer groups
# must be account-level: workspace-local groups cannot receive Unity Catalog grants (see docs/INSTALL.md).
_PRINCIPAL_EMAIL_RE = re.compile(r"^[^@\s,;'\"]+@[^@\s,;'\"]+\.[^@\s,;'\"]+$")
_PRINCIPAL_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_PRINCIPAL_GROUP_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 _.\-]{0,254}$")


def _validate_consumer_principals(items: list) -> None:
    for item in items:
        if item.key != "consumer_principals":
            continue
        raw = str(item.value or "")
        if not raw.strip():
            continue  # an empty setting means no extra consumers
        for part in raw.split(","):
            name = part.strip()
            if not name:
                raise HTTPException(
                    status_code=400,
                    detail="consumer_principals has an empty entry. Remove the extra comma.",
                )
            if not (
                _PRINCIPAL_EMAIL_RE.match(name) or _PRINCIPAL_UUID_RE.match(name) or _PRINCIPAL_GROUP_RE.match(name)
            ):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"consumer_principals entry {name!r} is not an email, a UUID or an account-level group name."
                    ),
                )


# Groups that reach every member of the account or the workspace. A save that names one is allowed, but the
# response carries this warning, and the Settings page shows the same text. The string is kept in sync with
# app/frontend/src/pages/Settings.tsx (BROAD_CONSUMER_WARNING).
BROAD_CONSUMER_GROUPS = frozenset({"account users", "users"})
BROAD_CONSUMER_WARNING = (
    "consumer_principals includes a broad group (account users or users). Every member can read each metric "
    "view with the owner's rights, so grant only groups allowed to see every source row the view exposes."
)


def _consumer_principal_warnings(items: list) -> list[str]:
    for item in items:
        if item.key != "consumer_principals":
            continue
        names = {" ".join(part.split()).lower() for part in str(item.value or "").split(",")}
        if names & BROAD_CONSUMER_GROUPS:
            return [BROAD_CONSUMER_WARNING]
    return []


def _validate_identifier_items(items: list) -> None:
    for item in items:
        if item.key not in IDENTIFIER_CONFIG_KEYS:
            continue
        value = str(item.value or "").strip()
        if not value:
            continue
        try:
            validate_uc_ident(value, item.key)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"{item.key} must be a plain identifier: letters, digits or underscore, "
                    f"up to {_IDENTIFIER_MAX_CHARS} characters, with no dots, hyphens, quotes or spaces."
                ),
            ) from exc
        if len(value) > _IDENTIFIER_MAX_CHARS:
            raise HTTPException(
                status_code=400,
                detail=f"{item.key} must be at most {_IDENTIFIER_MAX_CHARS} characters.",
            )


def _validate_quartz_cron(cron: str) -> None:
    """Refuse a job schedule the Jobs API would reject, before anything is stored or sent."""
    if cron == "manual" or _QUARTZ_CRON_RE.match(cron):
        return
    raise HTTPException(
        status_code=400,
        detail=(
            "cron_expression must be 'manual' or a Quartz cron with 6 fields "
            "(seconds minutes hours day-of-month month day-of-week), e.g. '0 0 6 * * ?'."
        ),
    )


def _validate_analysis_dates(items: list) -> None:
    merged: dict[str, str] = {}
    for item in items:
        if item.key in ("analysis_start_date", "analysis_end_date"):
            merged[item.key] = str(item.value or "").strip()
    if not merged:
        return
    start = merged.get("analysis_start_date", "")
    end = merged.get("analysis_end_date", "")
    if start or end:
        if not start or not end:
            raise HTTPException(
                status_code=400,
                detail="Both analysis_start_date and analysis_end_date are required.",
            )
        try:
            resolve_analysis_time_range(start_date=start, end_date=end)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.put("/config", response_model=ConfigResponse, dependencies=[Depends(require_admin)])
def update_config(req: ConfigUpdateRequest, request: Request):
    user = get_user_email(request)
    _validate_analysis_dates(req.items)
    _validate_identifier_items(req.items)
    _validate_consumer_principals(req.items)
    # Every key is checked before the first write, so a batch with one bad key changes nothing.
    for item in req.items:
        if item.key not in EDITABLE_CONFIG_KEYS:
            raise HTTPException(
                status_code=400,
                detail=f"Config key {item.key!r} is managed by deployment resources and is not editable here.",
            )
    for item in req.items:
        execute(
            f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
            "VALUES (%s, %s, NOW(), %s) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
            "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
            (item.key, item.value, user),
        )

    rows = _editable_config_rows()
    return ConfigResponse(items=[ConfigItem(**r) for r in rows], warnings=_consumer_principal_warnings(req.items))


def _apply_job_schedule(w, job_id: int, cron: str) -> None:
    """Set the job's Quartz schedule (UTC), or remove it for "manual". jobs.update is a partial update."""
    from databricks.sdk.service.jobs import CronSchedule, JobSettings

    if cron == "manual":
        w.jobs.update(job_id=job_id, fields_to_remove=["schedule"])
    else:
        schedule = CronSchedule(quartz_cron_expression=cron, timezone_id="UTC")
        w.jobs.update(job_id=job_id, new_settings=JobSettings(schedule=schedule))


class AdoptionScheduleRequest(BaseModel):
    cron_expression: str


@router.get("/config/adoption-schedule")
def get_adoption_schedule():
    cron = fetch_val(f"SELECT value FROM {S}.discovery_config WHERE key = 'adoption_schedule_cron'")
    return {"cron": cron or CONFIG_ONLY_DEFAULTS["adoption_schedule_cron"]}


@router.post("/config/adoption-schedule", dependencies=[Depends(require_admin)])
def update_adoption_schedule(req: AdoptionScheduleRequest, request: Request):
    """Store the adoption cron and apply it to the adoption job's schedule ("manual" removes the schedule)."""
    user = get_user_email(request)
    cron = " ".join(req.cron_expression.split())
    _validate_quartz_cron(cron)

    execute(
        f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
        "VALUES ('adoption_schedule_cron', %s, NOW(), %s) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
        "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
        (cron, user),
    )

    job_id = resolve_adoption_job_id()
    if job_id is None:
        raise HTTPException(status_code=503, detail="Adoption job is not configured (ADOPTION_JOB_ID).")
    try:
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
        _apply_job_schedule(w, job_id, cron)
        logger.info("Set schedule on adoption job %s: %s", job_id, cron)
    except Exception as e:
        logger.exception("Failed to update adoption job schedule")
        raise HTTPException(status_code=500, detail=f"Failed to update adoption job schedule: {e}")

    return {"cron": cron, "status": "applied"}
