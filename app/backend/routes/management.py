"""MV Management: list all MVs with status, drill-down, bulk actions."""

import json
import logging
import re
from typing import Any, Dict, Optional, cast

from fastapi import APIRouter, HTTPException, Query, Request

from src.consumption_profile import profile_for_non_admin
from src.materialization_planner import plan_for_non_admin, rationale_without_source_ids

from ..auth import caller_context_or_none
from ..db import fetch_all, fetch_one, fetch_val
from ..models import MVListResponse, MVStatusItem
from ..redact import (
    error_text_for,
    identity_view,
    mask_field_map,
    mask_metric_view_ddl,
    redact_payload,
    restrict_fields,
)

logger = logging.getLogger(__name__)
router = APIRouter()


def _mv_dedupe_key_sql() -> str:
    return "COALESCE(NULLIF(group_id, ''), mv_name)"


def _ranked_mv_list_sql(where: str) -> str:
    return (
        "SELECT * FROM ("
        "SELECT *, "
        f"ROW_NUMBER() OVER (PARTITION BY {_mv_dedupe_key_sql()} "
        "ORDER BY created_at DESC NULLS LAST, id DESC) AS rn "
        f"FROM automated_uc_metric_views.mv_status WHERE {where}"
        ") ranked WHERE rn = 1"
    )


def _plan_for_caller(plan, admin: bool):
    """The stored materialization plan. The eligibility reason and the periodic source ids are admin only."""
    if isinstance(plan, str):
        try:
            plan = json.loads(plan) if plan.strip() else None
        except ValueError:
            return None
    if not isinstance(plan, dict) or admin:
        return plan
    return plan_for_non_admin(plan)


# Stored validation reasons are "<generic reason> (error_id <hex>)" (app/src/failure_reasons.py).
_GENERIC_REASON_PREFIXES = ("query failed", "permission denied", "SQL does not parse", "re-check failed")
_ERROR_ID_SUFFIX = re.compile(r" \(error_id [0-9a-f]{32}\)$")


def _candidate_for_non_admin(row):
    """Candidate rows with literals masked; the consumption profile loses consumer pseudonyms and source ids."""
    if not row:
        return row
    out = redact_payload(row)
    if "consumption_profile" in out:
        out["consumption_profile"] = profile_for_non_admin(out["consumption_profile"])
    return out


def _stored_reason_for_caller(reason):
    """Non-admins get the generic reason and its error_id. Any other text (structural mismatch wording, or a
    stored value with raw warehouse text) is replaced by the generic failure text."""
    if not reason:
        return reason
    text = str(reason)
    if text.startswith(_GENERIC_REASON_PREFIXES) and _ERROR_ID_SUFFIX.search(text):
        return text
    return error_text_for(text, is_admin=False)


def _adoption_summary_for_response(summary, admin: bool = False):
    """The stored adoption summary without reader identities: counts only, for every caller.

    Non-admins also get every SQL field literal-masked (``redact_payload``). The adoption job stores
    masked text; stored rows can still carry raw statements, so the mask runs here too.
    """
    if isinstance(summary, str):
        try:
            summary = json.loads(summary) if summary.strip() else None
        except ValueError:
            return None
    if not isinstance(summary, dict):
        return summary
    usage = summary.get("usage")
    if isinstance(usage, dict) and "user_keys" in usage:
        summary = {**summary, "usage": {k: v for k, v in usage.items() if k != "user_keys"}}
    if not admin:
        summary = redact_payload(summary)
        # Validation and re-validation reasons echo row and column counts from the query that ran.
        summary = _generic_reasons(summary)
        summary = _schedule_rationale_without_source_ids(summary)
    return summary


def _schedule_rationale_without_source_ids(summary: dict) -> dict:
    """A copy of the summary whose schedule rationale names no job, dashboard or notebook id."""
    materialization = summary.get("materialization")
    schedule = materialization.get("schedule") if isinstance(materialization, dict) else None
    if not isinstance(schedule, dict) or not isinstance(schedule.get("rationale"), (list, tuple)):
        return summary
    schedule = {**schedule, "rationale": rationale_without_source_ids(schedule["rationale"])}
    return {**summary, "materialization": {**cast(Dict[str, Any], materialization), "schedule": schedule}}


def _generic_reasons(obj):
    """A copy of ``obj`` with every ``reason`` text (at any depth) replaced by the generic failure text."""
    if isinstance(obj, list):
        return [_generic_reasons(item) for item in obj]
    if not isinstance(obj, dict):
        return obj
    return {
        k: (error_text_for(v, is_admin=False) if str(k) == "reason" else _generic_reasons(v)) for k, v in obj.items()
    }


def _mv_row_for_caller(row: dict, ctx) -> dict:
    """Other users' identities are hidden from non-admins (``is_owner`` says whether the row is theirs).
    The stored DDL, the approved structure and the field map describe the view's internals: they are
    shown to its owner and to admins only. The stored error text and the compile probe can echo
    warehouse detail, so non-admins get a generic error and no probe SQL."""
    admin = bool(ctx and ctx.is_admin)
    identities = ctx.identities if ctx else frozenset()
    out = identity_view(row, "created_by", is_admin=admin, identities=identities)
    internals_visible = admin or bool(out.get("is_owner"))
    out = restrict_fields(out, ("ddl",), allowed=internals_visible, blank="")
    out = restrict_fields(out, ("approved_ddl",), allowed=internals_visible, blank=None)
    out = restrict_fields(out, ("field_map",), allowed=internals_visible, blank={})
    out = restrict_fields(out, ("view_scope",), allowed=internals_visible, blank=None)
    if not admin:
        # Owners see their view's YAML and field map with every literal masked, like any other caller.
        for field in ("ddl", "approved_ddl"):
            if out.get(field):
                out[field] = mask_metric_view_ddl(out[field])
        if out.get("field_map"):
            out["field_map"] = mask_field_map(out["field_map"])
    if "materialization_plan" in out:
        out["materialization_plan"] = _plan_for_caller(out.get("materialization_plan"), admin)
    if "adoption_summary" in out:
        out["adoption_summary"] = _adoption_summary_for_response(out.get("adoption_summary"), admin=admin)
    if "error_message" in out:
        out["error_message"] = error_text_for(out.get("error_message"), is_admin=admin)
    if not admin:
        out.pop("compile_probe_sql", None)
    return out


@router.get("/mv/list", response_model=MVListResponse)
def list_mvs(
    request: Request,
    status: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    conditions = ["1=1"]
    params: list = []

    if status:
        conditions.append("status = %s")
        params.append(status)

    where = " AND ".join(conditions)
    ranked_sql = _ranked_mv_list_sql(where)

    total = fetch_val(f"SELECT COUNT(*) FROM ({ranked_sql}) counted", params) or 0

    rows = fetch_all(
        f"{ranked_sql} ORDER BY created_at DESC NULLS LAST, id DESC LIMIT %s OFFSET %s",
        params + [limit, offset],
    )

    ctx = caller_context_or_none(request)
    items = [MVStatusItem(**_mv_row_for_caller(r, ctx)) for r in rows]
    return MVListResponse(items=items, total=total)


CONSUMER_GRANT_NON_ADMIN_NOTICE = "Some consumer grants on this view were refused. Ask an app admin for the details."


def _consumer_grant_failures(mv_status_id: int) -> list:
    """Failed consumer GRANTs recorded for a view, from its latest attempt: [{principal, error}]."""
    row = fetch_one(
        "SELECT technical FROM automated_uc_metric_views.mv_generation_diagnostics "
        "WHERE mv_status_id = %s AND failure_code = 'CONSUMER_GRANT_FAILED' "
        "ORDER BY attempt_at DESC LIMIT 1",
        (mv_status_id,),
    )
    if not row:
        return []
    technical = row.get("technical") or {}
    if isinstance(technical, str):
        try:
            technical = json.loads(technical)
        except ValueError:
            return []
    if not isinstance(technical, dict):
        return []
    return [
        {"principal": str(item.get("principal") or ""), "error": str(item.get("error") or "")}
        for item in technical.get("failed") or []
        if isinstance(item, dict)
    ]


@router.get("/mv/{mv_status_id}")
def get_mv_detail(mv_status_id: int, request: Request):
    mv = fetch_one("SELECT * FROM automated_uc_metric_views.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(status_code=404, detail="Not found")

    candidate = None
    if mv.get("candidate_id"):
        candidate = fetch_one(
            "SELECT * FROM automated_uc_metric_views.mv_candidates WHERE id = %s", (mv["candidate_id"],)
        )
    group_candidate = None
    if mv.get("group_id"):
        group_candidate = fetch_one(
            "SELECT * FROM automated_uc_metric_views.metric_view_candidates WHERE group_id = %s",
            (mv["group_id"],),
        )

    validations = fetch_all(
        "SELECT * FROM automated_uc_metric_views.validation_results WHERE mv_status_id = %s ORDER BY run_at DESC",
        (mv_status_id,),
    )

    ctx = caller_context_or_none(request)
    admin = bool(ctx and ctx.is_admin)
    if not admin:
        candidate = _candidate_for_non_admin(candidate)
        group_candidate = _candidate_for_non_admin(group_candidate)
        validations = [redact_payload(v, ("original_sql", "rewritten_sql")) for v in validations]
        # Validation reasons can echo warehouse or statement text; admins see them as stored.
        validations = [{**v, "reason": _stored_reason_for_caller(v.get("reason"))} for v in validations]
    group_candidate = (
        restrict_fields(group_candidate, ("metric_view_yaml",), allowed=admin) if group_candidate else group_candidate
    )
    mv = _mv_row_for_caller(mv, ctx)
    # Row samples are live-response only; stored samples are dropped here.
    validations = [{**v, "sample_diff": []} for v in validations]
    # Failed consumer GRANTs: principals and warehouse text for admins; a generic notice for everyone else.
    grant_failures = _consumer_grant_failures(mv_status_id)
    return {
        "mv": mv,
        "candidate": candidate,
        "group_candidate": group_candidate,
        "validations": validations,
        "consumer_grant_failures": grant_failures if admin else [],
        "consumer_grant_notice": None if (admin or not grant_failures) else CONSUMER_GRANT_NON_ADMIN_NOTICE,
    }
