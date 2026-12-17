"""Admin 360 Dashboard: KPIs, trends, activity feed."""

import logging
from typing import Any, cast

from fastapi import APIRouter, Request

from ..auth import caller_context_or_none
from ..db import fetch_all, fetch_one, fetch_val
from ..models import DashboardResponse, KpiData, TrendPoint
from ..redact import identity_view

logger = logging.getLogger(__name__)
router = APIRouter()


def _fetch_estimated_savings() -> float:
    """Compute time saved by the finalized views: the pattern's waste, else its group's."""
    return (
        fetch_val(
            "SELECT COALESCE(SUM(COALESCE(c.compute_waste_sec, g.total_compute_waste, 0)), 0) "
            "FROM automated_uc_metric_views.mv_status s "
            "LEFT JOIN automated_uc_metric_views.mv_candidates c ON s.candidate_id = c.id "
            "LEFT JOIN automated_uc_metric_views.metric_view_candidates g ON g.group_id = s.group_id "
            "WHERE s.status = 'FINALIZED'"
        )
        or 0.0
    )


def _mv_names_for_activity(activity: list) -> dict:
    """mv_status id -> metric view name for the activity entries that concern a metric view."""
    ids = set()
    for row in activity:
        if row.get("entity_type") == "mv_status":
            try:
                ids.add(int(row.get("entity_id")))
            except (TypeError, ValueError):
                continue
    if not ids:
        return {}
    placeholders = ", ".join(["%s"] * len(ids))
    rows = (
        fetch_all(
            f"SELECT id, mv_name FROM automated_uc_metric_views.mv_status WHERE id IN ({placeholders})",
            tuple(sorted(ids)),
        )
        or []
    )
    return {int(r["id"]): r.get("mv_name") for r in rows}


def _generic_activity_message(row: dict, names: dict) -> str:
    """Event type plus the object name, for non-admins."""
    event = str(row.get("event_type") or "")
    try:
        name = names.get(int(cast(Any, row.get("entity_id")))) if row.get("entity_type") == "mv_status" else None
    except (TypeError, ValueError):
        name = None
    return f"{event}: {name}" if name else event


@router.get("/dashboard", response_model=DashboardResponse)
def get_dashboard(request: Request):
    # Usage states are written by the adoption job (app/src/adoption.py usage_state_for).
    total_mvs = (
        fetch_val(
            "SELECT COUNT(*) FROM automated_uc_metric_views.mv_status "
            "WHERE status = 'FINALIZED' AND usage_state = 'ACTIVE'"
        )
        or 0
    )

    total_candidates = fetch_val("SELECT COUNT(*) FROM automated_uc_metric_views.mv_candidates") or 0

    total_patterns = (
        fetch_val(
            "SELECT COALESCE(SUM(patterns_found), 0) FROM automated_uc_metric_views.pipeline_runs WHERE status = 'COMPLETED'"
        )
        or 0
    )

    pipeline_runs = fetch_val("SELECT COUNT(*) FROM automated_uc_metric_views.pipeline_runs") or 0

    savings = _fetch_estimated_savings()

    # Pass rate over decided comparisons: MATCH / (MATCH + MISMATCH). NOT_COVERED and errors are excluded.
    validation_counts = (
        fetch_one(
            "SELECT COUNT(*) FILTER (WHERE outcome = 'MATCH') AS passed, "
            "COUNT(*) FILTER (WHERE outcome IN ('MATCH', 'MISMATCH')) AS decided "
            "FROM automated_uc_metric_views.validation_results"
        )
        or {}
    )
    decided_validations = int(validation_counts.get("decided") or 0)
    passed_validations = int(validation_counts.get("passed") or 0)
    pass_rate = (passed_validations / decided_validations * 100) if decided_validations > 0 else None

    last_run = fetch_val("SELECT MAX(started_at) FROM automated_uc_metric_views.pipeline_runs")

    active_candidates = (
        fetch_val("SELECT COUNT(*) FROM automated_uc_metric_views.mv_candidates WHERE candidate_state = 'ACTIVE'") or 0
    )
    covered_candidates = (
        fetch_val("SELECT COUNT(*) FROM automated_uc_metric_views.mv_candidates WHERE candidate_state = 'COVERED'") or 0
    )
    stale_candidates = (
        fetch_val("SELECT COUNT(*) FROM automated_uc_metric_views.mv_candidates WHERE candidate_state = 'STALE'") or 0
    )

    unused_mvs = (
        fetch_val(
            "SELECT COUNT(*) FROM automated_uc_metric_views.mv_status "
            "WHERE status = 'FINALIZED' AND usage_state = 'UNUSED'"
        )
        or 0
    )
    at_risk_mvs = (
        fetch_val(
            "SELECT COUNT(*) FROM automated_uc_metric_views.mv_status "
            "WHERE status = 'FINALIZED' AND usage_state = 'AT_RISK_UNUSED'"
        )
        or 0
    )

    kpis = KpiData(
        total_mvs_active=total_mvs,
        total_candidates=total_candidates,
        active_candidates=active_candidates,
        covered_candidates=covered_candidates,
        stale_candidates=stale_candidates,
        estimated_monthly_savings_sec=savings * 30,
        discovery_pipeline_runs=pipeline_runs,
        validation_pass_rate=pass_rate,
        total_patterns_found=total_patterns,
        last_run_at=last_run,
        unused_mvs=unused_mvs,
        at_risk_mvs=at_risk_mvs,
    )

    activity = fetch_all(
        "SELECT event_type, entity_type, entity_id, message, user_email, created_at "
        "FROM automated_uc_metric_views.activity_log ORDER BY created_at DESC LIMIT 20"
    )
    # Other users' emails are hidden from non-admins; is_own tells them which entries are theirs.
    ctx = caller_context_or_none(request)
    admin = bool(ctx and ctx.is_admin)
    identities = ctx.identities if ctx else frozenset()
    activity = [identity_view(row, "user_email", is_admin=admin, identities=identities) for row in activity]
    if not admin:
        # Stored messages can carry warehouse, driver or SQL text (any event type, not only failures).
        # Non-admins get the event type and the object name only; admins see the stored message.
        names = _mv_names_for_activity(activity)
        for row in activity:
            row["message"] = _generic_activity_message(row, names)

    candidates_per_run = []
    runs = fetch_all(
        "SELECT run_id, patterns_found FROM automated_uc_metric_views.pipeline_runs "
        "WHERE patterns_found IS NOT NULL ORDER BY started_at DESC LIMIT 10"
    )
    for r in reversed(runs):
        candidates_per_run.append(
            TrendPoint(
                label=r["run_id"][:8],
                value=float(r["patterns_found"] or 0),
            )
        )

    status_counts = fetch_all("SELECT status, COUNT(*) as cnt FROM automated_uc_metric_views.mv_status GROUP BY status")
    mv_breakdown = {r["status"]: r["cnt"] for r in status_counts}

    return DashboardResponse(
        kpis=kpis,
        activity=activity,
        candidates_per_run=candidates_per_run,
        mv_status_breakdown=mv_breakdown,
    )
