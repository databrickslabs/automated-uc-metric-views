"""MV Impact: adoption, migration, performance, materialization and validation for finalized views.

All numbers come from Lakebase tables written by the adoption job (mv_usage_daily,
mv_status.adoption_summary), mv_cost_snapshots and validation_results. No warehouse query runs
on page load.
"""

import json
import logging
from typing import Any, Dict, List

from fastapi import APIRouter, BackgroundTasks, HTTPException, Request

from src.materialization_planner import rationale_without_source_ids

from ..auth import caller_is_admin_or_false
from ..cache_refresh import (
    caller_may_enqueue_refresh,
    load_cached_document,
    queue_cached_refresh,
    should_refresh_document,
)
from ..db import fetch_all, fetch_one
from ..redact import error_text_for, mask_sql

logger = logging.getLogger(__name__)
router = APIRouter()

S = "automated_uc_metric_views"
IMPACT_CACHE_KEY = "mv_impact"
IMPACT_PERIOD_DAYS = 30
USAGE_STATES = ("ACTIVE", "NEW", "AT_RISK_UNUSED", "UNUSED", "REGRESSED", "UNKNOWN")


def _default_mv_impact_payload(_: int) -> dict[str, Any]:
    return {
        "summary": {
            "total_mvs": 0,
            "usage_counts": {state: 0 for state in USAGE_STATES},
            "mv_reads_30d": 0,
            "distinct_users_30d": 0,
            "migration_rate": None,
            "legacy_remaining_30d": 0,
            "est_time_saved_sec_30d": None,
            "upkeep_cost_usd_30d": 0.0,
            "upkeep_dbus_30d": 0.0,
            "validation_pass_rate": None,
            "cached_at": None,
        },
        "details": [],
    }


def _impact_public_meta(meta: dict[str, Any]) -> dict[str, Any]:
    return {
        "cache_key": meta.get("cache_key"),
        "period_days": meta.get("period_days"),
        "has_data": bool(meta.get("has_data")),
        "refresh_status": meta.get("refresh_status"),
        "refreshing": bool(meta.get("refreshing")),
        "stale": bool(meta.get("stale")),
        "cached_at": meta.get("cached_at"),
        "last_error": meta.get("last_error"),
        "refresh_started_at": meta.get("refresh_started_at"),
        "refresh_finished_at": meta.get("refresh_finished_at"),
    }


def _get_mv_impact_document() -> dict[str, Any]:
    return load_cached_document(
        IMPACT_CACHE_KEY,
        IMPACT_PERIOD_DAYS,
        default_payload_factory=_default_mv_impact_payload,
    )


def _impact_response(document: dict[str, Any], *, admin: bool = True) -> dict[str, Any]:
    from copy import deepcopy

    payload = deepcopy(dict(document.get("payload") or _default_mv_impact_payload(IMPACT_PERIOD_DAYS)))
    payload["meta"] = _impact_public_meta(document.get("meta") or {})
    if not admin:
        # The refresh error text is warehouse detail: admins see it, other callers see a generic reason.
        payload["meta"]["last_error"] = error_text_for(payload["meta"].get("last_error"), is_admin=False)
        # Legacy SQL in the top-legacy list keeps its shape but loses its literal values.
        for detail in payload.get("details") or []:
            migration = detail.get("migration") if isinstance(detail, dict) else None
            for entry in (migration or {}).get("top_legacy") or []:
                if isinstance(entry, dict):
                    for key in ("original_sql", "rewritten_sql"):
                        if entry.get(key):
                            entry[key] = mask_sql(entry[key])
            # Cached payloads built before the planner stopped naming sources can still carry their ids.
            materialization = detail.get("materialization") if isinstance(detail, dict) else None
            schedule = materialization.get("schedule") if isinstance(materialization, dict) else None
            if isinstance(schedule, dict) and isinstance(schedule.get("rationale"), list):
                schedule["rationale"] = rationale_without_source_ids(schedule["rationale"])
    return payload


def _parse_json_list(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(v) for v in value if v]
    if isinstance(value, str):
        try:
            loaded = json.loads(value)
            if isinstance(loaded, list):
                return [str(v) for v in loaded if v]
        except (TypeError, ValueError):
            pass
    return []


def _as_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            loaded = json.loads(value or "{}")
        except (TypeError, ValueError):
            return {}
        return loaded if isinstance(loaded, dict) else {}
    return {}


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _fetch_finalized_rows() -> List[Dict[str, Any]]:
    return fetch_all(
        f"SELECT ms.id, ms.mv_name, ms.finalized_at, ms.candidate_id, ms.group_id, "
        f"ms.linked_pattern_ids, ms.usage_state, ms.group_candidate_id, ms.materialization_plan, "
        f"ms.adoption_summary, ms.validation_status, ms.validated_at, "
        f"mc.pattern_id "
        f"FROM {S}.mv_status ms "
        f"LEFT JOIN {S}.mv_candidates mc ON ms.candidate_id = mc.id "
        f"WHERE ms.status = 'FINALIZED' AND ms.finalized_at IS NOT NULL "
        f"ORDER BY ms.finalized_at DESC"
    )


def _resolve_pattern_ids(mv: Dict[str, Any]) -> List[str]:
    """Pattern ids behind a view, used to open the related pattern or group in Explorer."""
    pattern_ids: List[str] = []
    if mv.get("pattern_id"):
        pattern_ids.append(str(mv["pattern_id"]))
    pattern_ids.extend(_parse_json_list(mv.get("linked_pattern_ids")))
    group_candidate_id = mv.get("group_candidate_id")
    if group_candidate_id:
        group = fetch_one(
            f"SELECT member_pattern_ids FROM {S}.metric_view_candidates WHERE id = %s",
            (group_candidate_id,),
        )
        if group:
            pattern_ids.extend(_parse_json_list(group.get("member_pattern_ids")))
    return list(dict.fromkeys(pid for pid in pattern_ids if pid))


def _load_daily_usage() -> Dict[int, List[Dict[str, Any]]]:
    """mv_usage_daily rows for the last 30 days, grouped by view."""
    try:
        rows = fetch_all(
            f"SELECT mv_status_id, usage_date, queries, distinct_users, consumers, p50_ms, p95_ms "
            f"FROM {S}.mv_usage_daily "
            f"WHERE usage_date >= CURRENT_DATE - INTERVAL '{IMPACT_PERIOD_DAYS} days' "
            f"ORDER BY usage_date"
        )
    except Exception as exc:  # noqa: BLE001 - the page still renders without usage rows
        logger.warning("mv_usage_daily unavailable: %s", exc)
        return {}
    grouped: Dict[int, List[Dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(_as_int(row.get("mv_status_id")), []).append(row)
    return grouped


def _load_validation_outcomes() -> Dict[int, Dict[str, int]]:
    try:
        rows = fetch_all(
            f"SELECT mv_status_id, outcome, COUNT(*) AS n FROM {S}.validation_results "
            f"WHERE outcome IS NOT NULL GROUP BY mv_status_id, outcome"
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("validation outcomes unavailable: %s", exc)
        return {}
    out: Dict[int, Dict[str, int]] = {}
    for row in rows:
        out.setdefault(_as_int(row.get("mv_status_id")), {})[str(row["outcome"])] = _as_int(row.get("n"))
    return out


def _validation_pass_rate() -> float | None:
    """Percent of decided validation comparisons that matched (NOT_COVERED etc. are not decided)."""
    try:
        row = fetch_one(
            f"SELECT COUNT(*) FILTER (WHERE outcome = 'MATCH') AS passed, "
            f"COUNT(*) FILTER (WHERE outcome IN ('MATCH', 'MISMATCH')) AS decided "
            f"FROM {S}.validation_results"
        )
    except Exception:  # noqa: BLE001
        return None
    decided = _as_int((row or {}).get("decided"))
    if decided == 0:
        return None
    return round(100.0 * _as_int((row or {}).get("passed")) / decided, 1)


def _daily_series(rows: List[Dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    series = []
    consumers: Dict[str, int] = {}
    for row in rows:
        series.append(
            {
                "day": str(row.get("usage_date")),
                "queries": _as_int(row.get("queries")),
                "distinct_users": _as_int(row.get("distinct_users")),
            }
        )
        for kind, count in _as_dict(row.get("consumers")).items():
            consumers[kind] = consumers.get(kind, 0) + _as_int(count)
    return series, consumers


def _build_detail(
    mv: Dict[str, Any],
    *,
    pattern_ids: List[str],
    daily_rows: List[Dict[str, Any]],
    snapshot: Dict[str, Any],
    cost: Dict[str, float] | None,
    outcomes: Dict[str, int],
) -> Dict[str, Any]:
    usage = _as_dict(snapshot.get("usage"))
    migration_raw = _as_dict(snapshot.get("migration"))
    mat = _as_dict(snapshot.get("materialization"))
    plan = _as_dict(mv.get("materialization_plan"))
    plan_block = _as_dict(plan.get("materialization"))
    series, consumer_totals = _daily_series(daily_rows)
    reads_30d = sum(p["queries"] for p in series) if series else _as_int(usage.get("reads_30d"))
    reads_7d = _as_int(usage.get("reads_7d"))
    mv_p50 = _as_float(usage.get("mv_p50_ms"))
    mv_p95 = _as_float(usage.get("mv_p95_ms"))
    legacy_p50 = _as_float(migration_raw.get("legacy_p50_ms"))
    legacy_p95 = _as_float(migration_raw.get("legacy_p95_ms"))
    est_saved: float | None = None
    if mv_p50 is not None and legacy_p50 is not None:
        est_saved = round(max(0.0, legacy_p50 - mv_p50) / 1000.0 * reads_30d, 1)

    grains = [
        {
            "name": str(g.get("name") or ""),
            "dimensions": [str(d) for d in (g.get("dimensions") or [])],
            "measures": [str(m) for m in (g.get("measures") or [])],
        }
        for g in (plan_block.get("materialized_views") or [])
        if isinstance(g, dict)
    ]
    plan_schedule_value = plan.get("schedule") or plan_block.get("schedule")
    schedule_block = _as_dict(mat.get("schedule"))
    current = schedule_block.get("current") or mat.get("configured_schedule") or plan_schedule_value
    served = _as_float(mat.get("served_pct"))

    return {
        "mv_status_id": mv.get("id"),
        "mv_name": mv.get("mv_name", ""),
        "candidate_id": mv.get("candidate_id"),
        "group_id": mv.get("group_id"),
        "pattern_id": pattern_ids[0] if pattern_ids else None,
        "pattern_ids": pattern_ids,
        "finalized_at": str(mv.get("finalized_at")) if mv.get("finalized_at") else None,
        "status": "measured" if snapshot else "no_data",
        "usage_state": str(mv.get("usage_state") or "UNKNOWN"),
        "last_observed_query_at": str(usage.get("last_read_at")) if usage.get("last_read_at") else None,
        "evidence_source": snapshot.get("evidence_source"),
        "adoption": {
            "reads_7d": reads_7d,
            "reads_30d": reads_30d,
            "distinct_users_30d": _as_int(usage.get("distinct_users_30d")),
            "daily": series,
            "consumers": {
                kind: consumer_totals.get(kind, _as_int(_as_dict(usage.get("consumers")).get(kind)))
                for kind in ("job", "dashboard", "notebook", "sql_query", "genie_space", "alert", "pipeline", "other")
            },
        },
        "migration": {
            "status": migration_raw.get("status") or "no_data",
            "migration_rate": _as_float(migration_raw.get("migration_rate")),
            "mv_reads_30d": _as_int(migration_raw.get("mv_reads_30d")) or reads_30d,
            "legacy_remaining_30d": _as_int(migration_raw.get("legacy_remaining_30d")),
            "legacy_unknown_30d": _as_int(migration_raw.get("legacy_unknown_30d")),
            "top_legacy": list(migration_raw.get("top_legacy") or [])[:5],
        },
        "performance": {
            "window_days": IMPACT_PERIOD_DAYS,
            "mv_p50_ms": mv_p50,
            "mv_p95_ms": mv_p95,
            "legacy_p50_ms": legacy_p50,
            "legacy_p95_ms": legacy_p95,
            "mv_queries_30d": reads_30d,
            "est_time_saved_sec_30d": est_saved,
        },
        "materialization": {
            "grains": grains,
            "grain_count": len(grains),
            "schedule": {
                "current": current,
                "recommended": schedule_block.get("recommended"),
                "rule": schedule_block.get("rule"),
                "drift": schedule_block.get("drift"),
                "rationale": rationale_without_source_ids(
                    list(schedule_block.get("rationale") or plan.get("rationale") or [])[:12]
                ),
            },
            "last_refresh": {
                "status": mat.get("refresh_status"),
                "time": mat.get("refresh_time"),
                "pipeline_id": mat.get("pipeline_id"),
            },
            "served_pct": served,
            "sampled": _as_int(mat.get("sampled")),
            "upkeep_cost_usd_30d": None if cost is None else cost["usd"],
            "upkeep_dbus_30d": None if cost is None else cost["dbus"],
        },
        "validation": {
            "status": mv.get("validation_status"),
            "validated_at": str(mv.get("validated_at")) if mv.get("validated_at") else None,
            "outcomes": outcomes,
        },
    }


def _rebuild_mv_impact(_: int) -> dict[str, Any]:
    """Impact payload for all finalized metric views, from the adoption job's tables."""
    finalized = _fetch_finalized_rows()
    if not finalized:
        return _default_mv_impact_payload(IMPACT_PERIOD_DAYS)

    daily_by_mv = _load_daily_usage()
    cost_by_mv = _load_cost_summary()
    outcomes_by_mv = _load_validation_outcomes()

    details: List[Dict[str, Any]] = []
    usage_counts = {state: 0 for state in USAGE_STATES}
    reads_total = 0
    fleet_distinct_users = 0
    measured_reads = 0
    measured_coverable = 0
    legacy_remaining = 0
    est_total: float | None = None
    upkeep_usd = 0.0
    upkeep_dbus = 0.0

    for mv in finalized:
        snapshot = _as_dict(mv.get("adoption_summary"))
        detail = _build_detail(
            mv,
            pattern_ids=_resolve_pattern_ids(mv),
            daily_rows=daily_by_mv.get(_as_int(mv.get("id")), []),
            snapshot=snapshot,
            cost=cost_by_mv.get(_as_int(mv.get("id"))),
            outcomes=outcomes_by_mv.get(_as_int(mv.get("id")), {}),
        )
        details.append(detail)

        state = detail["usage_state"] if detail["usage_state"] in usage_counts else "UNKNOWN"
        usage_counts[state] += 1
        reads_total += detail["adoption"]["reads_30d"]
        # Each refresh stores the fleet-wide reader count on every view; the latest one is the fleet figure.
        usage = _as_dict(snapshot.get("usage"))
        fleet_distinct_users = max(
            fleet_distinct_users,
            _as_int(usage.get("fleet_distinct_users_30d", usage.get("distinct_users_30d"))),
        )
        migration = detail["migration"]
        legacy_remaining += migration["legacy_remaining_30d"]
        if migration["status"] == "measured" and migration["migration_rate"] is not None:
            measured_reads += migration["mv_reads_30d"]
            measured_coverable += migration["legacy_remaining_30d"]
        saved = detail["performance"]["est_time_saved_sec_30d"]
        if saved is not None:
            est_total = (est_total or 0.0) + saved
        cost = cost_by_mv.get(_as_int(mv.get("id")))
        if cost is not None:
            upkeep_usd += cost["usd"]
            upkeep_dbus += cost["dbus"]

    migration_rate = None
    if measured_reads + measured_coverable > 0:
        migration_rate = round(measured_reads / float(measured_reads + measured_coverable), 4)

    return {
        "summary": {
            "total_mvs": len(finalized),
            "usage_counts": usage_counts,
            "mv_reads_30d": reads_total,
            "distinct_users_30d": fleet_distinct_users,
            "migration_rate": migration_rate,
            "legacy_remaining_30d": legacy_remaining,
            "est_time_saved_sec_30d": None if est_total is None else round(est_total, 1),
            "upkeep_cost_usd_30d": round(upkeep_usd, 4),
            "upkeep_dbus_30d": round(upkeep_dbus, 2),
            "validation_pass_rate": _validation_pass_rate(),
        },
        "details": details,
    }


@router.get("/mv-impact")
def get_mv_impact(background_tasks: BackgroundTasks, request: Request, force: bool = False):
    """Cached impact summary. Non-admins can start a rebuild at most once per cache TTL; only admins can force one."""
    admin = caller_is_admin_or_false(request)
    if force and not admin:
        raise HTTPException(status_code=403, detail="Forcing a rebuild is limited to app admins.")
    document = _get_mv_impact_document()
    if should_refresh_document(document, force=force) and caller_may_enqueue_refresh(document, is_admin=admin):
        queue_cached_refresh(
            background_tasks,
            cache_key=IMPACT_CACHE_KEY,
            period_days=IMPACT_PERIOD_DAYS,
            default_payload_factory=_default_mv_impact_payload,
            build_payload=_rebuild_mv_impact,
        )
        document = _get_mv_impact_document()
    return _impact_response(document, admin=caller_is_admin_or_false(request))


def _load_cost_summary() -> Dict[int, Dict[str, float]]:
    """Materialization upkeep per view (last 30 days) from mv_cost_snapshots."""
    try:
        rows = fetch_all(
            f"SELECT mv_status_id, SUM(total_dbus) as dbus, SUM(total_cost_usd) as usd "
            f"FROM {S}.mv_cost_snapshots "
            f"WHERE snapshot_date >= CURRENT_DATE - INTERVAL '30 days' "
            f"GROUP BY mv_status_id"
        )
        return {
            int(r["mv_status_id"]): {
                "dbus": round(float(r.get("dbus") or 0), 2),
                "usd": round(float(r.get("usd") or 0), 4),
            }
            for r in rows
        }
    except Exception as exc:  # noqa: BLE001 - the impact page shows no upkeep cost rather than failing
        logger.warning("Upkeep cost summary unavailable: %s", exc)
        return {}
