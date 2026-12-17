"""Category-first spend tracking with live billing attribution."""

from __future__ import annotations

import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request

from src.adoption import parse_pipeline_id, validated_fqn
from src.cost_tracking import (
    CATEGORY_BUILD_VIEWS,
    CATEGORY_FIND_OPPORTUNITIES,
    CATEGORY_KEEP_VIEWS_CURRENT,
    coerce_datetime,
    overlap_ratio,
    overlap_seconds,
)
from src.ddl_guard import quote_string_literal

from ..auth import caller_is_admin_or_false, get_app_bearer_token, get_warehouse_id, get_workspace_host, require_admin
from ..cache_refresh import (
    caller_may_enqueue_refresh,
    load_cached_document,
    queue_cached_refresh,
    should_refresh_document,
)
from ..db import fetch_all, insert_with_generated_id
from ..discovery_compute import resolve_discovery_job_id
from ..redact import error_text_for

logger = logging.getLogger(__name__)
router = APIRouter()

S = "automated_uc_metric_views"
COST_CACHE_KEY = "cost_overview"
_BUILD_STATEMENT_BATCH_SIZE = 100
_WAREHOUSE_USAGE_BATCH_SIZE = 10
_MV_REFRESH_BATCH_SIZE = 25
_SAFE_TEXT_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]+$")
_SAFE_INT_RE = re.compile(r"^\d+$")


def _float(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _safe_text_id(value: Any) -> str:
    text = str(value or "").strip()
    if not text or not _SAFE_TEXT_ID_RE.match(text):
        return ""
    return text


def _safe_int_text(value: Any) -> str:
    text = str(value or "").strip()
    if not text or not _SAFE_INT_RE.match(text):
        return ""
    return text


def _materialization_pipeline_id(executor, mv_name: str) -> str | None:
    """Lakeflow pipeline id that refreshes the view's materialization (DESCRIBE EXTENDED), or None.

    Billing rows are matched on this exact id. Matching on name substrings would also pick up unrelated jobs
    and notebooks whose names contained the view name.
    """
    try:
        rows = executor.execute_fetchall(f"DESCRIBE EXTENDED {validated_fqn(mv_name)}")
    except Exception as exc:  # noqa: BLE001 - no pipeline id means no billing match, not an error
        logger.debug("DESCRIBE EXTENDED failed for %s: %s", mv_name, exc)
        return None
    return parse_pipeline_id(rows)


def _cache_key() -> str:
    return COST_CACHE_KEY


def _sql_literal(value: Any) -> str:
    """Escape a value for use inside a single-quoted SQL literal (backslashes too, not only quotes)."""
    return str(value or "").replace("\\", "\\\\").replace("'", "''")


def _chunked(items: list[Any], size: int) -> list[list[Any]]:
    if size <= 0:
        return [items]
    return [items[i : i + size] for i in range(0, len(items), size)]


def _default_cost_overview(days: int) -> dict[str, Any]:
    return {
        "summary": {
            "period_days": days,
            "total_spend_usd": 0.0,
            "total_estimated_value_usd": 0.0,
            "net_value_usd": 0.0,
            "cached_at": None,
        },
        "categories": {
            CATEGORY_FIND_OPPORTUNITIES: {
                "label": "Find opportunities",
                "cost_usd": 0.0,
                "advanced_dbus": 0.0,
                "item_count": 0,
                "secondary_label": "Discovery runs",
                "secondary_value": 0,
                "value_usd": None,
                "breakdown": {
                    "ai_assistance_usd": 0.0,
                    "discovery_runs_usd": 0.0,
                },
            },
            CATEGORY_BUILD_VIEWS: {
                "label": "Build views",
                "cost_usd": 0.0,
                "advanced_dbus": 0.0,
                "item_count": 0,
                "secondary_label": "Build steps",
                "secondary_value": 0,
                "value_usd": None,
                "breakdown": {
                    "ai_assistance_usd": 0.0,
                    "warehouse_work_usd": 0.0,
                },
            },
            CATEGORY_KEEP_VIEWS_CURRENT: {
                "label": "Keep views current",
                "cost_usd": 0.0,
                "advanced_dbus": 0.0,
                "item_count": 0,
                "secondary_label": "Refreshes",
                "secondary_value": 0,
                "value_usd": 0.0,
                "breakdown": {
                    "refresh_cost_usd": 0.0,
                },
            },
        },
        "details": {
            "recent_discovery_runs": [],
            "recent_build_events": [],
            "current_upkeep": [],
        },
    }


def _cost_public_meta(meta: dict[str, Any]) -> dict[str, Any]:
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


def _get_cost_overview_document(days: int) -> dict[str, Any]:
    return load_cached_document(
        _cache_key(),
        days,
        default_payload_factory=_default_cost_overview,
    )


def _cost_response(document: dict[str, Any]) -> dict[str, Any]:
    payload = dict(document.get("payload") or _default_cost_overview(30))
    payload["meta"] = _cost_public_meta(document.get("meta") or {})
    return payload


_LLM_ENDPOINT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def _llm_targets() -> tuple[list[str], str]:
    candidates: list[str] = []
    env_endpoint = (os.getenv("LLM_ENDPOINT") or "").strip()
    if env_endpoint:
        candidates.append(env_endpoint.lower())
    env_gateway_model = (os.getenv("LLM_GATEWAY_MODEL") or "").strip()
    if env_gateway_model:
        candidates.append(env_gateway_model.lower())
    cfg_rows = fetch_all(f"SELECT key, value FROM {S}.discovery_config WHERE key = 'llm_endpoint'")
    for row in cfg_rows:
        endpoint = str(row.get("value") or "").strip().lower()
        if endpoint:
            candidates.append(endpoint)
    deduped = list(dict.fromkeys(candidates))
    # Endpoint names are interpolated into a billing SQL predicate: keep only plain endpoint names.
    valid = [name for name in deduped if _LLM_ENDPOINT_RE.match(name)]
    if len(valid) != len(deduped):
        logger.warning(
            "Ignoring %d LLM endpoint setting(s) that are not plain endpoint names", len(deduped) - len(valid)
        )
    return valid, "automated-uc-metric-views"


def _record_refresh_snapshot(
    *,
    mv_status_id: int,
    mv_name: str,
    snapshot_date: str,
    refresh_count: int,
    total_dbus: float,
    total_cost_usd: float,
    avg_dbu_per_refresh: float,
    compute_type: str,
) -> None:
    insert_with_generated_id(
        f"{S}.mv_cost_snapshots",
        f"INSERT INTO {S}.mv_cost_snapshots "
        f"(id, mv_status_id, mv_name, snapshot_date, refresh_count, total_dbus, "
        f"total_cost_usd, avg_refresh_duration_sec, compute_type) "
        f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        f"ON CONFLICT (mv_status_id, snapshot_date, compute_type) "
        f"DO UPDATE SET refresh_count = EXCLUDED.refresh_count, "
        f"total_dbus = EXCLUDED.total_dbus, total_cost_usd = EXCLUDED.total_cost_usd",
        (
            mv_status_id,
            mv_name,
            snapshot_date,
            refresh_count,
            total_dbus,
            total_cost_usd,
            avg_dbu_per_refresh,
            compute_type,
        ),
    )


def _build_refresh_cost_summary(days: int) -> dict[str, Any]:
    mv_costs = fetch_all(
        f"SELECT "
        f"  cs.mv_status_id, cs.mv_name, "
        f"  SUM(cs.refresh_count) as total_refreshes, "
        f"  SUM(cs.total_dbus) as total_dbus, "
        f"  SUM(cs.total_cost_usd) as total_cost_usd, "
        f"  AVG(cs.avg_refresh_duration_sec) as avg_refresh_duration_sec, "
        f"  ms.usage_state, ms.finalized_at, "
        f"  COALESCE(c.compute_waste_sec, 0) as compute_saved_sec "
        f"FROM {S}.mv_cost_snapshots cs "
        f"JOIN {S}.mv_status ms ON cs.mv_status_id = ms.id "
        f"LEFT JOIN {S}.mv_candidates c ON ms.candidate_id = c.id "
        f"WHERE cs.snapshot_date >= CURRENT_DATE - INTERVAL '%s days' "
        f"GROUP BY cs.mv_status_id, cs.mv_name, ms.usage_state, ms.finalized_at, c.compute_waste_sec "
        f"ORDER BY total_cost_usd DESC",
        (days,),
    )

    total_dbus = 0.0
    total_cost_usd = 0.0
    total_refreshes = 0
    details: List[Dict[str, Any]] = []

    for row in mv_costs:
        dbus = _float(row.get("total_dbus"))
        cost = _float(row.get("total_cost_usd"))
        refreshes = _int(row.get("total_refreshes"))
        total_dbus += dbus
        total_cost_usd += cost
        total_refreshes += refreshes

        compute_saved = _float(row.get("compute_saved_sec"))
        savings_usd = compute_saved * 0.07 / 3600.0 if compute_saved > 0 else 0.0
        roi = (savings_usd / cost - 1) * 100 if cost > 0 else None

        details.append(
            {
                "mv_status_id": row["mv_status_id"],
                "mv_name": row["mv_name"],
                "total_refreshes": refreshes,
                "total_dbus": round(dbus, 2),
                "total_cost_usd": round(cost, 4),
                "avg_refresh_duration_sec": round(_float(row.get("avg_refresh_duration_sec")), 1),
                "usage_state": row.get("usage_state", "UNKNOWN"),
                "finalized_at": str(row["finalized_at"]) if row.get("finalized_at") else None,
                "compute_saved_sec": round(compute_saved, 1),
                "estimated_savings_usd": round(savings_usd, 4),
                "roi_percent": round(roi, 1) if roi is not None else None,
            }
        )

    total_savings_usd = sum(d["estimated_savings_usd"] for d in details)
    overall_roi = ((total_savings_usd / total_cost_usd - 1) * 100) if total_cost_usd > 0 else None
    return {
        "summary": {
            "period_days": days,
            "total_dbus": round(total_dbus, 2),
            "total_cost_usd": round(total_cost_usd, 4),
            "total_refreshes": total_refreshes,
            "total_savings_usd": round(total_savings_usd, 4),
            "net_savings_usd": round(total_savings_usd - total_cost_usd, 4),
            "overall_roi_percent": round(overall_roi, 1) if overall_roi is not None else None,
        },
        "details": details,
    }


def _load_recent_discovery_runs(executor, days: int) -> list[dict[str, Any]]:
    try:
        fallback_job_id = _safe_int_text(resolve_discovery_job_id())
    except (RuntimeError, ValueError):
        fallback_job_id = ""
    runs = fetch_all(
        f"SELECT run_id, job_id, databricks_run_id, started_at, completed_at, queries_analyzed, patterns_found "
        f"FROM {S}.pipeline_runs "
        f"WHERE status = 'COMPLETED' AND databricks_run_id IS NOT NULL "
        f"AND started_at >= NOW() - (%s * INTERVAL '1 day') "
        f"ORDER BY started_at DESC LIMIT 20",
        (days,),
    )
    filters = []
    for run in runs:
        job_id = _safe_int_text(run.get("job_id")) or fallback_job_id
        job_run_id = _safe_int_text(run.get("databricks_run_id"))
        if job_id and job_run_id:
            filters.append((job_id, job_run_id))
    if not filters:
        return []

    predicate = " OR ".join(
        f"(u.usage_metadata.job_id = '{job_id}' AND u.usage_metadata.job_run_id = '{job_run_id}')"
        for job_id, job_run_id in filters
    )
    result = executor.execute(
        f"""
        SELECT
            CAST(u.usage_metadata.job_run_id AS STRING) AS job_run_id,
            SUM(CASE WHEN LOWER(COALESCE(u.usage_unit, '')) = 'dbu' THEN u.usage_quantity ELSE 0 END) AS total_dbus,
            SUM(u.usage_quantity * COALESCE(p.pricing.default, 0)) AS total_cost_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices p
            ON u.sku_name = p.sku_name
            AND p.price_start_time <= u.usage_date
            AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
        WHERE ({predicate})
          AND u.usage_date >= DATE_SUB(CURRENT_DATE(), {days})
        GROUP BY CAST(u.usage_metadata.job_run_id AS STRING)
        """
    )
    rows = result.get("result", {}).get("data_array", [])
    cols = executor.get_columns(result)
    by_run_id = {str(r[0]): dict(zip(cols, r)) for r in rows if len(r) >= 1}
    details = []
    for run in runs:
        job_run_id = _safe_int_text(run.get("databricks_run_id"))
        billing = by_run_id.get(job_run_id, {})
        details.append(
            {
                "run_id": str(run.get("run_id") or ""),
                "started_at": str(run.get("started_at")) if run.get("started_at") else None,
                "completed_at": str(run.get("completed_at")) if run.get("completed_at") else None,
                "queries_analyzed": _int(run.get("queries_analyzed")),
                "patterns_found": _int(run.get("patterns_found")),
                "cost_usd": round(_float(billing.get("total_cost_usd")), 4),
                "advanced_dbus": round(_float(billing.get("total_dbus")), 4),
            }
        )
    return details


def _fetch_build_events(days: int) -> list[dict[str, Any]]:
    return fetch_all(
        f"SELECT mv_status_id, mv_name, phase, statement_id, statement_kind, created_at "
        f"FROM {S}.mv_statement_events "
        f"WHERE created_at >= NOW() - (%s * INTERVAL '1 day') "
        f"ORDER BY created_at DESC LIMIT 100",
        (days,),
    )


def _blank_build_event_cost(
    event: dict[str, Any],
    *,
    query_duration_ms: float | None = None,
    task_duration_ms: float | None = None,
) -> dict[str, Any]:
    return {
        "mv_status_id": event.get("mv_status_id"),
        "mv_name": event.get("mv_name"),
        "phase": event.get("phase"),
        "created_at": str(event.get("created_at")) if event.get("created_at") else None,
        "cost_usd": 0.0,
        "advanced_dbus": 0.0,
        "query_duration_ms": query_duration_ms,
        "task_duration_ms": task_duration_ms,
    }


def _load_statement_histories(executor, statement_ids: list[str]) -> dict[str, dict[str, Any]]:
    histories: dict[str, dict[str, Any]] = {}
    for chunk in _chunked(statement_ids, _BUILD_STATEMENT_BATCH_SIZE):
        if not chunk:
            continue
        statement_ids_sql = ", ".join(f"'{_sql_literal(statement_id)}'" for statement_id in chunk)
        result = executor.execute(
            f"""
            SELECT
                CAST(statement_id AS STRING) AS statement_id,
                CAST(start_time AS STRING) AS start_time,
                CAST(end_time AS STRING) AS end_time,
                CAST(compute.warehouse_id AS STRING) AS warehouse_id,
                total_duration_ms,
                total_task_duration_ms
            FROM system.query.history
            WHERE statement_id IN ({statement_ids_sql})
            """
        )
        rows = result.get("result", {}).get("data_array", [])
        cols = executor.get_columns(result)
        for row in rows:
            row_dict = dict(zip(cols, row))
            statement_id = _safe_text_id(row_dict.get("statement_id"))
            if statement_id:
                histories[statement_id] = row_dict
    return histories


def _load_warehouse_usage_rows(
    executor, warehouse_windows: dict[str, dict[str, Any]], days: int
) -> dict[str, list[dict[str, Any]]]:
    usage_by_warehouse: dict[str, list[dict[str, Any]]] = {}
    items = [
        (
            warehouse_id,
            data.get("min_start"),
            data.get("max_end"),
        )
        for warehouse_id, data in warehouse_windows.items()
        if warehouse_id and data.get("min_start") and data.get("max_end")
    ]
    for chunk in _chunked(items, _WAREHOUSE_USAGE_BATCH_SIZE):
        if not chunk:
            continue
        predicates = []
        for warehouse_id, min_start, max_end in chunk:
            predicates.append(
                "("
                f"CAST(u.usage_metadata.warehouse_id AS STRING) = '{_sql_literal(warehouse_id)}' "
                f"AND u.usage_start_time < TIMESTAMP '{_sql_literal(max_end)}' "
                f"AND u.usage_end_time > TIMESTAMP '{_sql_literal(min_start)}'"
                ")"
            )
        result = executor.execute(
            f"""
            SELECT
                CAST(u.usage_metadata.warehouse_id AS STRING) AS warehouse_id,
                CAST(u.usage_start_time AS STRING) AS usage_start_time,
                CAST(u.usage_end_time AS STRING) AS usage_end_time,
                u.usage_quantity,
                COALESCE(p.pricing.default, 0) AS unit_price,
                u.usage_unit
            FROM system.billing.usage u
            LEFT JOIN system.billing.list_prices p
                ON u.sku_name = p.sku_name
                AND p.price_start_time <= u.usage_date
                AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
            WHERE ({' OR '.join(predicates)})
              AND u.usage_date >= DATE_SUB(CURRENT_DATE(), {days})
            """
        )
        rows = result.get("result", {}).get("data_array", [])
        cols = executor.get_columns(result)
        for row in rows:
            row_dict = dict(zip(cols, row))
            warehouse_id = _safe_text_id(row_dict.get("warehouse_id"))
            if warehouse_id:
                usage_by_warehouse.setdefault(warehouse_id, []).append(row_dict)
    return usage_by_warehouse


def _load_build_statement_costs_batched(executor, days: int, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    statement_ids = list(
        dict.fromkeys(
            statement_id
            for statement_id in (_safe_text_id(event.get("statement_id")) for event in events)
            if statement_id
        )
    )
    histories = _load_statement_histories(executor, statement_ids)
    details: list[dict[str, Any]] = []
    event_states: list[dict[str, Any]] = []
    events_by_warehouse: dict[str, list[dict[str, Any]]] = {}
    warehouse_windows: dict[str, dict[str, Any]] = {}

    for event in events:
        statement_id = _safe_text_id(event.get("statement_id"))
        history = histories.get(statement_id, {})
        query_duration_ms = round(_float(history.get("total_duration_ms")), 1) if history else None
        task_duration_ms = round(_float(history.get("total_task_duration_ms")), 1) if history else None
        result = _blank_build_event_cost(
            event,
            query_duration_ms=query_duration_ms,
            task_duration_ms=task_duration_ms,
        )
        details.append(result)
        if not history:
            continue

        warehouse_id = _safe_text_id(history.get("warehouse_id"))
        start_time = str(history.get("start_time") or "")
        end_time = str(history.get("end_time") or "")
        start_dt = coerce_datetime(start_time)
        end_dt = coerce_datetime(end_time)
        if not warehouse_id or not start_dt or not end_dt or end_dt <= start_dt:
            continue

        state = {
            "warehouse_id": warehouse_id,
            "start_dt": start_dt,
            "end_dt": end_dt,
            "result": result,
            "cost_usd_acc": 0.0,
            "advanced_dbus_acc": 0.0,
        }
        event_states.append(state)
        events_by_warehouse.setdefault(warehouse_id, []).append(state)
        window = warehouse_windows.get(warehouse_id)
        if window is None:
            warehouse_windows[warehouse_id] = {
                "min_start": start_time,
                "max_end": end_time,
                "min_start_dt": start_dt,
                "max_end_dt": end_dt,
            }
        else:
            if start_dt < window["min_start_dt"]:
                window["min_start_dt"] = start_dt
                window["min_start"] = start_time
            if end_dt > window["max_end_dt"]:
                window["max_end_dt"] = end_dt
                window["max_end"] = end_time

    if not event_states:
        return details

    usage_by_warehouse = _load_warehouse_usage_rows(executor, warehouse_windows, days)
    for warehouse_id, usage_rows in usage_by_warehouse.items():
        warehouse_events = events_by_warehouse.get(warehouse_id, [])
        if not warehouse_events:
            continue
        for usage in usage_rows:
            usage_start_dt = coerce_datetime(usage.get("usage_start_time"))
            usage_end_dt = coerce_datetime(usage.get("usage_end_time"))
            if not usage_start_dt or not usage_end_dt or usage_end_dt <= usage_start_dt:
                continue
            usage_seconds = max((usage_end_dt - usage_start_dt).total_seconds(), 0.0)
            if usage_seconds <= 0:
                continue
            quantity = _float(usage.get("usage_quantity"))
            unit_price = _float(usage.get("unit_price"))
            usage_unit = str(usage.get("usage_unit") or "").strip().lower()
            for event_state in warehouse_events:
                overlap = overlap_seconds(
                    event_state["start_dt"],
                    event_state["end_dt"],
                    usage_start_dt,
                    usage_end_dt,
                )
                if overlap <= 0:
                    continue
                prorated_quantity = quantity * (overlap / usage_seconds)
                event_state["cost_usd_acc"] += prorated_quantity * unit_price
                if usage_unit == "dbu":
                    event_state["advanced_dbus_acc"] += prorated_quantity

    for event_state in event_states:
        event_state["result"]["cost_usd"] = round(event_state["cost_usd_acc"], 4)
        event_state["result"]["advanced_dbus"] = round(event_state["advanced_dbus_acc"], 4)

    return details


def _load_build_statement_costs_fallback(executor, days: int, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    def _measure_one(event: dict[str, Any]) -> dict[str, Any]:
        statement_id = _safe_text_id(event.get("statement_id"))
        if not statement_id:
            return _blank_build_event_cost(event)

        history_result = executor.execute(
            f"""
            SELECT
                CAST(start_time AS STRING) AS start_time,
                CAST(end_time AS STRING) AS end_time,
                CAST(compute.warehouse_id AS STRING) AS warehouse_id,
                total_duration_ms,
                total_task_duration_ms
            FROM system.query.history
            WHERE statement_id = '{statement_id}'
            LIMIT 1
            """
        )
        history_rows = history_result.get("result", {}).get("data_array", [])
        history_cols = executor.get_columns(history_result)
        if not history_rows:
            return _blank_build_event_cost(event)
        history = dict(zip(history_cols, history_rows[0]))
        warehouse_id = _safe_text_id(history.get("warehouse_id"))
        start_time = str(history.get("start_time") or "")
        end_time = str(history.get("end_time") or "")
        query_duration_ms = round(_float(history.get("total_duration_ms")), 1)
        task_duration_ms = round(_float(history.get("total_task_duration_ms")), 1)
        if not warehouse_id or not start_time or not end_time:
            return _blank_build_event_cost(
                event,
                query_duration_ms=query_duration_ms,
                task_duration_ms=task_duration_ms,
            )
        usage_result = executor.execute(
            f"""
            SELECT
                CAST(u.usage_start_time AS STRING) AS usage_start_time,
                CAST(u.usage_end_time AS STRING) AS usage_end_time,
                u.usage_quantity,
                COALESCE(p.pricing.default, 0) AS unit_price,
                u.usage_unit
            FROM system.billing.usage u
            LEFT JOIN system.billing.list_prices p
                ON u.sku_name = p.sku_name
                AND p.price_start_time <= u.usage_date
                AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
            WHERE u.usage_metadata.warehouse_id = {quote_string_literal(warehouse_id)}
              AND u.usage_start_time < TIMESTAMP {quote_string_literal(end_time)}
              AND u.usage_end_time > TIMESTAMP {quote_string_literal(start_time)}
              AND u.usage_date >= DATE_SUB(CURRENT_DATE(), {int(days)})
            """
        )
        usage_rows = usage_result.get("result", {}).get("data_array", [])
        usage_cols = executor.get_columns(usage_result)
        total_cost_usd = 0.0
        total_dbus = 0.0
        for usage_row in usage_rows:
            usage = dict(zip(usage_cols, usage_row))
            ratio = overlap_ratio(
                start_time,
                end_time,
                usage.get("usage_start_time"),
                usage.get("usage_end_time"),
            )
            if ratio <= 0:
                continue
            quantity = _float(usage.get("usage_quantity")) * ratio
            total_cost_usd += quantity * _float(usage.get("unit_price"))
            if str(usage.get("usage_unit") or "").strip().lower() == "dbu":
                total_dbus += quantity
        result = _blank_build_event_cost(
            event,
            query_duration_ms=query_duration_ms,
            task_duration_ms=task_duration_ms,
        )
        result["cost_usd"] = round(total_cost_usd, 4)
        result["advanced_dbus"] = round(total_dbus, 4)
        return result

    with ThreadPoolExecutor(max_workers=4) as pool:
        return list(pool.map(_measure_one, events))


def _load_build_statement_costs(executor, days: int) -> list[dict[str, Any]]:
    events = _fetch_build_events(days)
    if not events:
        return []
    try:
        return _load_build_statement_costs_batched(executor, days, events)
    except Exception as exc:  # noqa: BLE001 - the per-event path computes the same costs
        logger.warning("Falling back to per-event build cost attribution: %s", exc)
        return _load_build_statement_costs_fallback(executor, days, events)


def _aggregate_build_events(build_events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for event in build_events:
        mv_name = str(event.get("mv_name") or "").strip()
        mv_status_id = event.get("mv_status_id")
        group_key = mv_name or f"mv_status:{mv_status_id}"
        phase = str(event.get("phase") or "").strip()
        created_at = str(event.get("created_at") or "") or None
        bucket = grouped.get(group_key)
        if bucket is None:
            bucket = {
                "mv_status_id": mv_status_id,
                "mv_name": mv_name or None,
                "phase": phase,
                "latest_phase": phase,
                "created_at": created_at,
                "cost_usd": 0.0,
                "advanced_dbus": 0.0,
                "query_duration_ms": 0.0,
                "task_duration_ms": 0.0,
                "step_count": 0,
            }
            grouped[group_key] = bucket
            order.append(group_key)
        bucket["cost_usd"] += _float(event.get("cost_usd"))
        bucket["advanced_dbus"] += _float(event.get("advanced_dbus"))
        bucket["query_duration_ms"] += _float(event.get("query_duration_ms"))
        bucket["task_duration_ms"] += _float(event.get("task_duration_ms"))
        bucket["step_count"] += 1
        if bucket.get("created_at") is None and created_at is not None:
            bucket["created_at"] = created_at
        if bucket.get("latest_phase") in (None, "") and phase:
            bucket["latest_phase"] = phase
            bucket["phase"] = phase

    aggregated: list[dict[str, Any]] = []
    for group_key in order:
        bucket = grouped[group_key]
        aggregated.append(
            {
                "mv_status_id": bucket.get("mv_status_id"),
                "mv_name": bucket.get("mv_name"),
                "phase": bucket.get("phase") or "",
                "latest_phase": bucket.get("latest_phase") or "",
                "created_at": bucket.get("created_at"),
                "cost_usd": round(_float(bucket.get("cost_usd")), 4),
                "advanced_dbus": round(_float(bucket.get("advanced_dbus")), 4),
                "query_duration_ms": round(_float(bucket.get("query_duration_ms")), 1),
                "task_duration_ms": round(_float(bucket.get("task_duration_ms")), 1),
                "step_count": _int(bucket.get("step_count")),
            }
        )
    return aggregated


def _load_build_llm_spend(executor, days: int) -> dict[str, float]:
    llm_targets, app_name = _llm_targets()
    predicates = []
    if llm_targets:
        endpoint_pred = ", ".join(quote_string_literal(name) for name in llm_targets)
        predicates.append(f"LOWER(COALESCE(CAST(u.usage_metadata.endpoint_name AS STRING), '')) IN ({endpoint_pred})")
    predicates.append("u.product_features.ai_gateway.feature_type IS NOT NULL")
    result = executor.execute(
        f"""
        SELECT
            SUM(CASE WHEN LOWER(COALESCE(u.usage_unit, '')) = 'dbu' THEN u.usage_quantity ELSE 0 END) AS total_dbus,
            SUM(u.usage_quantity * COALESCE(p.pricing.default, 0)) AS total_cost_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices p
            ON u.sku_name = p.sku_name
            AND p.price_start_time <= u.usage_date
            AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
        WHERE u.usage_date >= DATE_SUB(CURRENT_DATE(), {days})
          AND LOWER(COALESCE(CAST(u.usage_metadata.app_name AS STRING), '')) = '{app_name}'
          AND ({' OR '.join(predicates)})
        """
    )
    rows = result.get("result", {}).get("data_array", [])
    if not rows:
        return {"cost_usd": 0.0, "advanced_dbus": 0.0}
    return {
        "cost_usd": round(_float(rows[0][1] if len(rows[0]) > 1 else 0), 4),
        "advanced_dbus": round(_float(rows[0][0]), 4),
    }


def _sync_one_mv_refresh_cost(executor, mv_status_id: int, mv_name: str, pipeline_id: str, days: int) -> bool:
    result = executor.execute(
        f"""
        SELECT
            DATE(u.usage_date) AS snapshot_date,
            COUNT(*) AS refresh_count,
            SUM(CASE WHEN LOWER(COALESCE(u.usage_unit, '')) = 'dbu' THEN u.usage_quantity ELSE 0 END) AS total_dbus,
            SUM(u.usage_quantity * COALESCE(p.pricing.default, 0)) AS total_cost_usd,
            AVG(CASE WHEN LOWER(COALESCE(u.usage_unit, '')) = 'dbu' THEN u.usage_quantity ELSE 0 END) AS avg_dbu_per_refresh,
            u.sku_name AS compute_type
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices p
            ON u.sku_name = p.sku_name
            AND p.price_start_time <= u.usage_date
            AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
        WHERE u.usage_metadata.dlt_pipeline_id = '{_sql_literal(pipeline_id)}'
        AND u.usage_date >= DATE_SUB(CURRENT_DATE(), {days})
        GROUP BY DATE(u.usage_date), u.sku_name
        """
    )
    rows = result.get("result", {}).get("data_array", [])
    cols = executor.get_columns(result)
    for row in rows:
        row_dict = dict(zip(cols, row))
        _record_refresh_snapshot(
            mv_status_id=mv_status_id,
            mv_name=mv_name,
            snapshot_date=str(row_dict.get("snapshot_date") or ""),
            refresh_count=_int(row_dict.get("refresh_count")),
            total_dbus=_float(row_dict.get("total_dbus")),
            total_cost_usd=_float(row_dict.get("total_cost_usd")),
            avg_dbu_per_refresh=_float(row_dict.get("avg_dbu_per_refresh")),
            compute_type=str(row_dict.get("compute_type") or "UNKNOWN"),
        )
    return bool(rows)


def _sync_mv_refresh_costs(executor, days: int) -> dict[str, int]:
    finalized_rows = fetch_all(
        f"SELECT id, mv_name FROM {S}.mv_status WHERE status = 'FINALIZED' AND mv_name IS NOT NULL"
    )
    finalized: list[dict[str, Any]] = []
    mv_name_by_id: dict[int, str] = {}
    for row in finalized_rows:
        mv_name = str(row.get("mv_name") or "")
        mv_status_id = _int(row.get("id"))
        if not mv_status_id:
            continue
        try:
            validated_fqn(mv_name)
        except ValueError:
            continue
        pipeline_id = _materialization_pipeline_id(executor, mv_name)
        if not pipeline_id:
            continue
        finalized.append(
            {
                "mv_status_id": mv_status_id,
                "mv_name": mv_name,
                "pipeline_id": pipeline_id,
            }
        )
        mv_name_by_id[mv_status_id] = mv_name

    synced_ids: set[int] = set()
    for batch in _chunked(finalized, _MV_REFRESH_BATCH_SIZE):
        if not batch:
            continue
        values_sql = ", ".join(f"({item['mv_status_id']}, '{_sql_literal(item['pipeline_id'])}')" for item in batch)
        try:
            result = executor.execute(
                f"""
                WITH finalized_batch AS (
                    SELECT
                        CAST(col1 AS BIGINT) AS mv_status_id,
                        CAST(col2 AS STRING) AS pipeline_id
                    FROM VALUES {values_sql}
                )
                SELECT
                    fb.mv_status_id,
                    DATE(u.usage_date) AS snapshot_date,
                    COUNT(*) AS refresh_count,
                    SUM(CASE WHEN LOWER(COALESCE(u.usage_unit, '')) = 'dbu' THEN u.usage_quantity ELSE 0 END) AS total_dbus,
                    SUM(u.usage_quantity * COALESCE(p.pricing.default, 0)) AS total_cost_usd,
                    AVG(CASE WHEN LOWER(COALESCE(u.usage_unit, '')) = 'dbu' THEN u.usage_quantity ELSE 0 END) AS avg_dbu_per_refresh,
                    u.sku_name AS compute_type
                FROM finalized_batch fb
                JOIN system.billing.usage u
                    ON u.usage_metadata.dlt_pipeline_id = fb.pipeline_id
                LEFT JOIN system.billing.list_prices p
                    ON u.sku_name = p.sku_name
                    AND p.price_start_time <= u.usage_date
                    AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
                WHERE u.usage_date >= DATE_SUB(CURRENT_DATE(), {days})
                GROUP BY fb.mv_status_id, DATE(u.usage_date), u.sku_name
                """
            )
            rows = result.get("result", {}).get("data_array", [])
            cols = executor.get_columns(result)
            for row in rows:
                row_dict = dict(zip(cols, row))
                mv_status_id = _int(row_dict.get("mv_status_id"))
                if not mv_status_id:
                    continue
                _record_refresh_snapshot(
                    mv_status_id=mv_status_id,
                    mv_name=mv_name_by_id.get(mv_status_id, ""),
                    snapshot_date=str(row_dict.get("snapshot_date") or ""),
                    refresh_count=_int(row_dict.get("refresh_count")),
                    total_dbus=_float(row_dict.get("total_dbus")),
                    total_cost_usd=_float(row_dict.get("total_cost_usd")),
                    avg_dbu_per_refresh=_float(row_dict.get("avg_dbu_per_refresh")),
                    compute_type=str(row_dict.get("compute_type") or "UNKNOWN"),
                )
                synced_ids.add(mv_status_id)
        except Exception as exc:  # noqa: BLE001 - the per-view path computes the same costs
            logger.warning("Batched upkeep cost refresh failed; falling back per MV: %s", exc)
            for item in batch:
                try:
                    if _sync_one_mv_refresh_cost(
                        executor,
                        item["mv_status_id"],
                        item["mv_name"],
                        item["pipeline_id"],
                        days,
                    ):
                        synced_ids.add(item["mv_status_id"])
                except Exception as item_exc:  # noqa: BLE001 - one view's cost failure must not stop the others
                    logger.debug("Cost refresh skipped for %s: %s", item["mv_name"], item_exc)
    return {"synced_views": len(synced_ids), "total_views": len(finalized)}


def _refresh_cost_sources(executor, days: int) -> dict[str, int]:
    upkeep = _sync_mv_refresh_costs(executor, days)
    return {
        "synced": upkeep["synced_views"],
        "total": upkeep["total_views"],
        "discovery_runs_synced": 0,
        "build_events_synced": 0,
        "upkeep_views_synced": upkeep["synced_views"],
    }


def _build_cost_overview(executor, days: int) -> dict[str, Any]:
    refresh_summary = _build_refresh_cost_summary(days)
    discovery_runs = _load_recent_discovery_runs(executor, days)
    build_events = _load_build_statement_costs(executor, days)
    build_event_groups = _aggregate_build_events(build_events)
    build_llm = _load_build_llm_spend(executor, days)

    discovery_cost_usd = sum(_float(r.get("cost_usd")) for r in discovery_runs)
    discovery_dbus = sum(_float(r.get("advanced_dbus")) for r in discovery_runs)
    build_compute_cost_usd = sum(_float(r.get("cost_usd")) for r in build_events)
    build_compute_dbus = sum(_float(r.get("advanced_dbus")) for r in build_events)
    upkeep_details = refresh_summary.get("details") or []
    upkeep_cost_usd = _float((refresh_summary.get("summary") or {}).get("total_cost_usd"))
    upkeep_dbus = _float((refresh_summary.get("summary") or {}).get("total_dbus"))
    upkeep_refreshes = _int((refresh_summary.get("summary") or {}).get("total_refreshes"))
    estimated_value_usd = _float((refresh_summary.get("summary") or {}).get("total_savings_usd"))

    find_cost_usd = discovery_cost_usd
    find_dbus = discovery_dbus
    build_cost_usd = build_compute_cost_usd + _float(build_llm.get("cost_usd"))
    build_dbus = build_compute_dbus
    total_spend_usd = find_cost_usd + build_cost_usd + upkeep_cost_usd

    return {
        "summary": {
            "period_days": days,
            "total_spend_usd": round(total_spend_usd, 4),
            "total_estimated_value_usd": round(estimated_value_usd, 4),
            "net_value_usd": round(estimated_value_usd - total_spend_usd, 4),
        },
        "categories": {
            CATEGORY_FIND_OPPORTUNITIES: {
                "label": "Find opportunities",
                "cost_usd": round(find_cost_usd, 4),
                "advanced_dbus": round(find_dbus, 4),
                "item_count": len(discovery_runs),
                "secondary_label": "Discovery runs",
                "secondary_value": len(discovery_runs),
                "value_usd": None,
                "breakdown": {
                    "discovery_runs_usd": round(discovery_cost_usd, 4),
                },
            },
            CATEGORY_BUILD_VIEWS: {
                "label": "Build views",
                "cost_usd": round(build_cost_usd, 4),
                "advanced_dbus": round(build_dbus, 4),
                "item_count": len(build_events),
                "secondary_label": "Build steps",
                "secondary_value": len(build_events),
                "value_usd": None,
                "breakdown": {
                    "ai_assistance_usd": round(_float(build_llm.get("cost_usd")), 4),
                    "warehouse_work_usd": round(build_compute_cost_usd, 4),
                },
            },
            CATEGORY_KEEP_VIEWS_CURRENT: {
                "label": "Keep views current",
                "cost_usd": round(upkeep_cost_usd, 4),
                "advanced_dbus": round(upkeep_dbus, 4),
                "item_count": len(upkeep_details),
                "secondary_label": "Refreshes",
                "secondary_value": upkeep_refreshes,
                "value_usd": round(estimated_value_usd, 4),
                "breakdown": {
                    "refresh_cost_usd": round(upkeep_cost_usd, 4),
                },
            },
        },
        "details": {
            "recent_discovery_runs": discovery_runs,
            "recent_build_events": build_event_groups,
            "current_upkeep": [
                {
                    "mv_status_id": r.get("mv_status_id"),
                    "mv_name": r.get("mv_name"),
                    "refreshes": _int(r.get("total_refreshes")),
                    "cost_usd": round(_float(r.get("total_cost_usd")), 4),
                    "advanced_dbus": round(_float(r.get("total_dbus")), 4),
                    "status": r.get("usage_state"),
                    "finalized_at": r.get("finalized_at"),
                }
                for r in upkeep_details
            ],
        },
    }


def _rebuild_cost_overview(days: int) -> dict[str, Any]:
    app_token = get_app_bearer_token()
    from src.sql_executor import SQLExecutor

    executor = SQLExecutor(get_workspace_host(), get_warehouse_id(), app_token)
    _refresh_cost_sources(executor, days)
    return _build_cost_overview(executor, days)


COST_OVERVIEW_DEFAULT_DAYS = 30


@router.get("/cost")
def get_cost_summary(
    request: Request,
    days: int = Query(COST_OVERVIEW_DEFAULT_DAYS, ge=1, le=365),
):
    """Per-view upkeep cost breakdown and aggregate ROI.

    Same rule as ``/cost/overview``: non-admins get the default period only.
    """
    admin = caller_is_admin_or_false(request)
    if not admin and days != COST_OVERVIEW_DEFAULT_DAYS:
        raise HTTPException(
            status_code=403,
            detail=f"Only the default {COST_OVERVIEW_DEFAULT_DAYS}-day period is available to non-admins.",
        )
    return _build_refresh_cost_summary(days)


@router.get("/cost/overview")
def get_cost_overview(
    background_tasks: BackgroundTasks,
    request: Request,
    days: int = Query(COST_OVERVIEW_DEFAULT_DAYS, ge=1, le=365),
    force: bool = False,
):
    """Category-first spend summary for discovery, build, and upkeep.

    A rebuild runs as the app service principal. Non-admins can start one at most once per cache
    TTL; only admins can force one. Each period has its own cache row, so non-admins are limited to
    the default period: otherwise they could start a new rebuild for every period they ask for.
    """
    admin = caller_is_admin_or_false(request)
    if force and not admin:
        raise HTTPException(status_code=403, detail="Forcing a cost rebuild is limited to app admins.")
    if not admin and days != COST_OVERVIEW_DEFAULT_DAYS:
        raise HTTPException(
            status_code=403,
            detail=f"Only the default {COST_OVERVIEW_DEFAULT_DAYS}-day period is available to non-admins.",
        )
    document = _get_cost_overview_document(days)
    if should_refresh_document(document, force=force) and caller_may_enqueue_refresh(document, is_admin=admin):
        queue_cached_refresh(
            background_tasks,
            cache_key=_cache_key(),
            period_days=days,
            default_payload_factory=_default_cost_overview,
            build_payload=_rebuild_cost_overview,
        )
        document = _get_cost_overview_document(days)
    response = _cost_response(document)
    # The last refresh error text is warehouse detail: admins see it, other callers see a generic reason.
    if not admin and isinstance(response.get("meta"), dict):
        response["meta"]["last_error"] = error_text_for(response["meta"].get("last_error"), is_admin=False)
    return response


@router.get("/cost/{mv_status_id}")
def get_mv_cost_detail(mv_status_id: int):
    """Daily cost history for a single MV."""
    rows = fetch_all(
        f"SELECT * FROM {S}.mv_cost_snapshots WHERE mv_status_id = %s ORDER BY snapshot_date DESC",
        (mv_status_id,),
    )
    if not rows:
        raise HTTPException(404, "No cost data for this MV")

    return {
        "mv_status_id": mv_status_id,
        "snapshots": rows,
        "total_dbus": round(sum(_float(r.get("total_dbus")) for r in rows), 2),
        "total_cost_usd": round(sum(_float(r.get("total_cost_usd")) for r in rows), 4),
    }


@router.post("/cost/refresh", dependencies=[Depends(require_admin)])
def trigger_cost_refresh(
    background_tasks: BackgroundTasks,
    days: int = Query(30, ge=1, le=365),
):
    """Refresh ongoing upkeep cost snapshots from billing data."""
    queued = queue_cached_refresh(
        background_tasks,
        cache_key=_cache_key(),
        period_days=days,
        default_payload_factory=_default_cost_overview,
        build_payload=_rebuild_cost_overview,
    )
    document = _get_cost_overview_document(days)
    meta = _cost_public_meta(document.get("meta") or {})
    return {
        "queued": queued,
        "refreshing": meta.get("refreshing"),
        "has_data": meta.get("has_data"),
        "stale": meta.get("stale"),
        "cached_at": meta.get("cached_at"),
        "last_error": meta.get("last_error"),
    }
