"""Shared cache-backed stale-while-revalidate helpers for expensive API payloads."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Callable

from fastapi import BackgroundTasks

from .db import execute, fetch_one, insert_with_generated_id

logger = logging.getLogger(__name__)

S = "automated_uc_metric_views"

STATUS_IDLE = "IDLE"
STATUS_RUNNING = "RUNNING"
STATUS_FAILED = "FAILED"

PayloadFactory = Callable[[int], dict[str, Any]]
PayloadBuilder = Callable[[int], dict[str, Any]]


def cache_stale_after_seconds() -> int:
    raw = (os.getenv("AUMV_CACHE_STALE_SECONDS") or "").strip()
    try:
        return max(60, int(raw or "900"))
    except ValueError:
        return 900


def running_refresh_timeout_seconds() -> int:
    raw = (os.getenv("AUMV_CACHE_RUNNING_TIMEOUT_SECONDS") or "").strip()
    try:
        return max(300, int(raw or "3600"))
    except ValueError:
        return 3600


def _normalize_status(value: Any) -> str:
    text = str(value or STATUS_IDLE).strip().upper()
    if text in {STATUS_IDLE, STATUS_RUNNING, STATUS_FAILED}:
        return text
    return STATUS_IDLE


def _coerce_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _serialize_timestamp(value: Any) -> str | None:
    return str(value) if value is not None else None


def _decode_payload(raw: Any) -> dict[str, Any] | None:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            loaded = json.loads(raw or "{}")
        except ValueError:
            return None
        return loaded if isinstance(loaded, dict) else None
    return None


def _merge_payload(default_payload: dict[str, Any], payload: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(payload, dict):
        return default_payload
    merged = dict(default_payload)
    for key, value in payload.items():
        default_value = merged.get(key)
        if isinstance(default_value, dict) and isinstance(value, dict):
            merged[key] = {**default_value, **value}
        else:
            merged[key] = value
    return merged


def load_cached_document(
    cache_key: str,
    period_days: int,
    *,
    default_payload_factory: PayloadFactory,
    stale_after_seconds: int | None = None,
) -> dict[str, Any]:
    row = fetch_one(
        f"SELECT cache_key, period_days, payload, refreshed_at, refresh_status, "
        f"refresh_started_at, refresh_finished_at, refresh_error "
        f"FROM {S}.cost_overview_cache "
        f"WHERE cache_key = %s AND period_days = %s "
        f"ORDER BY refreshed_at DESC NULLS LAST LIMIT 1",
        (cache_key, period_days),
    )
    stale_after = stale_after_seconds or cache_stale_after_seconds()
    base_payload = default_payload_factory(period_days)
    payload = _merge_payload(base_payload, _decode_payload(row.get("payload")) if row else None)
    cached_at = _serialize_timestamp(row.get("refreshed_at")) if row else None
    if isinstance(payload.get("summary"), dict):
        payload["summary"] = dict(payload["summary"])
        payload["summary"]["cached_at"] = cached_at

    refreshed_at = _coerce_datetime(row.get("refreshed_at")) if row else None
    age_sec: float | None = None
    if refreshed_at is not None:
        age_sec = max(0.0, (datetime.now(timezone.utc) - refreshed_at).total_seconds())

    meta = {
        "cache_key": cache_key,
        "period_days": period_days,
        "has_data": cached_at is not None,
        "refresh_status": _normalize_status(row.get("refresh_status")) if row else STATUS_IDLE,
        "refreshing": _normalize_status(row.get("refresh_status")) == STATUS_RUNNING if row else False,
        "stale": cached_at is None or age_sec is None or age_sec >= stale_after,
        "cached_at": cached_at,
        "last_error": str(row.get("refresh_error") or "").strip() or None if row else None,
        "refresh_started_at": _serialize_timestamp(row.get("refresh_started_at")) if row else None,
        "refresh_finished_at": _serialize_timestamp(row.get("refresh_finished_at")) if row else None,
    }
    return {"payload": payload, "meta": meta}


def should_refresh_document(document: dict[str, Any], *, force: bool = False) -> bool:
    meta = document.get("meta") or {}
    if meta.get("refreshing"):
        return False
    if force:
        return True
    if not meta.get("has_data"):
        return True
    return bool(meta.get("stale"))


def caller_may_enqueue_refresh(document: dict[str, Any], *, is_admin: bool) -> bool:
    """Non-admins can start a rebuild at most once per cache TTL.

    A rebuild that started less than ``cache_stale_after_seconds`` ago blocks further enqueues from
    non-admins, including after a failure. Admins are not throttled here.
    """
    if is_admin:
        return True
    meta = document.get("meta") or {}
    started = _coerce_datetime(meta.get("refresh_started_at"))
    if started is None:
        return True
    return (datetime.now(timezone.utc) - started).total_seconds() >= cache_stale_after_seconds()


def _ensure_cache_row(
    cache_key: str,
    period_days: int,
    *,
    default_payload_factory: PayloadFactory,
) -> None:
    insert_with_generated_id(
        f"{S}.cost_overview_cache",
        f"INSERT INTO {S}.cost_overview_cache ("
        f"    id, cache_key, period_days, payload, refresh_status, "
        f"    refresh_started_at, refresh_finished_at, refresh_error"
        f") VALUES (%s, %s, %s, %s::jsonb, %s, NULL, NULL, NULL) "
        f"ON CONFLICT (cache_key, period_days) DO NOTHING",
        (
            cache_key,
            period_days,
            json.dumps(default_payload_factory(period_days)),
            STATUS_IDLE,
        ),
    )


def claim_refresh_slot(
    cache_key: str,
    period_days: int,
    *,
    default_payload_factory: PayloadFactory,
) -> bool:
    _ensure_cache_row(
        cache_key,
        period_days,
        default_payload_factory=default_payload_factory,
    )
    claimed = fetch_one(
        f"""
        WITH claimed AS (
            UPDATE {S}.cost_overview_cache
            SET refresh_status = %s,
                refresh_started_at = NOW(),
                refresh_finished_at = NULL,
                refresh_error = NULL
            WHERE cache_key = %s
              AND period_days = %s
              AND (
                  COALESCE(refresh_status, %s) <> %s
                  OR refresh_started_at IS NULL
                  OR refresh_started_at < NOW() - (%s * INTERVAL '1 second')
              )
            RETURNING cache_key
        )
        SELECT cache_key FROM claimed
        """,
        (
            STATUS_RUNNING,
            cache_key,
            period_days,
            STATUS_IDLE,
            STATUS_RUNNING,
            running_refresh_timeout_seconds(),
        ),
    )
    return claimed is not None


def store_refreshed_document(cache_key: str, period_days: int, payload: dict[str, Any]) -> None:
    insert_with_generated_id(
        f"{S}.cost_overview_cache",
        f"INSERT INTO {S}.cost_overview_cache ("
        f"    id, cache_key, period_days, payload, refreshed_at, refresh_status, "
        f"    refresh_started_at, refresh_finished_at, refresh_error"
        f") VALUES (%s, %s, %s, %s::jsonb, NOW(), %s, NULL, NOW(), NULL) "
        f"ON CONFLICT (cache_key, period_days) DO UPDATE "
        f"SET payload = EXCLUDED.payload, "
        f"    refreshed_at = NOW(), "
        f"    refresh_status = EXCLUDED.refresh_status, "
        f"    refresh_finished_at = NOW(), "
        f"    refresh_error = NULL",
        (
            cache_key,
            period_days,
            json.dumps(payload),
            STATUS_IDLE,
        ),
    )


def mark_cached_document_stale(cache_key: str, period_days: int) -> None:
    """Make the next read of a cached document rebuild it (used after an upstream job finishes).

    The timestamp moves one day back, not to the epoch, so the UI keeps a plausible
    "last refreshed" value while the background rebuild runs.
    """
    execute(
        f"UPDATE {S}.cost_overview_cache SET refreshed_at = NOW() - INTERVAL '1 day' "
        f"WHERE cache_key = %s AND period_days = %s AND refresh_status <> %s",
        (cache_key, period_days, STATUS_RUNNING),
    )


def mark_refresh_failed(cache_key: str, period_days: int, error: Any) -> None:
    execute(
        f"UPDATE {S}.cost_overview_cache "
        f"SET refresh_status = %s, refresh_finished_at = NOW(), refresh_error = %s "
        f"WHERE cache_key = %s AND period_days = %s",
        (STATUS_FAILED, str(error)[:4000], cache_key, period_days),
    )


def _run_refresh_job(
    *,
    cache_key: str,
    period_days: int,
    build_payload: PayloadBuilder,
) -> None:
    try:
        payload = build_payload(period_days)
        if not isinstance(payload, dict):
            raise TypeError(f"{cache_key} refresh returned {type(payload).__name__}, expected dict")
        store_refreshed_document(cache_key, period_days, payload)
        logger.info("Completed cached refresh for %s (%s days)", cache_key, period_days)
    except Exception as exc:
        logger.exception("Cached refresh failed for %s (%s days)", cache_key, period_days)
        mark_refresh_failed(cache_key, period_days, exc)


def queue_cached_refresh(
    background_tasks: BackgroundTasks | None,
    *,
    cache_key: str,
    period_days: int,
    default_payload_factory: PayloadFactory,
    build_payload: PayloadBuilder,
) -> bool:
    if background_tasks is None:
        return False
    if not claim_refresh_slot(
        cache_key,
        period_days,
        default_payload_factory=default_payload_factory,
    ):
        return False
    try:
        background_tasks.add_task(
            _run_refresh_job,
            cache_key=cache_key,
            period_days=period_days,
            build_payload=build_payload,
        )
    except Exception as exc:
        mark_refresh_failed(cache_key, period_days, exc)
        raise
    return True
