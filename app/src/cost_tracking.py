"""Shared helpers for spend tracking and attribution."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping, Optional

CATEGORY_FIND_OPPORTUNITIES = "find_opportunities"
CATEGORY_BUILD_VIEWS = "build_views"
CATEGORY_KEEP_VIEWS_CURRENT = "keep_views_current"


def _obj_get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def extract_llm_usage(response_payload: Any) -> dict[str, Any]:
    """Best-effort extraction of token usage from serving/gateway responses."""
    usage = _obj_get(response_payload, "usage")
    if usage is None and isinstance(response_payload, Mapping):
        usage = response_payload.get("usage")

    prompt_tokens = int(_obj_get(usage, "prompt_tokens", 0) or 0)
    completion_tokens = int(_obj_get(usage, "completion_tokens", 0) or 0)
    total_tokens = int(
        _obj_get(usage, "total_tokens", prompt_tokens + completion_tokens) or (prompt_tokens + completion_tokens)
    )
    return {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": total_tokens,
    }


def coerce_datetime(value: Any) -> Optional[datetime]:
    """Parse timestamps returned by DBSQL / psycopg2 into datetimes."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def overlap_seconds(
    event_start: Any,
    event_end: Any,
    usage_start: Any,
    usage_end: Any,
) -> float:
    """Return overlapping seconds between two time windows."""
    event_start_dt = coerce_datetime(event_start)
    event_end_dt = coerce_datetime(event_end)
    usage_start_dt = coerce_datetime(usage_start)
    usage_end_dt = coerce_datetime(usage_end)
    if not event_start_dt or not event_end_dt or not usage_start_dt or not usage_end_dt:
        return 0.0
    start = max(event_start_dt, usage_start_dt)
    end = min(event_end_dt, usage_end_dt)
    if end <= start:
        return 0.0
    return max((end - start).total_seconds(), 0.0)


def overlap_ratio(
    event_start: Any,
    event_end: Any,
    usage_start: Any,
    usage_end: Any,
) -> float:
    """Return the fraction of a billing window that overlaps an event window."""
    usage_start_dt = coerce_datetime(usage_start)
    usage_end_dt = coerce_datetime(usage_end)
    if not usage_start_dt or not usage_end_dt:
        return 0.0
    usage_seconds = max((usage_end_dt - usage_start_dt).total_seconds(), 0.0)
    if usage_seconds <= 0:
        return 0.0
    return overlap_seconds(event_start, event_end, usage_start_dt, usage_end_dt) / usage_seconds
