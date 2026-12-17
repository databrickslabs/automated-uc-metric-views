"""Consumption profile per mined pattern: when and by whom a query shape is read.

Input events come from ``system.query.history`` joined to the mined fingerprints. Each event
is a mapping with ``end_time`` (datetime or ISO string, UTC), ``executed_by`` and
``query_source`` (the struct from the history table, or None). The profile is what the
schedule planner reads: a 24-bin UTC hour histogram, read volume, periodic consumers with
their median inter-arrival, and when the first read of each day usually happens.

Everything here is pure Python so it can be unit-tested without a warehouse.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import statistics
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple, Union

PERIODIC_MIN_EVENTS = 3
PERIODIC_MAX_RELATIVE_SPREAD = 0.25
MAX_PERIODIC_SOURCES = 10
MAX_CONSUMER_HASHES = 500

# Order matters: a job run is more specific than the dashboard or notebook it may call.
_SOURCE_KEYS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("job", ("job_info", "job_id")),
    ("dashboard", ("dashboard_id",)),
    ("legacy_dashboard", ("legacy_dashboard_id",)),
    ("genie_space", ("genie_space_id",)),
    ("alert", ("alert_id",)),
    ("sql_query", ("sql_query_id",)),
    ("notebook", ("notebook_id",)),
)


def _get_path(obj: Any, path: Tuple[str, ...]) -> Any:
    cur = obj
    for key in path:
        if isinstance(cur, Mapping):
            cur = cur.get(key)
        else:
            # Spark rows expose struct fields as attributes.
            cur = getattr(cur, key, None)
        if cur is None:
            return None
    return cur


def source_from_query_source(query_source: Any) -> Optional[Tuple[str, str]]:
    """(kind, id) of the Databricks entity that issued a statement, or None when unknown."""
    if query_source is None:
        return None
    for kind, path in _SOURCE_KEYS:
        value = _get_path(query_source, path)
        if value is not None and str(value).strip():
            return kind, str(value).strip()
    return None


def as_utc(value: Any) -> Optional[datetime]:
    """Naive or aware datetime (or ISO string) as a naive UTC datetime; None when unparseable."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip().replace("Z", "+00:00")
        if not text:
            return None
        try:
            value = datetime.fromisoformat(text)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _percentile(values: List[float], q: float) -> Optional[float]:
    """Linear-interpolated percentile (q in 0..1); None for an empty list."""
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(ordered) - 1)
    frac = pos - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * frac


CONSUMER_KEY_BYTES = 32


def new_consumer_hash_key() -> str:
    """Random per-deployment key for consumer hashes. The discovery job creates it once and keeps it in
    discovery_config under a key that the app never returns to users."""
    return secrets.token_hex(CONSUMER_KEY_BYTES)


def consumer_hash(executed_by: Any, key: Union[str, bytes]) -> str:
    """Keyed pseudonym of a consumer: HMAC-SHA256 under the deployment key, 16 hex characters.

    This is pseudonymous, not anonymous. Anyone holding the key can confirm whether a given user name
    produced a hash, so the key stays out of user-visible state. The hash lets one deployment count
    distinct consumers across patterns and runs without storing user names.
    """
    key_bytes = key.encode("utf-8") if isinstance(key, str) else bytes(key)
    if not key_bytes:
        raise ValueError("consumer hash key is required")
    text = str(executed_by or "unknown").strip().lower()
    return hmac.new(key_bytes, text.encode("utf-8"), hashlib.sha256).hexdigest()[:16]


def build_consumption_profile(
    events: Iterable[Mapping[str, Any]],
    window_days: float,
    *,
    consumer_key: Union[str, bytes],
) -> Dict[str, Any]:
    """Profile of one query pattern from its read events in the analysis window."""
    window_days = max(float(window_days or 0.0), 1.0)
    hour_hist = [0] * 24
    consumers: set = set()
    by_day: Dict[Any, List[float]] = {}
    by_source: Dict[Tuple[str, str], List[Tuple[datetime, float]]] = {}
    reads = 0

    for event in events:
        ts = as_utc(event.get("end_time"))
        if ts is None:
            continue
        reads += 1
        hour_hist[ts.hour] += 1
        consumers.add(consumer_hash(event.get("executed_by"), consumer_key))
        fractional_hour = ts.hour + ts.minute / 60.0 + ts.second / 3600.0
        day = ts.date()
        by_day.setdefault(day, []).append(fractional_hour)
        source = source_from_query_source(event.get("query_source"))
        if source is not None:
            by_source.setdefault(source, []).append((ts, fractional_hour))

    first_reads = [min(hours) for hours in by_day.values()]
    first_read_p10 = _percentile(first_reads, 0.10)

    return {
        "window_days": round(window_days, 2),
        "reads": reads,
        "reads_per_day": round(reads / window_days, 4),
        "active_days": len(by_day),
        "hour_histogram": hour_hist,
        "distinct_consumers": len(consumers),
        "consumer_hashes": sorted(consumers)[:MAX_CONSUMER_HASHES],
        "consumer_hashes_truncated": len(consumers) > MAX_CONSUMER_HASHES,
        "first_read_p10_hour": None if first_read_p10 is None else round(first_read_p10, 3),
        "periodic_sources": _periodic_sources(by_source),
    }


def _periodic_sources(by_source: Mapping[Tuple[str, str], List[Tuple[datetime, float]]]) -> List[Dict[str, Any]]:
    periodic: List[Dict[str, Any]] = []
    for (kind, source_id), points in by_source.items():
        if len(points) < PERIODIC_MIN_EVENTS:
            continue
        ordered = sorted(points, key=lambda p: p[0])
        gaps = [(later[0] - earlier[0]).total_seconds() for earlier, later in zip(ordered, ordered[1:])]
        gaps = [g for g in gaps if g > 0]
        if len(gaps) < PERIODIC_MIN_EVENTS - 1:
            continue
        median_gap = statistics.median(gaps)
        if median_gap <= 0:
            continue
        mad = statistics.median(abs(g - median_gap) for g in gaps)
        if mad / median_gap > PERIODIC_MAX_RELATIVE_SPREAD:
            continue
        hours = [p[1] for p in ordered]
        periodic.append(
            {
                "kind": kind,
                "id": source_id,
                "reads": len(points),
                "median_interval_sec": round(median_gap, 1),
                "typical_hour_utc": round(statistics.median(hours), 3),
            }
        )
    periodic.sort(key=lambda s: (-s["reads"], s["kind"], s["id"]))
    return periodic[:MAX_PERIODIC_SOURCES]


def rollup_consumption_profiles(
    profiles: Iterable[Mapping[str, Any]],
    window_days: float,
) -> Dict[str, Any]:
    """Combine member-pattern profiles into one profile for a metric view group.

    Histograms and read counts add up. Distinct consumers are an exact union of the hashes
    kept per member (capped at MAX_CONSUMER_HASHES; ``consumer_hashes_truncated`` flags a
    capped union). ``first_read_p10_hour`` is the median of the member values, an
    approximation, because per-day first reads are not kept across members.
    """
    hour_hist = [0] * 24
    consumers: set = set()
    truncated = False
    reads = 0
    active_days = 0
    p10s: List[Tuple[float, int]] = []
    periodic: List[Dict[str, Any]] = []
    for profile in profiles:
        hist = profile.get("hour_histogram") or [0] * 24
        for i, count in enumerate(hist[:24]):
            hour_hist[i] += int(count or 0)
        member_reads = int(profile.get("reads") or 0)
        reads += member_reads
        active_days = max(active_days, int(profile.get("active_days") or 0))
        consumers.update(profile.get("consumer_hashes") or [])
        truncated = truncated or bool(profile.get("consumer_hashes_truncated"))
        if profile.get("first_read_p10_hour") is not None:
            p10s.append((float(profile["first_read_p10_hour"]), member_reads))
        periodic.extend(profile.get("periodic_sources") or [])

    window_days = max(float(window_days or 0.0), 1.0)
    p10 = statistics.median([v for v, _ in p10s]) if p10s else None
    periodic.sort(key=lambda s: (-int(s.get("reads") or 0), str(s.get("kind")), str(s.get("id"))))
    return {
        "window_days": round(window_days, 2),
        "reads": reads,
        "reads_per_day": round(reads / window_days, 4),
        "active_days": active_days,
        "hour_histogram": hour_hist,
        "distinct_consumers": len(consumers),
        "consumer_hashes": sorted(consumers)[:MAX_CONSUMER_HASHES],
        "consumer_hashes_truncated": truncated or len(consumers) > MAX_CONSUMER_HASHES,
        "first_read_p10_hour": None if p10 is None else round(p10, 3),
        "periodic_sources": periodic[:MAX_PERIODIC_SOURCES],
    }


def profile_for_non_admin(profile: Any) -> Optional[Dict[str, Any]]:
    """The profile as a non-admin may see it: no consumer pseudonyms, and no job, dashboard or notebook ids
    of periodic sources. Read counts, the hour histogram and the periodic cadence (kind, interval, hour) stay."""
    if isinstance(profile, str):
        try:
            profile = json.loads(profile) if profile.strip() else None
        except ValueError:
            return None
    if not isinstance(profile, Mapping):
        return None
    out = {k: v for k, v in profile.items() if k != "consumer_hashes"}
    out["periodic_sources"] = [
        {k: v for k, v in source.items() if k != "id"}
        for source in (profile.get("periodic_sources") or [])
        if isinstance(source, Mapping)
    ]
    return out
