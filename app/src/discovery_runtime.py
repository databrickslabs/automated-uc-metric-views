from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Mapping, Sequence

DEFAULT_ADAPTIVE_TYPES = ("G", "A")


def discovery_config_map(rows: Sequence[Mapping[str, object]] | None) -> dict[str, str]:
    """Normalize discovery_config rows from Lakebase into a string map."""
    cfg: dict[str, str] = {}
    for row in rows or ():
        key = str((row or {}).get("key") or "").strip()
        if not key:
            continue
        cfg[key] = str((row or {}).get("value") or "").strip()
    return cfg


def parse_adaptive_types(
    raw: str | None,
    fallback: Sequence[str] = DEFAULT_ADAPTIVE_TYPES,
) -> tuple[str, ...]:
    fallback_types = tuple(
        sorted({str(part).strip().upper() for part in fallback if str(part).strip()} or set(DEFAULT_ADAPTIVE_TYPES))
    )
    if raw is None:
        return fallback_types
    parts = {part.strip().upper() for part in str(raw).split(",") if part.strip()}
    return tuple(sorted(parts or set(fallback_types)))


def _parse_int(raw: str, *, label: str) -> int:
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid discovery_config value for {label}: {raw!r}") from exc


def _parse_float(raw: str, *, label: str) -> float:
    try:
        return float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid discovery_config value for {label}: {raw!r}") from exc


def default_analysis_date_range(*, days: int = 7) -> tuple[str, str]:
    """Default inclusive calendar range ending today (UTC)."""
    end_day = datetime.now(timezone.utc).date()
    start_day = end_day - timedelta(days=max(1, days))
    return start_day.isoformat(), end_day.isoformat()


def _parse_analysis_date(raw: str, *, label: str) -> date:
    text = (raw or "").strip()
    if not text:
        raise ValueError(f"{label} is required (YYYY-MM-DD)")
    for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Invalid {label}: {raw!r} (use YYYY-MM-DD)")


# Parameters the discovery job passes itself (bundle base parameters, run ids, the pipeline it runs). A scheduled run
# keeps them and takes every other parameter from the stored settings and its pipeline's snapshot.
JOB_WIRED_PARAMS = frozenset(
    {"run_id", "lakebase_endpoint", "lakebase_database", "self_job_id", "job_run_id", "pipeline_id"}
)
# Run parameters that stay deployment-wide: the output and staging locations. A pipeline snapshot never carries them.
GLOBAL_PARAM_PREFIXES = ("output_", "staging_")


def is_pipeline_setting(key: str) -> bool:
    """True for a run parameter a discovery pipeline keeps in its own snapshot."""
    return key not in JOB_WIRED_PARAMS and not key.startswith(GLOBAL_PARAM_PREFIXES)


def rolling_analysis_range(start: str, end: str, *, today: date | None = None) -> tuple[str, str]:
    """The stored analysis window moved to end on ``today`` (UTC), with the same number of days.

    A scheduled run mines recent workload: it keeps the window length an admin set, not its dates. Without two valid
    dates the window is the default week.
    """
    try:
        days = (
            _parse_analysis_date(end, label="analysis_end_date")
            - _parse_analysis_date(start, label="analysis_start_date")
        ).days
    except ValueError:
        days = 7
    end_day = today or datetime.now(timezone.utc).date()
    return (end_day - timedelta(days=max(1, days))).isoformat(), end_day.isoformat()


def scheduled_run_params(
    settings: Mapping[str, str],
    *,
    snapshot: Mapping[str, str] | None = None,
    today: date | None = None,
) -> dict[str, str]:
    """Notebook parameters of a run the job schedule started.

    The app sends the stored settings and the pipeline's snapshot as notebook parameters when it starts a run; the
    schedule sends only the job's base parameters. Every non-empty stored setting (discovery_config) therefore stands
    in for the widget of the same name, except the parameters the job wires (JOB_WIRED_PARAMS). The pipeline's
    snapshot then overrides its own keys, empty values included (a snapshot is complete). The analysis window rolls to
    end today.
    """
    params = {
        key: str(value).strip()
        for key, value in settings.items()
        if key not in JOB_WIRED_PARAMS and str(value or "").strip()
    }
    for key, value in (snapshot or {}).items():
        if is_pipeline_setting(key):
            params[key] = str(value if value is not None else "").strip()
    params["analysis_start_date"], params["analysis_end_date"] = rolling_analysis_range(
        params.get("analysis_start_date", ""), params.get("analysis_end_date", ""), today=today
    )
    return params


def resolve_analysis_time_range(
    *,
    start_date: str,
    end_date: str,
    legacy_window_hours: int | None = None,
) -> tuple[str, str]:
    """
    Return (start_time_str, end_time_str) for system.query.history filters.

    Dates are inclusive: start at 00:00:00, end at 23:59:59 on the given calendar days (UTC).
    """
    start_raw = (start_date or "").strip()
    end_raw = (end_date or "").strip()
    if (not start_raw or not end_raw) and legacy_window_hours is not None and legacy_window_hours > 0:
        end_dt = datetime.now(timezone.utc)
        start_dt = end_dt - timedelta(hours=int(legacy_window_hours))
        return (
            start_dt.strftime("%Y-%m-%d %H:%M:%S"),
            end_dt.strftime("%Y-%m-%d %H:%M:%S"),
        )

    start_day = _parse_analysis_date(start_raw, label="analysis_start_date")
    end_day = _parse_analysis_date(end_raw, label="analysis_end_date")
    if start_day > end_day:
        raise ValueError(
            f"analysis_start_date ({start_day.isoformat()}) must be on or before "
            f"analysis_end_date ({end_day.isoformat()})"
        )
    start_time = datetime.combine(start_day, datetime.min.time(), tzinfo=timezone.utc)
    end_time = datetime.combine(end_day, datetime.max.time().replace(microsecond=0), tzinfo=timezone.utc)
    return (
        start_time.strftime("%Y-%m-%d %H:%M:%S"),
        end_time.strftime("%Y-%m-%d %H:%M:%S"),
    )


RECENCY_AUTO = "auto"
RECENCY_OFF_VALUES = frozenset({"0", "off", "none", "false", "disabled"})
_recency_logger = logging.getLogger("discovery.recency")


def analysis_window_hours(start_date: str, end_date: str) -> float:
    """Length of the analysis window in hours, from the inclusive calendar dates (end - start)."""
    start_day = _parse_analysis_date(start_date, label="analysis_start_date")
    end_day = _parse_analysis_date(end_date, label="analysis_end_date")
    return float(max(0, (end_day - start_day).days) * 24)


def resolve_recency_decay_per_hour(raw: str | None, *, window_hours: float) -> float:
    """Decay rate k (per hour) for the query weight exp(-k * age_hours).

    The half-life is `recency_half_life_hours`:
    - ``auto`` (default): half the analysis window, so the oldest query in the window weighs 0.25 in a
      7-day window (84 h half-life).
    - a positive number: that half-life in hours.
    - ``0`` / ``off``: decay disabled (every query weighs 1).
    An invalid value falls back to ``auto`` with a logged warning.
    """
    text = (raw or "").strip().lower()
    if text in RECENCY_OFF_VALUES:
        return 0.0
    half_life: float | None = None
    if text not in ("", RECENCY_AUTO):
        try:
            half_life = float(text)
        except ValueError:
            _recency_logger.warning("invalid recency_half_life_hours %r; falling back to auto", raw)
            half_life = None
        else:
            if half_life < 0:
                _recency_logger.warning("negative recency_half_life_hours %r; falling back to auto", raw)
                half_life = None
            elif half_life == 0:
                return 0.0
    if half_life is None:
        half_life = window_hours / 2.0 if window_hours > 0 else 0.0
        if half_life <= 0:
            return 0.0
    return math.log(2.0) / half_life


@dataclass(frozen=True)
class DiscoveryFeatureSupportConfig:
    bootstrap_n: int
    stability_weight: float
    adaptive_types: tuple[str, ...]


def resolve_feature_support_config(
    cfg: Mapping[str, str],
    *,
    bootstrap_n: int,
    stability_weight: float,
    adaptive_types: Sequence[str],
) -> DiscoveryFeatureSupportConfig:
    bootstrap_raw = str(cfg.get("feature_support_bootstrap_n") or "").strip()
    if bootstrap_raw:
        bootstrap_n = max(0, _parse_int(bootstrap_raw, label="feature_support_bootstrap_n"))

    stability_raw = str(cfg.get("feature_support_stability_weight") or "").strip()
    if stability_raw:
        stability_weight = _parse_float(
            stability_raw,
            label="feature_support_stability_weight",
        )

    adaptive_raw = str(cfg.get("feature_support_adaptive_types") or "").strip()
    adaptive_types_resolved = parse_adaptive_types(
        adaptive_raw or None,
        fallback=adaptive_types,
    )

    return DiscoveryFeatureSupportConfig(
        bootstrap_n=bootstrap_n,
        stability_weight=stability_weight,
        adaptive_types=adaptive_types_resolved,
    )
