"""Materialization planner: which grains to materialize and when to refresh them.

Pure functions. The route gathers the inputs (member patterns, field map, consumption
profile, source freshness, policy blockers) and gets back a YAML-ready ``materialization``
block plus the rationale that the Generate preview shows.

Grains
  A member pattern asks for a set of dimensions and measures. Its candidate grain is its
  dimensions (plus the filter columns that are metric view dimensions) and its measures.
  A materialization at grain B serves member A when A's dimensions and measures are inside
  B's and every A measure is additive (SUM, COUNT, MIN, MAX), because the rollup of an
  additive aggregate is exact. COUNT(DISTINCT), AVG and anything else need an exact grain
  match. A join that can fan out (one_to_many) forces exact matches for every member.
  Greedy cover picks grains by the weight they serve (frequency x average duration) until
  the coverage target or the materialization cap is reached.
  A composed (ratio) member such as SUM(price) / COUNT(*) contributes its component measures.
  The planner materializes the components, never the ratio itself: the ratio is recomputed
  from the rolled-up components at query time.

Schedule
  Refresh timing comes from source freshness (when the data changes) and consumer timing
  (when it is read). Rules, in order of precedence:
    - unknown_freshness: no usable source history; daily refresh ahead of the first reads.
    - slow_source_daily: every source changes about daily or slower; one daily refresh a
      little after the typical p90 update hour, moved earlier to land before consumers'
      first reads when that still follows the usual update time; periodic daily consumers
      are aligned to run just after the refresh.
    - fast_source_read_peaks: sources change more often than a day; refresh one hour before
      each read peak (CRON hour list), or every N hours when there are too many peaks.
    - fast_source_interval: the same, but as an interval when peaks exceed the refresh cap.
  Expected refreshes per day never exceed ``max_refreshes_per_day``.
"""

from __future__ import annotations

import re
import statistics
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple, cast

from .measure_tokens import parse_composed_feature
from .pattern_merger import _normalize_identifier_token, _normalize_measure_inner, _strip_identifier_quotes

DEFAULT_PLANNER_CONFIG: Dict[str, Any] = {
    # Below this many reads per day a materialization costs more than it saves: skip it.
    "min_reads_per_day_for_materialization": 5.0,
    # Cap on materialized_views per metric view.
    "max_materializations": 3,
    # Share of pattern weight the planned grains must cover before the greedy cover stops.
    "materialization_coverage_target": 0.9,
    # Cap on refreshes per day for CRON schedules and interval schedules.
    "max_refreshes_per_day": 6,
}

ADDITIVE_FUNCS = frozenset({"SUM", "COUNT", "MIN", "MAX"})
_TIMESTAMP_TYPES = frozenset({"TIMESTAMP", "TIMESTAMP_NTZ"})
# A plain column, optionally qualified (orders.o_orderdate). An expression such as date_trunc(...) never matches.
_PLAIN_COLUMN_RE = re.compile(r"^(?:`?[A-Za-z_][A-Za-z0-9_]*`?\.)*`?([A-Za-z_][A-Za-z0-9_]*)`?$")
_WHERE_COLUMN_RE = re.compile(r"^\s*`?([A-Za-z_][A-Za-z0-9_.]*)`?")
_SCHEDULE_EVERY_RE = re.compile(r"^every (\d{1,2}) hours?$")
_SCHEDULE_CRON_RE = re.compile(r"^CRON '([0-9 ,*/?-]+)' AT TIME ZONE 'UTC'$")


def parse_planner_config(raw: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
    """Planner config from discovery_config strings, falling back to the defaults."""
    cfg = dict(DEFAULT_PLANNER_CONFIG)
    for key, default in DEFAULT_PLANNER_CONFIG.items():
        value = (raw or {}).get(key)
        if value is None or str(value).strip() == "":
            continue
        try:
            cfg[key] = type(default)(float(str(value).strip())) if isinstance(default, int) else float(value)
        except (TypeError, ValueError):
            cfg[key] = default
    cfg["max_materializations"] = max(1, int(cfg["max_materializations"]))
    cfg["max_refreshes_per_day"] = max(1, int(cfg["max_refreshes_per_day"]))
    cfg["materialization_coverage_target"] = min(1.0, max(0.0, float(cfg["materialization_coverage_target"])))
    return cfg


def measure_is_additive(measure_key: str) -> bool:
    """True when the measure's rollup is exact: a single SUM, COUNT, MIN or MAX."""
    func = str(measure_key or "").split(",", 1)[0].strip().upper()
    return func in ADDITIVE_FUNCS


def timestamp_dimension_tokens(
    field_map: Mapping[str, Mapping[str, Any]],
    column_types: Mapping[str, Mapping[str, str]],
) -> Set[str]:
    """Dimension tokens that group by a raw TIMESTAMP column (excluded from materializations)."""
    out: Set[str] = set()
    for token, entry in field_map.items():
        if entry.get("kind") != "dimension":
            continue
        match = _PLAIN_COLUMN_RE.match(str(entry.get("expr") or "").strip())
        if not match:
            continue
        column = match.group(1).lower()
        for table_types in column_types.values():
            for col, ctype in table_types.items():
                if str(col).lower() == column and str(ctype or "").upper() in _TIMESTAMP_TYPES:
                    out.add(token)
    return out


def _canon_token(token: str) -> str:
    """Comparison form of a mined token or field map key: quotes and spaces dropped, lower case.

    Measure keys (``FUNC,arg``) are normalized the way the merged group normalizes them; dimension tokens the
    way the group normalizes G:dim tokens. The group keeps quotes out of its tokens, the mined features do not.
    """
    text = str(token or "")
    normalized = _normalize_measure_inner(text) if "," in text else _normalize_identifier_token(text)
    return normalized.lower()


def _field_key(token: str, field_map: Mapping[str, Any]) -> Optional[str]:
    """The field map key a mined token resolves to: exact match first, then one case-insensitive match."""
    if token in field_map:
        return token
    want = _canon_token(token)
    hits = [key for key in field_map if _canon_token(str(key)) == want]
    return hits[0] if len(hits) == 1 else None


def _where_filter_column_names(features: Iterable[str]) -> List[str]:
    """Column names of every ``P:where(...)`` feature (the field map key they must resolve to)."""
    names: List[str] = []
    for feat in features:
        if not feat.startswith("P:where("):
            continue
        match = _WHERE_COLUMN_RE.match(_strip_identifier_quotes(feat[len("P:where(") :].rstrip(")")))
        if match:
            names.append(match.group(1).rsplit(".", 1)[-1])
    return names


def _filter_dimension_tokens(features: Iterable[str], field_map: Mapping[str, Any]) -> Set[str]:
    dims: Set[str] = set()
    for feat in features:
        if not feat.startswith("P:where("):
            continue
        inner = _strip_identifier_quotes(feat[len("P:where(") :].rstrip(")"))
        match = _WHERE_COLUMN_RE.match(inner)
        if not match:
            continue
        column = match.group(1)
        short = column.rsplit(".", 1)[-1]
        for candidate in (column, short):
            key = _field_key(candidate, field_map)
            if key is not None and field_map[key].get("kind") == "dimension":
                dims.add(key)
                break
    return dims


def member_grain(member: Mapping[str, Any], field_map: Mapping[str, Any], excluded_dims: Set[str]) -> Dict[str, Any]:
    """Candidate grain and weight of one member pattern, or the reason it cannot be served.

    Dimensions and measures come out as field map keys (the tokens the field map and ``plan_grains`` index by),
    resolved from the member's features after the group's normalization.
    """
    features = [str(f) for f in (member.get("features") or [])]
    weight = float(member.get("frequency") or 0) * max(float(member.get("avg_duration_sec") or 0.0), 0.001)
    out: Dict[str, Any] = {"pattern_id": member.get("pattern_id"), "weight": weight}

    if any(f.startswith("P:having(") for f in features):
        out["reason"] = "HAVING predicate; metric view rollups cannot serve it"
        return out
    dims = {_normalize_identifier_token(f[len("G:dim(") : -1]) for f in features if f.startswith("G:dim(")}
    measures = set()
    for feat in features:
        if feat.startswith("A:func("):
            measures.add(_normalize_measure_inner(feat[len("A:func(") : -1]))
        elif feat.startswith("C:compose("):
            parsed_composed = parse_composed_feature(feat)
            if parsed_composed:
                measures.update(_normalize_measure_inner(component) for component in parsed_composed[1])
    if not measures:
        out["reason"] = "no aggregate measure"
        return out
    measure_keys = {m: _field_key(m, field_map) for m in measures}
    missing_measures = sorted(
        m for m, key in measure_keys.items() if key is None or field_map[key].get("kind") != "measure"
    )
    if missing_measures:
        out["reason"] = f"measure not in metric view: {missing_measures[0]}"
        return out
    dim_keys = {d: _field_key(d, field_map) for d in dims}
    missing_dims = sorted(d for d, key in dim_keys.items() if key is None or field_map[key].get("kind") != "dimension")
    if missing_dims:
        out["reason"] = f"dimension not in metric view: {missing_dims[0]}"
        return out
    dims = {cast(str, dim_keys[d]) for d in dims}
    blocked = sorted(d for d in dims if d in excluded_dims)
    if blocked:
        out["reason"] = f"raw timestamp dimension excluded from materialization: {blocked[0]}"
        return out

    # A WHERE column must be a grain dimension: a raw timestamp filter is excluded like a raw timestamp
    # grouping, and a filter column that is not a view dimension cannot be served from any grain.
    filter_dims = _filter_dimension_tokens(features, field_map)
    blocked_filters = sorted(d for d in filter_dims if d in excluded_dims)
    if blocked_filters:
        out["reason"] = f"raw timestamp filter excluded from materialization: {blocked_filters[0]}"
        return out
    mapped_short = {d.rsplit(".", 1)[-1] for d in filter_dims}
    unmapped_filters = sorted(c for c in _where_filter_column_names(features) if c not in mapped_short)
    if unmapped_filters:
        out["reason"] = f"filter column not in metric view: {unmapped_filters[0]}"
        return out
    grain_dims = dims | filter_dims
    out["dimensions"] = frozenset(grain_dims)
    out["measures"] = frozenset(key for key in measure_keys.values() if key is not None)
    return out


def _serves(
    grain: Tuple[frozenset, frozenset],
    member: Tuple[frozenset, frozenset],
    exact_only_joins: bool,
) -> bool:
    g_dims, g_measures = grain
    m_dims, m_measures = member
    if not (m_dims <= g_dims and m_measures <= g_measures):
        return False
    if not exact_only_joins and all(measure_is_additive(m) for m in m_measures):
        return True
    return m_dims == g_dims and m_measures == g_measures


def plan_grains(
    members: Sequence[Mapping[str, Any]],
    field_map: Mapping[str, Any],
    excluded_dims: Set[str],
    *,
    exact_only_joins: bool,
    max_materializations: int,
    coverage_target: float,
) -> Dict[str, Any]:
    """Greedy cover of member grains. Returns token-level grains plus uncovered members."""
    grains_of = [member_grain(m, field_map, excluded_dims) for m in members]
    total_weight = sum(g["weight"] for g in grains_of)
    coverable = [g for g in grains_of if "dimensions" in g and g["weight"] > 0]
    uncovered = [
        {"pattern_id": g.get("pattern_id"), "reason": g.get("reason") or "no weight"}
        for g in grains_of
        if "dimensions" not in g or g["weight"] <= 0
    ]

    candidates: List[Tuple[frozenset, frozenset]] = []
    for g in coverable:
        key = (g["dimensions"], g["measures"])
        if key not in candidates:
            candidates.append(key)

    chosen: List[Tuple[frozenset, frozenset]] = []
    covered_ids: Set[int] = set()
    covered_weight = 0.0
    while (
        candidates
        and len(chosen) < max_materializations
        and total_weight > 0
        and covered_weight / total_weight < coverage_target
    ):
        best = None
        best_gain = 0.0
        best_key = None
        for cand in candidates:
            if cand in chosen:
                continue
            gain = sum(
                g["weight"]
                for i, g in enumerate(coverable)
                if i not in covered_ids and _serves(cand, (g["dimensions"], g["measures"]), exact_only_joins)
            )
            # Most weight first; ties go to the narrower grain (fewer dims, then fewer measures).
            ranked = (gain, -len(cand[0]), -len(cand[1]))
            if best_key is None or ranked > best_key:
                best, best_gain, best_key = cand, gain, ranked
        if best is None or best_gain <= 0:
            break
        chosen.append(best)
        for i, g in enumerate(coverable):
            if i not in covered_ids and _serves(best, (g["dimensions"], g["measures"]), exact_only_joins):
                covered_ids.add(i)
                covered_weight += g["weight"]

    uncovered.extend(
        {"pattern_id": g.get("pattern_id"), "reason": "outside the planned grains"}
        for i, g in enumerate(coverable)
        if i not in covered_ids
    )

    grains = []
    for dims, measures in chosen:
        dim_names = sorted(field_map[t]["name"] for t in dims)
        measure_names = sorted(field_map[t]["name"] for t in measures)
        serves = [
            g.get("pattern_id")
            for i, g in enumerate(coverable)
            if i in covered_ids and _serves((dims, measures), (g["dimensions"], g["measures"]), exact_only_joins)
        ]
        grains.append(
            {
                "dimension_tokens": sorted(dims),
                "measure_tokens": sorted(measures),
                "dimensions": dim_names,
                "measures": measure_names,
                "covers_pattern_ids": serves,
            }
        )
    share = (covered_weight / total_weight) if total_weight > 0 else 0.0
    return {
        "grains": grains,
        "covered_weight_share": round(share, 4),
        "total_weight": round(total_weight, 3),
        "uncovered": uncovered,
    }


def read_peak_hours(histogram: Sequence[int]) -> List[int]:
    """Start hour of each run of hours whose reads reach half the busiest hour's count."""
    hist = [int(c or 0) for c in (histogram or [0] * 24)[:24]]
    peak = max(hist) if hist else 0
    if peak <= 0:
        return []
    threshold = 0.5 * peak
    starts: List[int] = []
    run_start: Optional[int] = None
    for hour in range(24):
        active = hist[hour] >= threshold
        if active and run_start is None:
            run_start = hour
        elif not active and run_start is not None:
            starts.append(run_start)
            run_start = None
    if run_start is not None:
        starts.append(run_start)
    return starts


def read_burst_gap_hours(histogram: Sequence[int]) -> int:
    """Median hours between starts of consecutive read bursts (any read counts), 1..24."""
    hist = [int(c or 0) for c in (histogram or [0] * 24)[:24]]
    starts: List[int] = []
    prev_active = False
    for hour, count in enumerate(hist):
        active = count > 0
        if active and not prev_active:
            starts.append(hour)
        prev_active = active
    if len(starts) < 2:
        return 24
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    return max(1, min(24, int(round(statistics.median(gaps)))))


def _hour_to_hhmm(hours: float) -> Tuple[int, int]:
    minutes = int(round(hours * 60)) % (24 * 60)
    return minutes // 60, minutes % 60


def _cron(hour_list: str, minute: int = 0) -> str:
    return f"CRON '0 {minute} {hour_list} * * ?' AT TIME ZONE 'UTC'"


# Plan keys that only admins see. ``eligibility_reason`` is warehouse detail. ``periodic_sources`` holds the job,
# dashboard and notebook ids behind the schedule: the rationale text names only the kind of source.
ADMIN_ONLY_PLAN_KEYS = frozenset({"eligibility_reason", "periodic_sources"})
# Plans stored before the rationale stopped naming sources still carry "<kind> <id> runs daily".
_LEGACY_SOURCE_LINE_RE = re.compile(r"^(job|dashboard|notebook) \S+ runs daily")


def _source_kind_label(src: Mapping[str, Any]) -> str:
    kind = str(src.get("kind") or "").strip().lower()
    return kind if kind in ("job", "dashboard", "notebook") else "source"


def _periodic_source_refs(periodic: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Admin-only references to the daily periodic sources: kind, id and typical update hour."""
    refs: List[Dict[str, Any]] = []
    for src in periodic:
        if not isinstance(src, Mapping) or src.get("typical_hour_utc") is None:
            continue
        if float(src.get("median_interval_sec") or 0) < 86400.0:
            continue
        refs.append(
            {
                "kind": str(src.get("kind") or ""),
                "id": str(src.get("id") or ""),
                "typical_hour_utc": float(src["typical_hour_utc"]),
            }
        )
    return refs


def rationale_without_source_ids(lines: Iterable[Any]) -> List[str]:
    """Rationale lines with no job, dashboard or notebook id. Lines from plans stored before the rationale
    stopped naming sources are reworded to name only the kind of source."""
    return [_LEGACY_SOURCE_LINE_RE.sub(r"a scheduled \1 runs daily", str(line)) for line in lines or []]


def plan_for_non_admin(plan: Any) -> Any:
    """The plan as a non-admin may see it: no eligibility reason and no periodic source ids."""
    if not isinstance(plan, Mapping):
        return plan
    out = {k: v for k, v in plan.items() if k not in ADMIN_ONLY_PLAN_KEYS}
    if isinstance(out.get("rationale"), list):
        out["rationale"] = rationale_without_source_ids(out["rationale"])
    return out


def _known_freshness(freshness: Mapping[str, Mapping[str, Any]]) -> Dict[str, Mapping[str, Any]]:
    return {fqn: f for fqn, f in freshness.items() if f.get("status") in ("ok", "single_update")}


def plan_schedule(
    profile: Mapping[str, Any],
    freshness: Mapping[str, Mapping[str, Any]],
    config: Mapping[str, Any],
) -> Dict[str, Any]:
    """Refresh schedule with rule name, expected refreshes per day and rationale lines."""
    cap = int(config.get("max_refreshes_per_day", DEFAULT_PLANNER_CONFIG["max_refreshes_per_day"]))
    hist = list(profile.get("hour_histogram") or [0] * 24)
    first_read = profile.get("first_read_p10_hour")
    periodic = list(profile.get("periodic_sources") or [])
    rationale: List[str] = []
    known = _known_freshness(freshness)

    if not known:
        hour = ((float(first_read) - 1.0) % 24) if first_read is not None else 2.0
        h, m = _hour_to_hhmm(hour)
        rationale.append(
            "No usable update history for the sources (views or unreadable history), so the "
            "refresh cadence is unknown; refreshing once a day before the first reads."
        )
        return _schedule_result("unknown_freshness", _cron(str(h), m), 1, [h], rationale)

    fast = [
        (fqn, f)
        for fqn, f in known.items()
        if f.get("median_gap_hours") is not None and float(f["median_gap_hours"]) < 24.0
    ]
    if fast:
        rationale.append(
            "Source updates more often than daily ("
            + ", ".join(f"{fqn} every {float(f['median_gap_hours']):.1f} h" for fqn, f in fast[:3])
            + "); refreshing ahead of consumer read peaks."
        )
        peaks = read_peak_hours(hist)
        refresh_hours = sorted({(p - 1) % 24 for p in peaks})
        if refresh_hours and len(refresh_hours) <= cap:
            rationale.append(
                f"Consumer read peaks start at {', '.join(f'{p:02d}:00' for p in sorted(peaks))} UTC; "
                f"refresh one hour before each ({len(refresh_hours)} per day, cap {cap})."
            )
            hour_list = ",".join(str(h) for h in refresh_hours)
            return _schedule_result(
                "fast_source_read_peaks", _cron(hour_list), len(refresh_hours), refresh_hours, rationale
            )
        interval = read_burst_gap_hours(hist)
        rationale.append(
            f"Read peaks ({len(peaks)}) exceed the cap of {cap} refreshes per day; using an interval "
            f"equal to the median gap between read bursts ({interval} h, clamped to 1-24 h)."
        )
        return _schedule_result(
            "fast_source_interval", f"every {interval} hours", max(1, 24 // interval), [], rationale
        )

    # Daily or slower: one refresh after the latest usual update.
    p90s = [float(f["p90_update_hour_utc"]) for f in known.values() if f.get("p90_update_hour_utc") is not None]
    typicals = [
        float(f["typical_update_hour_utc"]) for f in known.values() if f.get("typical_update_hour_utc") is not None
    ]
    update_p90 = max(p90s) if p90s else 0.0
    update_typical = statistics.median(typicals) if typicals else update_p90
    refresh_at = (update_p90 + 0.5) % 24
    rationale.append(
        f"Sources change about daily or slower; usual update finishes by {update_p90:.1f} h UTC (p90), "
        f"so the refresh runs 30 minutes later."
    )

    if first_read is not None and refresh_at > float(first_read):
        target = float(first_read) - 0.5
        if target >= update_typical:
            rationale.append(
                f"Consumers' first reads start around {float(first_read):.1f} h UTC; refresh moved earlier "
                f"to {target:.1f} h so it lands before them."
            )
            refresh_at = target
        else:
            rationale.append(
                f"Consumers' first reads start around {float(first_read):.1f} h UTC, before the usual "
                "update lands; the first read of each day will see the previous refresh."
            )

    for src in periodic:
        if float(src.get("median_interval_sec") or 0) < 86400.0 or src.get("typical_hour_utc") is None:
            continue
        candidate = float(src["typical_hour_utc"]) - 0.5
        if update_typical <= candidate < refresh_at:
            # The rationale names the kind of source only. Its id is in the plan's periodic_sources field.
            rationale.append(
                f"a scheduled {_source_kind_label(src)} runs daily around {float(src['typical_hour_utc']):.1f} h UTC; "
                f"refresh aligned to {candidate:.1f} h before it."
            )
            refresh_at = candidate
            break

    h, m = _hour_to_hhmm(refresh_at)
    return _schedule_result("slow_source_daily", _cron(str(h), m), 1, [h], rationale)


def _schedule_result(rule: str, schedule: str, per_day: int, hours: List[int], rationale: List[str]) -> Dict[str, Any]:
    return {
        "rule": rule,
        "schedule": schedule,
        "expected_refreshes_per_day": int(per_day),
        "refresh_hours_utc": list(hours),
        "rationale": rationale,
    }


def valid_schedule(schedule: str) -> bool:
    """True for ``every N hours`` (1..24) or ``CRON '<quartz>' AT TIME ZONE 'UTC'``."""
    text = str(schedule or "").strip()
    every = _SCHEDULE_EVERY_RE.match(text)
    if every:
        return 1 <= int(every.group(1)) <= 24
    return bool(_SCHEDULE_CRON_RE.match(text))


def plan_materialization(
    *,
    members: Sequence[Mapping[str, Any]],
    field_map: Mapping[str, Any],
    profile: Mapping[str, Any],
    freshness: Mapping[str, Mapping[str, Any]],
    sources: Sequence[str],
    policy_blockers: Mapping[str, str],
    column_types: Optional[Mapping[str, Mapping[str, str]]] = None,
    exact_only_joins: bool = False,
    config: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Full plan: eligibility, grains, schedule, and the materialization block for the YAML."""
    cfg = dict(DEFAULT_PLANNER_CONFIG)
    cfg.update(config or {})
    reads_per_day = float(profile.get("reads_per_day") or 0.0)
    plan: Dict[str, Any] = {
        "eligible": False,
        "eligibility_reason": None,
        "reads_per_day": round(reads_per_day, 3),
        "grains": [],
        "uncovered": [],
        "covered_weight_share": 0.0,
        "schedule": None,
        "schedule_rule": None,
        "expected_refreshes_per_day": 0,
        "rationale": [],
        "freshness": {fqn: dict(f) for fqn, f in freshness.items()},
        "config": {k: cfg[k] for k in DEFAULT_PLANNER_CONFIG},
        "materialization": None,
    }

    if any(str(s).lower().startswith("system.") for s in sources):
        plan["eligibility_reason"] = "system table source: rows are filtered per invoker and cannot be materialized"
        return plan
    if policy_blockers:
        fqn, kind = sorted(policy_blockers.items())[0]
        plan["eligibility_reason"] = f"{kind.replace('_', ' ')} on {fqn}: materialization is not allowed"
        return plan
    min_reads = float(cfg["min_reads_per_day_for_materialization"])
    if reads_per_day < min_reads:
        plan["eligibility_reason"] = (
            f"low read volume: {reads_per_day:.2f} reads/day is below the {min_reads:g} reads/day threshold"
        )
        return plan

    excluded = timestamp_dimension_tokens(field_map, column_types or {})
    grain_plan = plan_grains(
        members,
        field_map,
        excluded,
        exact_only_joins=exact_only_joins,
        max_materializations=int(cfg["max_materializations"]),
        coverage_target=float(cfg["materialization_coverage_target"]),
    )
    plan["uncovered"] = grain_plan["uncovered"]
    plan["covered_weight_share"] = grain_plan["covered_weight_share"]
    if not grain_plan["grains"]:
        plan["eligibility_reason"] = "no coverable grains: no member pattern maps onto metric view fields"
        return plan

    schedule = plan_schedule(profile, freshness, cfg)
    views = []
    for idx, grain in enumerate(grain_plan["grains"], start=1):
        view: Dict[str, Any] = {"name": f"grain_{idx}", "type": "aggregated"}
        if grain["dimensions"]:
            view["dimensions"] = grain["dimensions"]
        view["measures"] = grain["measures"]
        view["cluster_by"] = {"auto": True}
        views.append(view)

    plan.update(
        {
            "eligible": True,
            "grains": grain_plan["grains"],
            "schedule": schedule["schedule"],
            "schedule_rule": schedule["rule"],
            "expected_refreshes_per_day": schedule["expected_refreshes_per_day"],
            "refresh_hours_utc": schedule["refresh_hours_utc"],
            "rationale": schedule["rationale"],
            # Admin-only: the ids the schedule was aligned to. Non-admin responses drop this key.
            "periodic_sources": _periodic_source_refs(profile.get("periodic_sources") or []),
            "materialization": {
                "schedule": schedule["schedule"],
                "mode": "relaxed",
                "materialized_views": views,
            },
        }
    )
    return plan


def expected_refreshes_per_day(schedule: str) -> int:
    """Refreshes per day implied by a schedule string (CRON hour list, or every N hours)."""
    text = str(schedule or "").strip()
    every = _SCHEDULE_EVERY_RE.match(text)
    if every:
        return max(1, 24 // max(1, int(every.group(1))))
    cron = _SCHEDULE_CRON_RE.match(text)
    if cron:
        fields = cron.group(1).split()
        if len(fields) >= 3:
            hours = fields[2]
            if hours == "*":
                return 24
            return max(1, len([h for h in hours.split(",") if h.strip()]))
    return 1
