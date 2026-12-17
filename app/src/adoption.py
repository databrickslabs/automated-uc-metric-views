"""Adoption monitoring for finalized metric views.

Shared by the adoption job (app/notebooks/refresh_mv_adoption.py) and the discovery job's
hand-off. The module has three layers:

- SQL builders: text for ``system.access.table_lineage`` and ``system.query.history``. Every
  identifier is validated and every literal is escaped. The builders take the exclusions
  (app service principal, job identities, statement ids the app issued) as arguments.
- Row processors: pure functions over rows (dicts) returned by those queries. They compute
  daily rollups, consumer attribution, migration classification, usage state, schedule drift
  and materialization health. No Spark or warehouse import here, so everything is unit tested.
- A duck-typed statement adapter (``SparkStatementAdapter``) that gives the validation
  comparator the ``execute`` / ``get_table_version`` surface it expects.

Metric definitions (also documented in the README):
- reads: statements that read a finalized metric view (lineage ``source_type = METRIC_VIEW``,
  ``direct_access = true``). Latency percentiles use FINISHED statements only.
- migration rate: ``mv_reads / (mv_reads + coverable_legacy)`` over the same window, where a
  legacy statement is a direct read of one of the view's source tables that the view covers
  (``is_covered_by``) and whose text is visible.
- usage state: see ``usage_state_for``.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from sqlglot import exp, parse, parse_one

from .ast_parser import parse_query
from .consumption_profile import _percentile, as_utc, source_from_query_source
from .ddl_guard import quote_fqn
from .discovery_filters import with_probe_marker
from .failure_reasons import failure_reason
from .materialization_planner import parse_planner_config, plan_schedule
from .measure_tokens import MeasureTokenKeyMissing
from .mv_query_rewriter import ORIGINAL_FAN_OUT, REWRITTEN, rewrite_example
from .pattern_merger import _parse_features, is_covered_by
from .spjg_extractor import extract_spjg
from .sql_masking import mask_sql
from .validation_engine import ERROR, MATCH, MISMATCH, parse_refresh_information, served_by_from_plan

WINDOW_DAYS = 30
RECENT_DAYS = 7
REVALIDATE_EVERY_DAYS = 7
# Distinct legacy statement texts kept per source table (and per view). A view whose texts exceed this has
# migration status "partial" and no rate: the rate would otherwise be computed from the most frequent texts only.
MAX_LEGACY_DISTINCT_TEXTS = 5000
MAX_STATEMENT_CHARS = 20000
MAX_REVIEW_SQL_CHARS = 1000
TOP_LEGACY = 5
SAMPLE_PLANS = 5
REDACTED = "<REDACTED>"

# The cached Impact document the app serves (app/backend/routes/impact.py mirrors these two values).
# A finished adoption refresh marks it stale so the next read rebuilds it. CACHE_RUNNING_STATUS is
# cache_refresh.STATUS_RUNNING: a document being rebuilt is left alone.
IMPACT_CACHE_KEY = "mv_impact"

# discovery_config stamp the adoption job writes at the end of every successful run (zero reads included). The
# status endpoint shows it as last_refreshed_at; MAX(mv_usage_daily.refreshed_at) is only the fallback.
ADOPTION_LAST_COMPLETED_KEY = "adoption_last_completed_at"
IMPACT_PERIOD_DAYS = 30
CACHE_RUNNING_STATUS = "RUNNING"

USAGE_ACTIVE = "ACTIVE"
USAGE_NEW = "NEW"
USAGE_AT_RISK = "AT_RISK_UNUSED"
USAGE_UNUSED = "UNUSED"
USAGE_REGRESSED = "REGRESSED"
USAGE_UNKNOWN = "UNKNOWN"
USAGE_STATES = (USAGE_ACTIVE, USAGE_NEW, USAGE_AT_RISK, USAGE_UNUSED, USAGE_REGRESSED, USAGE_UNKNOWN)

EVIDENCE_LINEAGE = "system.access.table_lineage"
EVIDENCE_FALLBACK = "query_history_fallback"

CONSUMER_KINDS = ("job", "dashboard", "notebook", "sql_query", "genie_space", "alert", "pipeline", "other")
_KIND_ALIASES = {"legacy_dashboard": "dashboard"}

_FQN_RE = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")
_EVERY_RE = re.compile(r"every\s+(\d{1,2})\s+hours?", re.IGNORECASE)
_CRON_RE = re.compile(r"CRON\s+'([^']+)'", re.IGNORECASE)
_PIPELINE_ID_RES = (
    re.compile(r"pipelines?/([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"),
    re.compile(r"pipelineId\W{1,6}([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"),
)


# ---------------------------------------------------------------------------
# SQL builders
# ---------------------------------------------------------------------------


def validated_fqn(fqn: str) -> str:
    """catalog.schema.name with letters, digits and underscores only (else ValueError)."""
    text = str(fqn or "").strip()
    if not _FQN_RE.match(text):
        raise ValueError(f"Invalid three-part name: {fqn!r}")
    return text


def sql_string(value: Any) -> str:
    """Single-quoted SQL string literal with quotes doubled."""
    return "'" + str(value if value is not None else "").replace("\\", "\\\\").replace("'", "''") + "'"


def _in_list(values: Iterable[Any]) -> str:
    return ", ".join(sql_string(v) for v in values)


def _principal_filter(column_expr: str, excluded_principals: Sequence[str]) -> str:
    principals = sorted({str(p).strip().lower() for p in excluded_principals if str(p or "").strip()})
    if not principals:
        return ""
    return f"AND LOWER(COALESCE({column_expr}, '')) NOT IN ({_in_list(principals)})"


_UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_JOB_ID_RE = re.compile(r"[0-9]+")


def is_service_principal_identity(identity: Any) -> bool:
    """True when a current_user() value names a service principal: an application id (UUID) or any value
    without an '@'. A human user is an email address. Only service principals are excluded by identity;
    a human deployer is excluded by job id, not by name."""
    text = str(identity or "").strip()
    return bool(text) and (_UUID_RE.fullmatch(text) is not None or "@" not in text)


def _job_filter(column_expr: str, job_ids: Sequence[str]) -> str:
    """Exclude statements issued by the given jobs (query_source.job_info.job_id). NULL-safe: a statement
    with no job info is kept. Ids must be digits; anything else is refused."""
    ids = sorted({str(j).strip() for j in job_ids if str(j or "").strip()})
    if not ids:
        return ""
    bad = [j for j in ids if _JOB_ID_RE.fullmatch(j) is None]
    if bad:
        raise ValueError(f"Job ids must be digits: {bad[0]!r}")
    return f"AND COALESCE(CAST({column_expr} AS STRING), '') NOT IN ({_in_list(ids)})"


def _not_pipeline_filter(column_expr: str) -> str:
    """Lineage reads made by a pipeline (materialization refreshes) are not consumer or legacy reads."""
    return f"AND UPPER(COALESCE({column_expr}, '')) NOT LIKE '%PIPELINE%'"


_VIEW_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


def _statement_filter(column_expr: str, statement_ids: Sequence[str], *, view: Optional[str] = None) -> str:
    """Exclude statement ids. ``view`` names a temp view with one ``statement_id`` column, which scales to
    any number of ids (a correlated NOT EXISTS). Without it, the ids are an inline NOT IN list."""
    if view:
        if not _VIEW_NAME_RE.match(view):
            raise ValueError(f"Invalid temp view name: {view!r}")
        return f"AND NOT EXISTS (SELECT 1 FROM {view} AS excluded WHERE excluded.statement_id = {column_expr})"
    ids = sorted({str(s).strip() for s in statement_ids if str(s or "").strip()})
    if not ids:
        return ""
    return f"AND {column_expr} NOT IN ({_in_list(ids)})"


def build_mv_reads_sql(
    mv_fqns: Sequence[str],
    *,
    window_days: int = WINDOW_DAYS,
    excluded_principals: Sequence[str] = (),
    excluded_job_ids: Sequence[str] = (),
    excluded_statement_ids: Sequence[str] = (),
    excluded_statement_view: Optional[str] = None,
) -> str:
    """Reads of finalized metric views from lineage, joined to query history for latency and identity.

    Lineage latency can be minutes to hours; the window is in days. Rows are one per
    (view, statement). Principals are compared case-insensitively.
    """
    fqns = sorted({validated_fqn(f) for f in mv_fqns})
    if not fqns:
        raise ValueError("at least one metric view name is required")
    window = max(1, int(window_days))
    return f"""
SELECT
  l.source_table_full_name AS mv_name,
  l.statement_id AS statement_id,
  l.event_time AS read_time,
  l.entity_type AS entity_type,
  to_json(l.entity_metadata) AS entity_metadata_json,
  q.executed_by AS executed_by,
  q.total_duration_ms AS total_duration_ms,
  q.execution_status AS execution_status,
  to_json(q.query_source) AS query_source_json
FROM system.access.table_lineage l
LEFT JOIN system.query.history q
  ON q.statement_id = l.statement_id
  AND q.start_time >= current_timestamp() - INTERVAL {window + 1} DAYS
WHERE l.source_type = 'METRIC_VIEW'
  AND l.direct_access = true
  AND l.target_table_full_name IS NULL
  AND l.source_table_full_name IN ({_in_list(fqns)})
  AND l.event_date >= date_sub(current_date(), {window})
  AND l.statement_id IS NOT NULL
  {_not_pipeline_filter("l.entity_type")}
  {_principal_filter("COALESCE(q.executed_by, l.created_by)", excluded_principals)}
  {_job_filter("q.query_source.job_info.job_id", excluded_job_ids)}
  {_statement_filter("l.statement_id", excluded_statement_ids, view=excluded_statement_view)}
""".strip()


def build_mv_reads_fallback_sql(
    mv_fqn: str,
    *,
    window_days: int = WINDOW_DAYS,
    excluded_principals: Sequence[str] = (),
    excluded_job_ids: Sequence[str] = (),
    excluded_statement_ids: Sequence[str] = (),
    excluded_statement_view: Optional[str] = None,
) -> str:
    """Reads of one view from query history when lineage is not readable.

    The match is on the full three-part name with word boundaries, so ``main.s.sales_mv`` does
    not match ``main.s.sales_mv_v2`` or ``other.main.s.sales_mv``. Statement text is redacted
    for non-admin readers, so this path can see fewer reads; the evidence source says so.
    """
    name = validated_fqn(mv_fqn)
    # Dots become character classes so no backslash reaches the SQL string literal.
    pattern = "(^|[^a-z0-9_.`])" + name.lower().replace(".", "[.]") + "($|[^a-z0-9_`])"
    window = max(1, int(window_days))
    return f"""
SELECT
  {sql_string(name)} AS mv_name,
  q.statement_id AS statement_id,
  q.end_time AS read_time,
  CAST(NULL AS STRING) AS entity_type,
  CAST(NULL AS STRING) AS entity_metadata_json,
  q.executed_by AS executed_by,
  q.total_duration_ms AS total_duration_ms,
  q.execution_status AS execution_status,
  to_json(q.query_source) AS query_source_json
FROM system.query.history q
WHERE q.start_time >= date_sub(current_date(), {window})
  AND q.statement_text IS NOT NULL
  AND regexp_like(lower(q.statement_text), {sql_string(pattern)})
  {_principal_filter("q.executed_by", excluded_principals)}
  {_job_filter("q.query_source.job_info.job_id", excluded_job_ids)}
  {_statement_filter("q.statement_id", excluded_statement_ids, view=excluded_statement_view)}
""".strip()


def build_legacy_reads_sql(
    source_tables: Sequence[str],
    *,
    window_days: int = WINDOW_DAYS,
    excluded_principals: Sequence[str] = (),
    excluded_job_ids: Sequence[str] = (),
    excluded_statement_ids: Sequence[str] = (),
    excluded_statement_view: Optional[str] = None,
    per_table_limit: int = MAX_LEGACY_DISTINCT_TEXTS,
) -> str:
    """Direct reads of base tables (the legacy path), aggregated per (source table, statement text).

    The aggregation runs over the whole window, so every statement is counted (``statement_count``), not
    only the newest rows. ``per_table_limit`` keeps the most frequent texts of each table; ``distinct_texts``
    is the table's full distinct-text count, so a cap that was hit is visible to the classifier.
    """
    tables = sorted({validated_fqn(t) for t in source_tables})
    if not tables:
        raise ValueError("at least one source table is required")
    window = max(1, int(window_days))
    limit = max(1, int(per_table_limit))
    return f"""
WITH reads AS (
  SELECT
    l.source_table_full_name AS source_table,
    l.statement_id AS statement_id,
    l.event_time AS read_time,
    l.entity_type AS entity_type,
    to_json(l.entity_metadata) AS entity_metadata_json,
    to_json(q.query_source) AS query_source_json,
    q.execution_status AS execution_status,
    q.total_duration_ms AS total_duration_ms,
    LEFT(q.statement_text, {MAX_STATEMENT_CHARS}) AS statement_text
  FROM system.access.table_lineage l
  JOIN system.query.history q
    ON q.statement_id = l.statement_id
    AND q.start_time >= current_timestamp() - INTERVAL {window + 1} DAYS
  WHERE l.source_type = 'TABLE'
    AND l.direct_access = true
    AND l.target_table_full_name IS NULL
    AND l.source_table_full_name IN ({_in_list(tables)})
    AND l.event_date >= date_sub(current_date(), {window})
    AND l.statement_id IS NOT NULL
    AND q.statement_text IS NOT NULL
    {_not_pipeline_filter("l.entity_type")}
    {_principal_filter("COALESCE(q.executed_by, l.created_by)", excluded_principals)}
    {_job_filter("q.query_source.job_info.job_id", excluded_job_ids)}
    {_statement_filter("l.statement_id", excluded_statement_ids, view=excluded_statement_view)}
),
per_text AS (
  SELECT
    source_table,
    statement_text,
    COUNT(DISTINCT statement_id) AS statement_count,
    COUNT(DISTINCT CASE WHEN UPPER(execution_status) = 'FINISHED' THEN statement_id END) AS finished_count,
    percentile_approx(CASE WHEN UPPER(execution_status) = 'FINISHED' THEN total_duration_ms END, 0.5) AS median_finished_ms,
    percentile_approx(CASE WHEN UPPER(execution_status) = 'FINISHED' THEN total_duration_ms END, 0.95) AS p95_finished_ms,
    max_by(entity_type, read_time) AS entity_type,
    max_by(entity_metadata_json, read_time) AS entity_metadata_json,
    max_by(query_source_json, read_time) AS query_source_json,
    MAX(read_time) AS last_read_time
  FROM reads
  GROUP BY source_table, statement_text
)
SELECT
  source_table,
  statement_text,
  statement_count,
  finished_count,
  median_finished_ms,
  p95_finished_ms,
  entity_type,
  entity_metadata_json,
  query_source_json,
  last_read_time,
  COUNT(*) OVER (PARTITION BY source_table) AS distinct_texts
FROM per_text
QUALIFY ROW_NUMBER() OVER (PARTITION BY source_table ORDER BY statement_count DESC, statement_text) <= {limit}
""".strip()


def build_statement_text_sql(statement_ids: Sequence[str]) -> str:
    """Statement text for sampled MV reads (redacted text comes back as REDACTED)."""
    ids = sorted({str(s).strip() for s in statement_ids if str(s or "").strip()})
    if not ids:
        raise ValueError("at least one statement id is required")
    return (
        "SELECT statement_id, LEFT(statement_text, "
        f"{MAX_STATEMENT_CHARS}) AS statement_text FROM system.query.history "
        f"WHERE statement_id IN ({_in_list(ids)}) "
        "AND start_time >= current_timestamp() - INTERVAL 31 DAYS"
    )


# ---------------------------------------------------------------------------
# Row processing: reads
# ---------------------------------------------------------------------------


def _json_or_none(value: Any) -> Any:
    if value is None or value == "":
        return None
    if isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return None


def consumer_kind(entity_metadata: Any, query_source: Any = None, entity_type: Any = None) -> str:
    """Consumer bucket for a read: job, dashboard, notebook, sql_query, genie_space, alert, pipeline, other."""
    for payload in (_json_or_none(entity_metadata), _json_or_none(query_source)):
        if not isinstance(payload, dict):
            continue
        source = source_from_query_source(payload)
        if source is not None:
            kind = _KIND_ALIASES.get(source[0], source[0])
            return kind if kind in CONSUMER_KINDS else "other"
        if payload.get("dlt_pipeline_info") is not None:
            return "pipeline"
    etype = str(entity_type or "").upper()
    if "PIPELINE" in etype:
        return "pipeline"
    if etype.startswith("DASHBOARD"):
        return "dashboard"
    if etype.startswith("JOB"):
        return "job"
    return "other"


def _user_key(executed_by: Any, lineage_principal: Any = None) -> str:
    text = str(executed_by or lineage_principal or "unknown").strip().lower()
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:10]


def _utc(value: Any) -> Optional[datetime]:
    """Timezone-aware UTC datetime from a datetime or ISO string, or None."""
    ts = as_utc(value)  # naive UTC
    return ts.replace(tzinfo=timezone.utc) if ts is not None else None


def normalize_read_rows(rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Typed read events: utc time, day, consumer kind, user key, duration and status."""
    out: List[Dict[str, Any]] = []
    for row in rows:
        ts = _utc(row.get("read_time"))
        if ts is None:
            continue
        consumer = consumer_kind(row.get("entity_metadata_json"), row.get("query_source_json"), row.get("entity_type"))
        if consumer == "pipeline":
            # A pipeline's read is a materialization refresh, not a consumer reading the view.
            continue
        duration = row.get("total_duration_ms")
        out.append(
            {
                "mv_name": str(row.get("mv_name") or "").lower(),
                "statement_id": str(row.get("statement_id") or ""),
                "read_time": ts,
                "day": ts.date().isoformat(),
                "hour": ts.hour,
                "consumer": consumer,
                "user": _user_key(row.get("executed_by")),
                "duration_ms": float(duration) if duration is not None else None,
                "finished": str(row.get("execution_status") or "").upper() == "FINISHED",
            }
        )
    return out


def _latency(values: List[float]) -> Tuple[Optional[float], Optional[float]]:
    return _percentile(values, 0.5), _percentile(values, 0.95)


def _round(value: Optional[float], digits: int = 1) -> Optional[float]:
    return None if value is None else round(float(value), digits)


def daily_rollups(reads: Sequence[Mapping[str, Any]]) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """Per (view, day): queries, distinct users, consumer counts, p50/p95 of FINISHED durations."""
    buckets: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for read in reads:
        key = (read["mv_name"], read["day"])
        b = buckets.setdefault(key, {"queries": 0, "users": set(), "consumers": Counter(), "durations": []})
        b["queries"] += 1
        b["users"].add(read["user"])
        b["consumers"][read["consumer"]] += 1
        if read["finished"] and read["duration_ms"] is not None:
            b["durations"].append(read["duration_ms"])
    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for key, b in buckets.items():
        p50, p95 = _latency(b["durations"])
        out[key] = {
            "queries": b["queries"],
            "distinct_users": len(b["users"]),
            "consumers": {k: int(b["consumers"].get(k, 0)) for k in CONSUMER_KINDS if b["consumers"].get(k)},
            "p50_ms": _round(p50),
            "p95_ms": _round(p95),
        }
    return out


def fleet_distinct_users(reads: Sequence[Mapping[str, Any]], *, now: datetime, window_days: int = WINDOW_DAYS) -> int:
    """Distinct readers across every view in the window. Only this count is stored; identities are not."""
    now = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    window_cut = now - timedelta(days=window_days)
    return len({read["user"] for read in reads if read["read_time"] >= window_cut})


def summarize_reads(
    reads: Sequence[Mapping[str, Any]], *, now: datetime, window_days: int = WINDOW_DAYS
) -> Dict[str, Dict[str, Any]]:
    """Per view: 7 and 30 day read counts, last read, users, consumers, hour histogram, latency, sample ids."""
    now = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    recent_cut = now - timedelta(days=RECENT_DAYS)
    window_cut = now - timedelta(days=window_days)
    per_mv: Dict[str, Dict[str, Any]] = {}
    # A statement that reads several columns or sources of a view yields several lineage rows; it is one read.
    seen_reads: set = set()
    for read in reads:
        ts = read["read_time"]
        if ts < window_cut:
            continue
        if read["statement_id"]:
            read_key = (read["mv_name"], read["statement_id"])
            if read_key in seen_reads:
                continue
            seen_reads.add(read_key)
        s = per_mv.setdefault(
            read["mv_name"],
            {
                "reads_7d": 0,
                "reads_30d": 0,
                "users": set(),
                "consumers": Counter(),
                "hour_histogram": [0] * 24,
                "durations": [],
                "last_read_at": None,
                "_stmt": {},
            },
        )
        s["reads_30d"] += 1
        if ts >= recent_cut:
            s["reads_7d"] += 1
        s["users"].add(read["user"])
        s["consumers"][read["consumer"]] += 1
        s["hour_histogram"][read["hour"]] += 1
        if read["finished"] and read["duration_ms"] is not None:
            s["durations"].append(read["duration_ms"])
            prev = s["_stmt"].get(read["statement_id"], 0.0)
            s["_stmt"][read["statement_id"]] = max(prev, read["duration_ms"])
        if s["last_read_at"] is None or ts > s["last_read_at"]:
            s["last_read_at"] = ts

    summary: Dict[str, Dict[str, Any]] = {}
    for mv_name, s in per_mv.items():
        p50, p95 = _latency(s["durations"])
        top_statements = [
            sid for sid, _ in sorted(s["_stmt"].items(), key=lambda kv: kv[1], reverse=True)[:SAMPLE_PLANS]
        ]
        summary[mv_name] = {
            "reads_7d": s["reads_7d"],
            "reads_30d": s["reads_30d"],
            "distinct_users_30d": len(s["users"]),
            "consumers": {k: int(s["consumers"].get(k, 0)) for k in CONSUMER_KINDS},
            "hour_histogram": s["hour_histogram"],
            "mv_p50_ms": _round(p50),
            "mv_p95_ms": _round(p95),
            "last_read_at": s["last_read_at"].isoformat() if s["last_read_at"] else None,
            "sample_statement_ids": top_statements,
        }
    return summary


def first_read_p10_hour(reads: Sequence[Mapping[str, Any]], mv_name: str) -> Optional[float]:
    """10th percentile over days of the first read time of the day (UTC hours), for the schedule planner."""
    first_by_day: Dict[str, float] = {}
    for read in reads:
        if read["mv_name"] != mv_name:
            continue
        ts = read["read_time"]
        frac = ts.hour + ts.minute / 60.0 + ts.second / 3600.0
        day = read["day"]
        if day not in first_by_day or frac < first_by_day[day]:
            first_by_day[day] = frac
    return _percentile(list(first_by_day.values()), 0.10)


# ---------------------------------------------------------------------------
# Usage state
# ---------------------------------------------------------------------------


def usage_state_for(
    *,
    current: Optional[str],
    finalized_at: Any,
    now: datetime,
    reads_7d: int,
    reads_30d: int,
    regressed: Optional[bool],
    evidence_source: Optional[str],
    mismatch_at: Any = None,
) -> str:
    """Single source of truth for mv_status.usage_state.

    - UNKNOWN: no evidence source (neither lineage nor the query-history fallback was readable).
    - REGRESSED: the weekly re-validation returned MISMATCH (regressed=True). It stays until a
      re-validation passes (regressed=False). A re-check that could not run (regressed=None) keeps
      REGRESSED only while the last MISMATCH (``mismatch_at``) is under REVALIDATE_EVERY_DAYS old.
      After that, or when the timestamp is missing, the state is UNKNOWN until a re-check gives a result.
    - ACTIVE: a read in the last 7 days.
    - AT_RISK_UNUSED: no read in 7 days but a read in 30 days; or finalized 7-30 days ago with none.
    - NEW: finalized less than 7 days ago with no reads yet.
    - UNUSED: no read in 30 days and finalized more than 30 days ago.
    """
    if not evidence_source:
        return USAGE_UNKNOWN
    if regressed is True:
        return USAGE_REGRESSED
    if regressed is None and (mismatch_at is not None or current == USAGE_REGRESSED):
        now_utc = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
        since = _utc(mismatch_at)
        if since is not None and (now_utc - since) < timedelta(days=REVALIDATE_EVERY_DAYS):
            return USAGE_REGRESSED
        return USAGE_UNKNOWN
    if reads_7d > 0:
        return USAGE_ACTIVE
    if reads_30d > 0:
        return USAGE_AT_RISK
    finalized = _utc(finalized_at)
    if finalized is None:
        return USAGE_UNKNOWN
    now_utc = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    age_days = (now_utc - finalized).total_seconds() / 86400.0
    if age_days < RECENT_DAYS:
        return USAGE_NEW
    if age_days <= WINDOW_DAYS:
        return USAGE_AT_RISK
    return USAGE_UNUSED


def revalidation_result(outcome: Optional[str]) -> Optional[bool]:
    """Weekly re-validation to the usage-state input: MISMATCH -> True, MATCH -> False, else None."""
    if outcome == MISMATCH:
        return True
    if outcome == MATCH:
        return False
    return None


def revalidation_record(
    *,
    checked_at: str,
    outcome: Optional[str],
    reason: Any,
    previous: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Re-check block stored in adoption_summary.revalidation.

    ``mismatch_at`` is the time of the last MISMATCH. A re-check that could not run (outcome None) keeps
    the previous value, so REGRESSED can age out (see ``usage_state_for``). A MATCH clears it.
    """
    if outcome == MISMATCH:
        mismatch_at: Optional[str] = checked_at
    elif outcome == MATCH:
        mismatch_at = None
    else:
        mismatch_at = (previous or {}).get("mismatch_at")
    record: Dict[str, Any] = {"checked_at": checked_at, "outcome": outcome, "reason": reason}
    if mismatch_at:
        record["mismatch_at"] = mismatch_at
    return record


def revalidation_due(last_checked_at: Any, now: datetime) -> bool:
    last = _utc(last_checked_at)
    if last is None:
        return True
    now_utc = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    return (now_utc - last) >= timedelta(days=REVALIDATE_EVERY_DAYS)


# ---------------------------------------------------------------------------
# Migration
# ---------------------------------------------------------------------------


def legacy_coverage_features(sql: str, catalog_columns: Optional[Mapping[str, set]] = None) -> Optional[Dict[str, Any]]:
    """Tables, joins, dimensions and measures of a legacy statement, in the coverage snapshot's format.

    None when the statement does not parse into a single query (treated as not coverable).
    """
    try:
        parsed = parse_query(sql)
    except Exception:  # noqa: BLE001 - unparseable statements are counted, never raised
        return None
    if parsed.ast is None:
        return None
    try:
        profile = extract_spjg(parsed, catalog_columns)
    except MeasureTokenKeyMissing:  # configuration error: fail the run, never count it as unparseable
        raise
    except Exception:  # noqa: BLE001
        return None
    feats = _parse_features(profile.feature_vector)
    return {
        "tables": sorted(feats["tables"]),
        "joins": sorted(feats["joins"]),
        "dimensions": sorted(feats["dimensions"]),
        "measures": sorted(feats["measures"]),
        "fingerprint": parsed.fingerprint,
    }


def is_masked(statement_text: Any) -> bool:
    text = str(statement_text or "").strip()
    return not text or text == REDACTED


def classify_legacy_statements(
    statements: Sequence[Mapping[str, Any]],
    *,
    mv_name: str,
    field_map: Mapping[str, Any],
    coverage: Mapping[str, Any],
    catalog_columns: Optional[Mapping[str, set]] = None,
    view_scope: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Which legacy statements the metric view could serve, with rewritten SQL per fingerprint.

    ``coverage`` holds the view's snapshot: source_tables, join_features, dimensions, measures.
    A statement is coverable when ``is_covered_by`` says its semantic surface is inside the
    snapshot. Masked text is counted as unknown, never as coverable or not coverable.
    ``view_scope`` (the view's stored tables and join keys) lets the rewriter check each statement's tables and joins;
    without it the rewrite is made with the scope not checked.
    """
    cov_tables = list(coverage.get("source_tables") or [])
    cov_dims = list(coverage.get("dimensions") or [])
    cov_measures = list(coverage.get("measures") or [])
    cov_joins = list(coverage.get("join_features") or [])
    feature_cache: Dict[str, Optional[Dict[str, Any]]] = {}
    coverable = 0
    not_coverable = 0
    unknown = 0
    unparseable = 0
    by_fingerprint: Dict[str, Dict[str, Any]] = {}
    # (duration, weight) pairs: a row that stands for many statements carries its count as weight.
    coverable_durations: List[Tuple[float, int]] = []

    for stmt in statements:
        text = stmt.get("statement_text")
        weight = max(1, int(stmt.get("statement_count") or 1))
        if is_masked(text):
            unknown += weight
            continue
        key = str(text)
        if key not in feature_cache:
            feature_cache[key] = legacy_coverage_features(key, catalog_columns)
        feats = feature_cache[key]
        if feats is None:
            unparseable += weight
            continue
        hit = is_covered_by(
            feats["tables"],
            feats["dimensions"],
            feats["measures"],
            cov_tables,
            cov_dims,
            cov_measures,
            feats["joins"],
            cov_joins,
        )
        if not hit:
            not_coverable += weight
            continue
        coverable += weight
        if "finished_count" in stmt:
            if stmt.get("median_finished_ms") is not None and int(stmt.get("finished_count") or 0) > 0:
                coverable_durations.append((float(stmt["median_finished_ms"]), int(stmt["finished_count"])))
        elif stmt.get("finished") and stmt.get("duration_ms") is not None:
            coverable_durations.append((float(stmt["duration_ms"]), 1))
        fp = feats["fingerprint"]
        entry = by_fingerprint.setdefault(
            fp,
            {
                "count": 0,
                "consumers": Counter(),
                "original_sql": key,
                "rewritten_sql": None,
                "rewrite_reason": None,
                "rewrite_outcome": None,
            },
        )
        entry["count"] += weight
        entry["consumers"][stmt.get("consumer") or "other"] += weight

    for fp, entry in by_fingerprint.items():
        rewrite = rewrite_example(entry["original_sql"], mv_name, field_map, catalog_columns, view_scope=view_scope)
        entry["rewrite_outcome"] = rewrite.get("outcome")
        if rewrite.get("outcome") in (REWRITTEN, ORIGINAL_FAN_OUT):
            # ORIGINAL_FAN_OUT keeps the corrected SQL and its explanation; the verification step never compares it.
            entry["rewritten_sql"] = rewrite.get("sql")
        if rewrite.get("outcome") != REWRITTEN:
            entry["rewrite_reason"] = rewrite.get("reason")

    return {
        "coverable": coverable,
        "not_coverable": not_coverable,
        "unknown": unknown,
        "unparseable": unparseable,
        "by_fingerprint": by_fingerprint,
        "legacy_p50_ms": _round(_weighted_percentile(coverable_durations, 0.5)),
        "legacy_p95_ms": _round(_weighted_percentile(coverable_durations, 0.95)),
    }


def _weighted_percentile(pairs: Sequence[Tuple[float, int]], q: float) -> Optional[float]:
    """Percentile of (value, weight) pairs, the same linear interpolation as ``_percentile`` on the expanded list."""
    items = sorted((float(v), int(w)) for v, w in pairs if int(w) > 0)
    total = sum(w for _, w in items)
    if total == 0:
        return None

    def value_at(rank: int) -> float:
        seen = 0
        for value, weight in items:
            seen += weight
            if rank < seen:
                return value
        return items[-1][0]

    pos = q * (total - 1)
    lo = int(pos)
    hi = min(lo + 1, total - 1)
    a, b = value_at(lo), value_at(hi)
    return a + (b - a) * (pos - lo)


def migration_summary(
    mv_reads_30d: int,
    classified: Mapping[str, Any],
    verifications: Optional[Mapping[str, Optional[Mapping[str, Any]]]] = None,
) -> Dict[str, Any]:
    """Migration rate and top legacy consumers for one view.

    Status: ``partial`` when the view had more distinct legacy statement texts than the classifier
    keeps (``classified["truncated"]``), in which case the rate is None: the counts would cover only the
    most frequent texts; ``unknown`` when legacy text exists but none of it can be classified (masked),
    in which case the rate is None while the view's reads still count; ``no_data`` when there is no
    legacy traffic and no view traffic; otherwise ``measured``.
    ``verifications`` maps a fingerprint to its ``verify_top_snippets`` block; each top entry carries it as
    ``verification`` (None when the entry has nothing to verify).
    """
    coverable = int(classified.get("coverable") or 0)
    unknown = int(classified.get("unknown") or 0)
    if classified.get("truncated"):
        status = "partial"
    elif coverable == 0 and unknown > 0:
        status = "unknown"
    elif coverable == 0 and mv_reads_30d == 0:
        status = "no_data"
    else:
        status = "measured"
    rate: Optional[float] = None
    if status == "measured" and mv_reads_30d + coverable > 0:
        rate = mv_reads_30d / float(mv_reads_30d + coverable)
    top = []
    for fingerprint, entry in ranked_legacy(classified.get("by_fingerprint", {})):
        consumers = Counter(entry.get("consumers") or {})
        consumer = consumers.most_common(1)[0][0] if consumers else "other"
        verification = (verifications or {}).get(fingerprint)
        top.append(
            {
                "consumer": "user" if consumer == "other" else consumer,
                "count": int(entry["count"]),
                # Stored literal-masked, never raw: the summary is shared with every app user. Masking runs
                # before the length cap so a cut cannot leave a half literal behind.
                "original_sql": mask_sql(entry["original_sql"])[:MAX_REVIEW_SQL_CHARS],
                "rewritten_sql": (
                    mask_sql(entry["rewritten_sql"])[:MAX_REVIEW_SQL_CHARS] if entry.get("rewritten_sql") else None
                ),
                "rewrite_outcome": entry.get("rewrite_outcome"),
                "rewrite_reason": entry.get("rewrite_reason"),
                # Outcome, reason and time only: never row values, never SQL.
                "verification": dict(verification) if verification else None,
            }
        )
    return {
        "status": status,
        "migration_rate": None if rate is None else round(rate, 4),
        "mv_reads_30d": int(mv_reads_30d),
        "legacy_remaining_30d": coverable,
        "legacy_unknown_30d": unknown,
        "top_legacy": top,
        "legacy_p50_ms": classified.get("legacy_p50_ms"),
        "legacy_p95_ms": classified.get("legacy_p95_ms"),
    }


# ---------------------------------------------------------------------------
# Snippet verification: do the top legacy statements' rewrites return the same rows?
# ---------------------------------------------------------------------------

# Equivalence checks the job may run per view and run. The list shown is TOP_LEGACY entries, so the cap
# is the same size; it is a separate name so the two can change independently.
VERIFY_EXECUTION_CAP = TOP_LEGACY
SNIPPET_VERIFICATIONS_TABLE = "mv_snippet_verifications"


def snippet_verifications_ddl(schema: str = "automated_uc_metric_views") -> str:
    """Lakebase DDL for the verification cache. The app creates it at bootstrap and the adoption job guards it."""
    if not _VIEW_NAME_RE.match(schema):
        raise ValueError(f"Invalid schema name: {schema!r}")
    return (
        f"CREATE TABLE IF NOT EXISTS {schema}.{SNIPPET_VERIFICATIONS_TABLE} ("
        "mv_status_id INTEGER NOT NULL, "
        "sql_hash VARCHAR(64) NOT NULL, "
        "ddl_hash VARCHAR(64) NOT NULL, "
        "outcome VARCHAR(40), "
        "reason TEXT, "
        "verified_at TIMESTAMP NOT NULL DEFAULT NOW(), "
        # Keyed like mv_usage_daily, with no sequence: the job identity writes rows in a schema the app owns.
        "PRIMARY KEY (mv_status_id, sql_hash, ddl_hash))"
    )


def ranked_legacy(
    by_fingerprint: Mapping[str, Mapping[str, Any]], limit: int = TOP_LEGACY
) -> List[Tuple[str, Mapping[str, Any]]]:
    """(fingerprint, entry) pairs by count, most frequent first. The migration list and the verification share it."""
    ranked = sorted(by_fingerprint.items(), key=lambda pair: pair[1]["count"], reverse=True)
    return ranked[:limit]


def snippet_cache_key(original_sql: Any, *, view_ddl: Any, rewritten_sql: Any) -> Tuple[str, str]:
    """(sql_hash, ddl_hash) for mv_snippet_verifications.

    ``sql_hash`` covers the unmasked legacy text. ``ddl_hash`` covers the view's stored DDL and the rewrite
    that was checked, so a rewriter change or a view change gives a new key and the snippet is checked again.
    """
    sql_hash = hashlib.sha256(str(original_sql or "").encode("utf-8")).hexdigest()
    material = f"{view_ddl or ''}\n-- rewritten query --\n{rewritten_sql or ''}"
    ddl_hash = hashlib.sha256(material.encode("utf-8")).hexdigest()
    return sql_hash, ddl_hash


def snippet_guard_refusal(
    original_sql: Any,
    rewritten_sql: Any,
    *,
    mv_name: str,
    source_tables: Sequence[str],
) -> Optional[str]:
    """Plain reason a snippet may not run, or None. The same rules as the weekly re-validation (STEP 6).

    The original may read only the view's own source tables; the rewrite may read only the view.
    """
    if not is_single_read_query(original_sql):
        return "original text is not a single read query; not verified"
    if not reads_only_sources(original_sql, list(source_tables or [])):
        return "original query reads tables outside this view; not verified"
    if not is_single_read_query(rewritten_sql):
        return "rewritten text is not a single read query; not verified"
    if not reads_only_sources(rewritten_sql, [mv_name]):
        return "rewritten query reads outside this view; not verified"
    return None


def _verification_block(outcome: Optional[str], reason: Any, verified_at: Any, cached: bool) -> Dict[str, Any]:
    return {"outcome": outcome, "reason": reason, "verified_at": verified_at, "cached": bool(cached)}


def _iso_time(value: Any) -> Optional[str]:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def verify_top_snippets(
    by_fingerprint: Mapping[str, Mapping[str, Any]],
    *,
    mv_name: str,
    source_tables: Sequence[str],
    view_ddl: Any,
    cached: Mapping[Tuple[str, str], Mapping[str, Any]],
    check: Callable[[str, str], Mapping[str, Any]],
    verified_at: str,
    cap: int = VERIFY_EXECUTION_CAP,
) -> Tuple[Dict[str, Optional[Dict[str, Any]]], List[Dict[str, Any]]]:
    """Verification block for each top legacy fingerprint, and the cache rows that were produced.

    - ``cached`` maps (sql_hash, ddl_hash) to a stored {outcome, reason, verified_at}. A hit is reused and not run.
    - A miss goes through ``snippet_guard_refusal`` first; a refusal is not executed and its outcome is None.
    - ``check(original_sql, rewritten_sql)`` is the equivalence test (the caller passes run_equivalence with the
      job's Spark adapter). At most ``cap`` checks run per call. It is never called for ORIGINAL_FAN_OUT
      (the rewrite is a corrected query, not an equivalent one) or NOT_COVERED entries.
    - A check that raises is recorded as ERROR with a generic reason and an error_id, never the exception text.
    - Only outcome, reason and time are returned; nothing here holds row values.
    """
    verifications: Dict[str, Optional[Dict[str, Any]]] = {}
    new_rows: List[Dict[str, Any]] = []
    executed = 0
    for fingerprint, entry in ranked_legacy(by_fingerprint):
        rewrite_outcome = entry.get("rewrite_outcome")
        if rewrite_outcome == ORIGINAL_FAN_OUT:
            verifications[fingerprint] = _verification_block(
                ORIGINAL_FAN_OUT,
                entry.get("rewrite_reason"),
                None,
                False,
            )
            continue
        if rewrite_outcome != REWRITTEN or not entry.get("rewritten_sql"):
            verifications[fingerprint] = None
            continue
        original_sql = entry["original_sql"]
        rewritten_sql = entry["rewritten_sql"]
        sql_hash, ddl_hash = snippet_cache_key(original_sql, view_ddl=view_ddl, rewritten_sql=rewritten_sql)
        hit = cached.get((sql_hash, ddl_hash))
        if hit is not None:
            verifications[fingerprint] = _verification_block(
                hit.get("outcome"),
                hit.get("reason"),
                _iso_time(hit.get("verified_at")),
                True,
            )
            continue
        refusal = snippet_guard_refusal(original_sql, rewritten_sql, mv_name=mv_name, source_tables=source_tables)
        if refusal:
            verifications[fingerprint] = _verification_block(None, refusal, None, False)
            continue
        if executed >= cap:
            verifications[fingerprint] = _verification_block(
                None,
                "over the per-view verification limit; not verified this run",
                None,
                False,
            )
            continue
        executed += 1
        try:
            result = check(original_sql, rewritten_sql)
            outcome, reason = result.get("outcome"), result.get("reason")
        except Exception as err:  # noqa: BLE001 - one snippet must not stop the view or the job
            outcome = ERROR
            reason = failure_reason("snippet check failed", err, context=f"adoption snippet check {mv_name}")
        verifications[fingerprint] = _verification_block(outcome, reason, verified_at, False)
        new_rows.append(
            {
                "sql_hash": sql_hash,
                "ddl_hash": ddl_hash,
                "outcome": outcome,
                "reason": reason,
                "verified_at": verified_at,
            }
        )
    return verifications, new_rows


# ---------------------------------------------------------------------------
# Materialization health and schedule drift
# ---------------------------------------------------------------------------


def parse_pipeline_id(describe_rows: Sequence[Sequence[Any]]) -> Optional[str]:
    """Lakeflow pipeline id of the materialization, from DESCRIBE EXTENDED rows (exact id, not a name match)."""
    for row in describe_rows:
        text = " ".join(str(c) for c in row if c is not None)
        for pattern in _PIPELINE_ID_RES:
            hit = pattern.search(text)
            if hit:
                return hit.group(1).lower()
    return None


def health_from_describe(describe_rows: Sequence[Sequence[Any]]) -> Dict[str, Optional[str]]:
    """Refresh status, time, configured schedule and pipeline id from DESCRIBE EXTENDED."""
    info = parse_refresh_information(describe_rows)
    return {
        "status": info.get("status"),
        "time": info.get("refresh_time"),
        "schedule": info.get("schedule"),
        "pipeline_id": parse_pipeline_id(describe_rows),
    }


def served_share(plan_texts: Sequence[str], expected_names: Sequence[str]) -> Dict[str, Any]:
    """Share of sampled MV queries whose plan reads a materialization instead of the base data."""
    sampled = 0
    served = 0
    for plan in plan_texts:
        if not plan:
            continue
        sampled += 1
        if served_by_from_plan(plan, expected_names) != "base":
            served += 1
    return {
        "sampled": sampled,
        "served_pct": round(100.0 * served / sampled, 1) if sampled else None,
    }


def _schedule_key(text: Any) -> Optional[Tuple[str, str]]:
    value = str(text or "").strip()
    if not value:
        return None
    every = _EVERY_RE.search(value)
    if every:
        return ("every", str(int(every.group(1))))
    cron = _CRON_RE.search(value)
    if cron:
        return ("cron", " ".join(cron.group(1).split()))
    return ("raw", " ".join(value.lower().split()))


def schedule_drift(
    configured: Optional[str],
    *,
    hour_histogram: Sequence[int],
    freshness: Mapping[str, Mapping[str, Any]],
    first_read_p10_hour: Optional[float] = None,
    planner_config: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Recommended refresh schedule from the read histogram and source freshness. Recommend only."""
    profile = {
        "hour_histogram": list(hour_histogram or [0] * 24),
        "first_read_p10_hour": first_read_p10_hour,
        "periodic_sources": [],
    }
    plan = plan_schedule(profile, dict(freshness or {}), parse_planner_config(planner_config))
    recommended = plan["schedule"]
    current_key = _schedule_key(configured)
    rec_key = _schedule_key(recommended)
    drift = None if current_key is None else current_key != rec_key
    return {
        "current": configured or None,
        "recommended": recommended,
        "rule": plan["rule"],
        "drift": drift,
        "rationale": list(plan["rationale"]),
    }


# ---------------------------------------------------------------------------
# Adapter for the validation comparator (duck-typed; no Spark import here)
# ---------------------------------------------------------------------------


class SparkStatementAdapter:
    """Gives ``validation_engine.run_equivalence`` the ``execute`` / ``get_table_version`` surface.

    ``spark`` is a SparkSession (or any object with ``sql``). Results use the same shape as the
    Statement Execution API: manifest schema columns with type names, and a data_array.
    """

    def __init__(self, spark: Any):
        self._spark = spark

    def execute(self, sql: str, row_limit: int = 10000, **_: Any) -> Dict[str, Any]:
        # The marker keeps the job's own re-validation reads out of discovery mining (see discovery_filters).
        df = self._spark.sql(with_probe_marker(sql))
        columns = [{"name": f.name, "type_name": str(f.dataType.typeName()).upper()} for f in df.schema.fields]
        rows = df.limit(row_limit).collect()
        data = [[_plain(v) for v in tuple(r)] for r in rows]
        truncated = len(rows) >= row_limit
        return {
            "manifest": {"schema": {"columns": columns}, "truncated": truncated},
            "result": {"data_array": data, "truncated": truncated},
        }

    def get_table_version(self, table_name: str) -> int:
        rows = self._spark.sql(with_probe_marker(f"DESCRIBE HISTORY {quote_fqn(table_name)} LIMIT 1")).collect()
        if rows:
            return int(rows[0][0])
        raise RuntimeError(f"Could not get version for {table_name}")


def _plain(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def is_single_read_query(sql: Any) -> bool:
    """True only when sqlglot reads the text as exactly one SELECT or WITH ... SELECT query.

    The adoption job runs EXPLAIN EXTENDED on mined statement text. Anything else (DDL, DML, several
    statements, text that does not parse) is never sent to EXPLAIN or re-validation.
    """
    text = str(sql or "").strip()
    if not text:
        return False
    try:
        trees = [t for t in parse(text, read="databricks") if t is not None]
    except Exception:  # noqa: BLE001 - unparseable text is not a query the job may run
        return False
    return len(trees) == 1 and isinstance(trees[0], (exp.Select, exp.Union))


# Functions that read outside the query's tables or call another service. Unknown functions parse as
# exp.Anonymous and are refused too (read_files, http_request, ai_query and table-valued functions all
# land there). ai_* is matched by prefix for any function sqlglot does know.
EXTERNAL_READ_FUNCTIONS = frozenset(
    {
        "read_files",
        "read_kafka",
        "read_kinesis",
        "read_pubsub",
        "read_pulsar",
        "read_statestore",
        "http_request",
        "remote_query",
        "vector_search",
        "cloud_files_state",
    }
)


# The measure accessor of a metric view. It reads only the view named in FROM (which reads_only_sources
# checks), so it is not an external read; every other unknown function stays refused.
_METRIC_VIEW_FUNCTIONS = frozenset({"MEASURE"})


def _is_plain_measure_call(node: exp.Anonymous) -> bool:
    """True only for an unqualified ``MEASURE(...)``.

    A qualified call (``evil.steal.measure(x)``, ``main.default.measure(x)``) names some other function that
    happens to end in ``measure``, so it is refused. The parser puts a qualified name under an ``exp.Dot``.
    """
    if str(node.name or "").upper() not in _METRIC_VIEW_FUNCTIONS:
        return False
    if isinstance(node.parent, exp.Dot):
        return False
    return not (node.args.get("db") or node.args.get("catalog"))


def _is_external_read_function(node: exp.Expr) -> bool:
    if isinstance(node, exp.Anonymous):
        return not _is_plain_measure_call(node)
    if isinstance(node, exp.Func):
        if isinstance(node.parent, exp.Dot):
            # A qualified built-in call (main.default.abs(x)) is not the function it names: refuse it.
            return True
        name = node.sql_name().lower()
        return name in EXTERNAL_READ_FUNCTIONS or name.startswith("ai_")
    return False


def _table_fqn(table: exp.Table) -> Optional[str]:
    """Lower-case catalog.schema.name of a plain table reference, or None for anything else."""
    if not isinstance(table.this, exp.Identifier):
        return None
    parts = [table.catalog, table.db, table.name]
    if not all(parts):
        return None
    return ".".join(parts).lower()


def reads_only_sources(sql: Any, source_tables: Iterable[str]) -> bool:
    """True only when the statement reads nothing but the listed tables (fail closed).

    Refuses: any exp.Anonymous or external-read function (read_files, http_request, ai_*, ...), any
    LATERAL, and any FROM/JOIN item that is not a plain table, a CTE reference or a parenthesised subquery.
    Every table reference anywhere in the tree (subqueries and CTE bodies included) must be one of the
    listed tables or an unqualified CTE name. Parse failures and an empty source list both refuse.

    Re-validation runs a mined SELECT against the warehouse as the job, and EXPLAIN runs on mined text
    too. Neither may reach a table the caller did not list, and neither may call a function that reads
    files, calls a service or runs a model.
    """
    allowed = {str(t).strip().lower() for t in source_tables or [] if str(t or "").strip()}
    if not allowed or not is_single_read_query(sql):
        return False
    try:
        tree = parse_one(str(sql).strip(), read="databricks")
    except Exception:  # noqa: BLE001
        return False
    if any(_is_external_read_function(node) for node in tree.find_all(exp.Expression)):
        return False
    if tree.find(exp.Lateral) is not None:
        return False
    cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    for holder in tree.find_all(exp.From, exp.Join):
        if not isinstance(holder.this, (exp.Table, exp.Subquery)):
            return False
    tables = list(tree.find_all(exp.Table))
    if not tables:
        return False
    for table in tables:
        if (
            not table.catalog
            and not table.db
            and table.name.lower() in cte_names
            and isinstance(table.this, exp.Identifier)
        ):
            continue
        fqn = _table_fqn(table)
        if fqn is None or fqn not in allowed:
            return False
    return True


def statements_by_mv(
    legacy_rows: Sequence[Mapping[str, Any]],
    source_tables_by_mv: Mapping[str, Sequence[str]],
    *,
    per_mv_limit: int = MAX_LEGACY_DISTINCT_TEXTS,
) -> Tuple[Dict[str, List[Dict[str, Any]]], set]:
    """Legacy statement texts per view, each weighted by the number of statements that ran it.

    A row is one (source table, statement text) from ``build_legacy_reads_sql``. A text that reads two of a
    view's sources is one entry for that view (the larger of its counts; a text names the same tables every
    time, so the counts agree). Returns ``(grouped, overflowed)``: ``overflowed`` holds the views whose texts
    exceed ``per_mv_limit`` or whose source table hit the SQL cap. Their migration is partial.
    Rows for pipeline reads are skipped (materialization refreshes are not legacy reads).
    """
    table_to_mvs: Dict[str, List[str]] = {}
    for mv, tables in source_tables_by_mv.items():
        for t in tables:
            table_to_mvs.setdefault(str(t), []).append(mv)
    entries: Dict[str, Dict[str, Dict[str, Any]]] = {mv: {} for mv in source_tables_by_mv}
    overflowed: set = set()
    for row in legacy_rows:
        table = str(row.get("source_table") or "")
        mvs = table_to_mvs.get(table, [])
        if not mvs:
            continue
        if int(row.get("distinct_texts") or 0) > per_mv_limit:
            overflowed.update(mvs)
        consumer = consumer_kind(row.get("entity_metadata_json"), row.get("query_source_json"), row.get("entity_type"))
        if consumer == "pipeline":
            continue
        text = row.get("statement_text")
        key = str(text)
        count = max(1, int(row.get("statement_count") or 1))
        finished = int(row.get("finished_count") or 0)
        for mv in mvs:
            bucket = entries[mv]
            current = bucket.get(key)
            if current is None or count > current["statement_count"]:
                bucket[key] = {
                    "statement_text": text,
                    "statement_count": count,
                    "finished_count": finished,
                    "median_finished_ms": row.get("median_finished_ms"),
                    "p95_finished_ms": row.get("p95_finished_ms"),
                    "consumer": consumer,
                }
    for mv, bucket in entries.items():
        if len(bucket) > per_mv_limit:
            overflowed.add(mv)
    grouped = {
        mv: sorted(bucket.values(), key=lambda e: e["statement_count"], reverse=True) for mv, bucket in entries.items()
    }
    return grouped, overflowed


def _masked_migration(migration: Mapping[str, Any]) -> Dict[str, Any]:
    """Migration block with every legacy SQL value literal-masked, whatever wrote it.

    ``migration_summary`` already masks; this is the guard at the one place the adoption job stores
    the JSON, so a raw statement cannot reach ``mv_status.adoption_summary`` through another path.
    """
    out = dict(migration or {})
    top = []
    for entry in out.get("top_legacy") or []:
        item = dict(entry)
        for key in ("original_sql", "rewritten_sql"):
            if item.get(key):
                item[key] = mask_sql(item[key])[:MAX_REVIEW_SQL_CHARS]
        top.append(item)
    if "top_legacy" in out:
        out["top_legacy"] = top
    return out


def merge_into_summary(
    *,
    usage: Mapping[str, Any],
    migration: Mapping[str, Any],
    materialization: Mapping[str, Any],
    evidence_source: Optional[str],
    refreshed_at: str,
    revalidation: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """adoption_summary JSON written to mv_status by the adoption job (latest run only)."""
    summary: Dict[str, Any] = {
        "refreshed_at": refreshed_at,
        "evidence_source": evidence_source,
        "usage": dict(usage),
        "migration": _masked_migration(migration),
        "materialization": dict(materialization),
    }
    if revalidation is not None:
        summary["revalidation"] = dict(revalidation)
    return summary


def mark_impact_cache_stale_sql(schema: str = "automated_uc_metric_views") -> str:
    """Same statement as app/backend/cache_refresh.py mark_cached_document_stale: the timestamp moves one
    day back, so the next read of the cached Impact document rebuilds it."""
    if not _VIEW_NAME_RE.match(schema):
        raise ValueError(f"Invalid schema name: {schema!r}")
    return (
        f"UPDATE {schema}.cost_overview_cache SET refreshed_at = NOW() - INTERVAL '1 day' "
        "WHERE cache_key = %s AND period_days = %s AND refresh_status <> %s"
    )


def expected_plan_names(materialization_plan: Any) -> List[str]:
    """Materialized view names declared in the plan (for served-by detection)."""
    plan = _json_or_none(materialization_plan) or {}
    block = plan.get("materialization") if isinstance(plan, dict) else None
    names = []
    for item in (block or {}).get("materialized_views") or []:
        if isinstance(item, dict) and item.get("name"):
            names.append(str(item["name"]))
    return names
