"""Workload exclusions for discovery over system.query.history.

The app runs its own SQL against the warehouse (compile probes, EXPLAIN checks). Those statements must never be
mined as workload, or the app's validation traffic turns into candidate patterns.

Two exclusions:
- statements that carry APP_PROBE_COMMENT (every statement the app or the adoption job builds and runs; see
  SQLExecutor.execute and the spark paths). Caller-token statements run as the human user, so the marker is their
  only exclusion;
- statements executed by an app principal. The set is every service principal the app has run under: the current
  app principal plus those persisted in discovery_config "app_principal_ids" by earlier deployments.

Metric view statements are a third exclusion, because a metric view is already served:
- statements that call MEASURE() or AGG() (METRIC_VIEW_CALL_REGEX, on the raw statement_text);
- statements that read a source whose table type is METRIC VIEW (the source gate in source_object_metadata marks
  them not eligible, so the notebook drops them with the other non-eligible statements).

The notebook applies these tests on the raw statement_text, before any truncation or masking, using the constants
below. The principal list comes from discovery_excluded_principals.
"""

from __future__ import annotations

import json
from typing import Any, Iterable, List, Optional

# Lower-case on purpose: the notebook compares against lower(statement_text).
APP_PROBE_COMMENT = "/* aumv:probe */"

# A MEASURE() or AGG() call. The notebook passes it to rlike on lower(statement_text).
METRIC_VIEW_CALL_REGEX = r"(?i)\b(?:measure|agg)\s*\("

# discovery_config key holding the JSON list of app principal ids (see app/backend/routes/pipeline.py).
# Internal: not in the editable config keys, so /config never returns it.
APP_PRINCIPAL_IDS_CONFIG_KEY = "app_principal_ids"
# Every discovery job of the deployment (the bundle job and the pipeline jobs), as a JSON list. Append-only: a deleted
# pipeline's statements stay in system.query.history for the analysis window, so they stay excluded.
DISCOVERY_JOB_IDS_CONFIG_KEY = "discovery_job_ids"


def with_probe_marker(sql: Any) -> str:
    """Return ``sql`` with APP_PROBE_COMMENT as its leading comment (idempotent).

    A leading block comment is whitespace to Spark SQL and to sqlglot, so EXPLAIN prefixes and SELECT checks
    on the statement body keep working. Callers that classify a statement should do so before adding the marker.
    """
    text = str(sql or "")
    if APP_PROBE_COMMENT in text.lower():
        return text
    return f"{APP_PROBE_COMMENT} {text}"


def strip_probe_marker(sql: Any) -> str:
    """Return ``sql`` without a leading APP_PROBE_COMMENT, so statement-kind checks see the real statement."""
    text = str(sql or "")
    stripped = text.lstrip()
    if stripped.lower().startswith(APP_PROBE_COMMENT):
        return stripped[len(APP_PROBE_COMMENT) :].lstrip()
    return text


def parse_app_principal_ids(raw: Any) -> List[str]:
    """Principal ids from the stored JSON list. A missing or malformed value gives an empty list."""
    text = str(raw or "").strip()
    if not text:
        return []
    try:
        loaded = json.loads(text)
    except (TypeError, ValueError):
        return []
    if not isinstance(loaded, list):
        return []
    return sorted({str(p).strip() for p in loaded if str(p or "").strip()})


def merge_app_principal_ids(raw: Any, principal: Optional[str]) -> List[str]:
    """Stored ids plus ``principal`` (the app's own client id), sorted and de-duplicated."""
    return _dedupe_principals(parse_app_principal_ids(raw) + [str(principal or "").strip()])


def discovery_excluded_principals(stored_raw: Any, current_principal: Any) -> List[str]:
    """Lower-cased principals whose statements discovery never mines: every stored id plus the current one."""
    stored = {p.lower() for p in parse_app_principal_ids(stored_raw)}
    current = str(current_principal or "").strip().lower()
    return sorted(stored | ({current} if current else set()))


def encode_app_principal_ids(ids: Iterable[str]) -> str:
    return json.dumps(_dedupe_principals(ids))


def _dedupe_principals(ids: Iterable[Any]) -> List[str]:
    """Non-empty ids, de-duplicated case-insensitively (first spelling wins), sorted."""
    seen: dict = {}
    for pid in ids:
        text = str(pid or "").strip()
        if text:
            seen.setdefault(text.lower(), text)
    return sorted(seen.values(), key=str.lower)


def parse_job_ids(raw: Any) -> List[str]:
    """Job ids from the stored JSON list: digits only, sorted. A missing or malformed value gives an empty list."""
    text = str(raw or "").strip()
    if not text:
        return []
    try:
        loaded = json.loads(text)
    except (TypeError, ValueError):
        return []
    if not isinstance(loaded, list):
        return []
    return sorted({str(j).strip() for j in loaded if str(j or "").strip().isdigit()}, key=int)


def merge_job_ids(raw: Any, job_ids: Iterable[Any]) -> List[str]:
    """Stored job ids plus ``job_ids`` (digits only), sorted and de-duplicated."""
    added = [str(j).strip() for j in job_ids if str(j or "").strip().isdigit()]
    return sorted(set(parse_job_ids(raw)) | set(added), key=int)
