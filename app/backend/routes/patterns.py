"""Pattern Explorer: trie JSON + pattern list with lifecycle filtering."""

import json
import logging

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import ValidationError

from ..auth import caller_is_admin_or_false
from ..db import fetch_all, fetch_val
from ..models import PatternItem, PatternsResponse
from ..redact import redact_rows

logger = logging.getLogger(__name__)
router = APIRouter()

# Upper bound on the ``ids`` filter: a longer list is refused with 400 rather than building a huge IN clause.
MAX_IDS_FILTER = 500


@router.get("/patterns", response_model=PatternsResponse)
def list_patterns(
    request: Request,
    min_frequency: int = Query(1, ge=1),
    min_impact: float = Query(0.0, ge=0.0),
    search: str = Query("", description="Search in example SQL (admins) or feature paths (others)"),
    state: str = Query("", description="Filter by candidate_state (ACTIVE, COVERED, STALE, ARCHIVED)"),
    ids: str = Query("", description="Comma-separated candidate IDs"),
    include_archived: bool = Query(False, description="Include archived patterns"),
    pipeline_id: int | None = Query(None, description="Trie of this discovery pipeline's latest run"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    conditions = ["1=1"]
    params: list = []
    admin = caller_is_admin_or_false(request)

    if not include_archived:
        conditions.append("candidate_state != 'ARCHIVED'")

    if state:
        conditions.append("candidate_state = %s")
        params.append(state)

    if min_frequency > 1:
        conditions.append("frequency >= %s")
        params.append(min_frequency)
    if min_impact > 0:
        conditions.append("impact_score >= %s")
        params.append(min_impact)
    if search:
        if admin:
            conditions.append("example_sql ILIKE %s")
            params.append(f"%{search}%")
        else:
            # A literal search over example SQL would reveal filter values to non-admins: they search the
            # structure (table, column and feature names) instead.
            conditions.append("feature_path::text ILIKE %s")
            params.append(f"%{search}%")
    if ids:
        parts = [part for part in ids.split(",") if part.strip()]
        if len(parts) > MAX_IDS_FILTER:
            raise HTTPException(400, detail=f"At most {MAX_IDS_FILTER} candidate ids can be filtered at once")
        candidate_ids = [int(part) for part in parts if part.strip().isdigit()]
        if candidate_ids:
            placeholders = ", ".join(["%s"] * len(candidate_ids))
            conditions.append(f"id IN ({placeholders})")
            params.extend(candidate_ids)

    where = " AND ".join(conditions)

    total = fetch_val(f"SELECT COUNT(*) FROM automated_uc_metric_views.mv_candidates WHERE {where}", params) or 0

    rows = fetch_all(
        f"SELECT * FROM automated_uc_metric_views.mv_candidates WHERE {where} "
        f"ORDER BY impact_score DESC, frequency DESC, pattern_id ASC LIMIT %s OFFSET %s",
        params + [limit, offset],
    )

    if not admin:
        rows = redact_rows(rows, ("example_sql",))
    patterns = []
    for r in rows:
        try:
            patterns.append(PatternItem(**r))
        except (TypeError, ValidationError):
            patterns.append(
                PatternItem(
                    id=r["id"],
                    pattern_id=r.get("pattern_id", ""),
                    feature_path=r.get("feature_path"),
                    frequency=r.get("frequency", 0),
                    avg_duration_sec=r.get("avg_duration_sec", 0),
                    compute_waste_sec=r.get("compute_waste_sec", 0),
                    impact_score=r.get("impact_score", 0),
                    complexity=r.get("complexity", 0),
                    candidate_state=r.get("candidate_state", "ACTIVE"),
                )
            )

    trie_json = None
    latest_trie = (
        fetch_val(
            "SELECT trie_json FROM automated_uc_metric_views.pipeline_runs "
            "WHERE trie_json IS NOT NULL AND pipeline_id = %s ORDER BY started_at DESC LIMIT 1",
            (pipeline_id,),
        )
        if pipeline_id is not None
        else fetch_val(
            "SELECT trie_json FROM automated_uc_metric_views.pipeline_runs "
            "WHERE trie_json IS NOT NULL ORDER BY started_at DESC LIMIT 1"
        )
    )
    if latest_trie:
        trie_json = latest_trie if isinstance(latest_trie, dict) else json.loads(latest_trie)

    return PatternsResponse(patterns=patterns, trie_json=trie_json, total=total)
