"""Candidate lifecycle per discovery pipeline: SQL for the membership table and the global candidate rows.

Every pipeline keeps its own view of a candidate in pipeline_candidates (pattern or group): when it last saw it, how
many of its runs missed it, and its metrics. A run sweeps only its own pipeline's memberships, so a narrow pipeline
never ages the candidates of another one. The global row (mv_candidates.candidate_state,
metric_view_candidates.group_state) is then recomputed from the best membership: ACTIVE over STALE over ARCHIVED.
States the lifecycle does not own (COVERED, FINALIZED, INVALID) are never overwritten.

A membership goes STALE on its second missed run and ARCHIVED on its fifth, for patterns and groups alike.
The builders return SQL with %s placeholders for psycopg2; the notebook and the app run the same text.
"""

from __future__ import annotations

from dataclasses import dataclass

SCHEMA = "automated_uc_metric_views"
MEMBERSHIPS = f"{SCHEMA}.pipeline_candidates"
PATTERN = "pattern"
GROUP = "group"


@dataclass(frozen=True)
class _Kind:
    table: str
    key: str
    state: str
    # Global states the lifecycle owns; any other state (COVERED, FINALIZED, INVALID) is left alone.
    owned_states: tuple[str, ...]
    impact: str
    frequency: str
    last_seen_run: str


_KINDS = {
    PATTERN: _Kind(
        table=f"{SCHEMA}.mv_candidates",
        key="pattern_id",
        state="candidate_state",
        owned_states=("ACTIVE", "STALE", "ARCHIVED"),
        impact="impact_score",
        frequency="frequency",
        last_seen_run="last_seen_run_id",
    ),
    GROUP: _Kind(
        table=f"{SCHEMA}.metric_view_candidates",
        key="group_id",
        state="group_state",
        owned_states=("ACTIVE", "SUGGESTED", "STALE", "ARCHIVED"),
        impact="total_impact",
        frequency="total_frequency",
        last_seen_run="run_id",
    ),
}


def _kind(kind: str) -> _Kind:
    if kind not in _KINDS:
        raise ValueError(f"Unknown candidate kind: {kind!r}")
    return _KINDS[kind]


def _quoted(states: tuple[str, ...]) -> str:
    return ", ".join(f"'{state}'" for state in states)


# Advisory lock (two-int form) that serializes candidate writes and the lifecycle across pipeline runs and the app's
# pipeline delete. The two-int key space is separate from the single-key hashtext locks of the id allocation.
WRITE_LOCK = (16725, 19798)
TRY_LOCK_SQL = "SELECT pg_try_advisory_lock(%s, %s)"
UNLOCK_SQL = "SELECT pg_advisory_unlock(%s, %s)"
XACT_LOCK_SQL = "SELECT pg_advisory_xact_lock(%s, %s)"

# Membership rows for the candidates a run saw: (pipeline_id, kind, candidate_key, run_id, total_impact,
# total_frequency) per row, for psycopg2.extras.execute_values with MEMBERSHIP_TEMPLATE.
UPSERT_MEMBERSHIPS = (
    f"INSERT INTO {MEMBERSHIPS} (pipeline_id, kind, candidate_key, last_seen_run_id, missed_run_count, stale_since, "
    "state, last_seen_at, total_impact, total_frequency) VALUES %s "
    "ON CONFLICT (pipeline_id, kind, candidate_key) DO UPDATE SET "
    "last_seen_run_id = EXCLUDED.last_seen_run_id, missed_run_count = 0, stale_since = NULL, state = 'ACTIVE', "
    "last_seen_at = NOW(), total_impact = EXCLUDED.total_impact, total_frequency = EXCLUDED.total_frequency"
)
MEMBERSHIP_TEMPLATE = "(%s, %s, %s, %s, 0, NULL, 'ACTIVE', NOW(), %s, %s)"


def unique_memberships(rows):
    """Membership rows with one row per (pipeline, kind, candidate), the last one winning.

    One INSERT ... ON CONFLICT cannot touch a row twice, and a run can carry the same group twice (the per-candidate
    upserts before it apply them in order, so the last one is what the candidate row holds).
    """
    by_key = {}
    for row in rows:
        by_key[(row[0], row[1], row[2])] = row
    return list(by_key.values())


# The pipeline's memberships its run did not see. Params: (pipeline_id, run_id). The CASE reads the count before
# the increment (PostgreSQL evaluates SET right-hand sides on the old row): STALE on the 2nd miss, ARCHIVED on the 5th.
SWEEP_MEMBERSHIPS = (
    f"UPDATE {MEMBERSHIPS} SET "
    "missed_run_count = missed_run_count + 1, "
    "stale_since = CASE WHEN stale_since IS NULL AND missed_run_count >= 1 THEN NOW() ELSE stale_since END, "
    "state = CASE WHEN missed_run_count >= 4 THEN 'ARCHIVED' WHEN missed_run_count >= 1 THEN 'STALE' ELSE state END "
    "WHERE pipeline_id = %s AND last_seen_run_id != %s AND state IN ('ACTIVE', 'STALE')"
)

# All memberships of one pipeline (pipeline delete). Params: (pipeline_id,).
DELETE_PIPELINE_MEMBERSHIPS = f"DELETE FROM {MEMBERSHIPS} WHERE pipeline_id = %s"
PIPELINE_MEMBERSHIP_KEYS = f"SELECT kind, candidate_key FROM {MEMBERSHIPS} WHERE pipeline_id = %s"


def recompute_sql(kind: str, *, by_keys: bool = False) -> str:
    """Set the global lifecycle columns of candidates from their best membership.

    Params: (pipeline_id,) for the candidates one pipeline tracks, or (keys,) with by_keys for an explicit key list
    (a key array). Only rows in a state the lifecycle owns are updated.
    """
    k = _kind(kind)
    scope = (
        "m.candidate_key = ANY(%s)"
        if by_keys
        else f"m.candidate_key IN (SELECT candidate_key FROM {MEMBERSHIPS} WHERE pipeline_id = %s AND kind = '{kind}')"
    )
    return (
        f"UPDATE {k.table} c SET "
        f"{k.state} = b.state, missed_run_count = b.missed_run_count, stale_since = b.stale_since, "
        "archived_at = CASE WHEN b.state = 'ARCHIVED' THEN COALESCE(c.archived_at, NOW()) ELSE NULL END "
        "FROM ("
        "SELECT DISTINCT ON (m.candidate_key) m.candidate_key, m.state, m.missed_run_count, m.stale_since "
        f"FROM {MEMBERSHIPS} m WHERE m.kind = '{kind}' AND {scope} "
        "ORDER BY m.candidate_key, CASE m.state WHEN 'ACTIVE' THEN 0 WHEN 'STALE' THEN 1 ELSE 2 END, "
        "m.missed_run_count"
        ") b "
        f"WHERE c.{k.key} = b.candidate_key AND c.{k.state} IN ({_quoted(k.owned_states)})"
    )


def archive_orphans_sql(kind: str) -> str:
    """Archive candidates no pipeline tracks any more (after a pipeline delete). Params: (keys,)."""
    k = _kind(kind)
    live = tuple(state for state in k.owned_states if state != "ARCHIVED")
    return (
        f"UPDATE {k.table} SET {k.state} = 'ARCHIVED', archived_at = COALESCE(archived_at, NOW()) "
        f"WHERE {k.key} = ANY(%s) AND {k.state} IN ({_quoted(live)}) "
        f"AND NOT EXISTS (SELECT 1 FROM {MEMBERSHIPS} m WHERE m.kind = '{kind}' AND m.candidate_key = {k.table}.{k.key})"
    )
