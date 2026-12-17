"""Background LLM naming for metric view groups that still carry a fallback name.

The discovery job names nothing with an LLM. Groups marked ``naming_source = 'fallback'`` are named
here, on the app service principal, when the Explorer reads them (GET /metric-views and the group
detail). Naming runs after the response is sent, in batches of ``NAMING_BATCH_SIZE`` groups.

Duplicate work is prevented in two layers: an in-process set of group ids being named (one request
or background task at a time per process) and a Lakebase claim lease (``naming_claimed_at``) that
other app instances respect. Results are written only while the row is still a fallback, so a
concurrent discovery run or a second instance can never overwrite an LLM name. A failed batch is
released and cooled down for ``NAMING_RETRY_SEC`` so a broken LLM backend does not retry on every page load.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Mapping, Sequence

from src.group_naming import (
    NAMING_BATCH_SIZE,
    NAMING_SOURCE_FALLBACK,
    NAMING_SOURCE_LLM,
    build_naming_prompt,
    chunked,
    needs_naming,
    parse_naming_response,
)

from .db import execute, fetch_all

logger = logging.getLogger(__name__)

S = "automated_uc_metric_views"
CLAIM_LEASE_MINUTES = 15
NAMING_RETRY_SEC = 600.0
NAMING_MAX_TOKENS = 1536

# make_llm() returns an object with generate(prompt, temperature=..., max_tokens=...) -> str.
LLMFactory = Callable[[], Any]

_INFLIGHT: set[str] = set()
_COOLDOWN_UNTIL: Dict[str, float] = {}
_STATE_LOCK = threading.Lock()


def _json_value(value: Any, default: Any) -> Any:
    if value is None or value == "":
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return default
    return value


def schedule_group_naming(
    background_tasks: Any, rows: Iterable[Mapping[str, Any]], *, make_llm: LLMFactory
) -> List[str]:
    """Queue naming for the fallback-named groups in ``rows``. Returns the queued group ids.

    The groups are reserved in ``_INFLIGHT`` here, when the task is queued, not when it starts. Repeated
    reads before the task runs therefore queue at most one naming per group.
    """
    if background_tasks is None:
        return []
    now = time.monotonic()
    with _STATE_LOCK:
        pending = []
        for row in rows:
            gid = str(row.get("group_id") or "").strip()
            if not gid or not needs_naming(row) or gid in _INFLIGHT:
                continue
            if _COOLDOWN_UNTIL.get(gid, 0.0) > now:
                continue
            pending.append(gid)
        pending = list(dict.fromkeys(pending))
        _INFLIGHT.update(pending)
    if not pending:
        return []
    try:
        background_tasks.add_task(name_groups, pending, make_llm=make_llm, reserved=True)
    except BaseException:
        with _STATE_LOCK:
            _INFLIGHT.difference_update(pending)
        raise
    return pending


def name_groups(group_ids: Sequence[str], *, make_llm: LLMFactory, reserved: bool = False) -> int:
    """Name the given fallback groups in batches. Returns how many groups received an LLM name.

    ``reserved`` is set by ``schedule_group_naming``, which already holds the in-flight reservation.
    A direct call takes it here and skips groups another call is naming.
    """
    with _STATE_LOCK:
        ids = list(dict.fromkeys(str(x).strip() for x in group_ids if x))
        if reserved:
            todo = ids
        else:
            todo = [g for g in ids if g not in _INFLIGHT]
            _INFLIGHT.update(todo)
    if not todo:
        return 0

    named = 0
    claimed: List[str] = []
    try:
        claimed = _claim(todo)
        if claimed:
            llm = make_llm()
            for batch in chunked(claimed, NAMING_BATCH_SIZE):
                try:
                    named += _name_batch(batch, llm)
                except Exception:  # one bad batch must not stop the others
                    logger.exception("Group naming failed for %d group(s); cooling down", len(batch))
                    _cool_down(batch)
    except Exception:  # background work never raises into the server
        logger.exception("Group naming stopped early")
        _cool_down(claimed)
    finally:
        _release(claimed)
        with _STATE_LOCK:
            _INFLIGHT.difference_update(todo)
    return named


def _claim(group_ids: Sequence[str]) -> List[str]:
    """Atomically claim fallback groups that no other worker holds (lease expires after CLAIM_LEASE_MINUTES)."""
    rows = fetch_all(
        f"UPDATE {S}.metric_view_candidates SET naming_claimed_at = NOW() "
        f"WHERE group_id = ANY(%s) AND naming_source = %s "
        f"AND (naming_claimed_at IS NULL OR naming_claimed_at < NOW() - INTERVAL '{CLAIM_LEASE_MINUTES} minutes') "
        f"RETURNING group_id",
        (list(group_ids), NAMING_SOURCE_FALLBACK),
    )
    return [str(r["group_id"]) for r in rows]


def _release(group_ids: Sequence[str]) -> None:
    ids = [g for g in group_ids if g]
    if not ids:
        return
    try:
        execute(
            f"UPDATE {S}.metric_view_candidates SET naming_claimed_at = NULL "
            f"WHERE group_id = ANY(%s) AND naming_source = %s",
            (ids, NAMING_SOURCE_FALLBACK),
        )
    except Exception:  # noqa: BLE001 - the lease expires on its own
        logger.warning("Could not release naming claims; they expire after %d minutes", CLAIM_LEASE_MINUTES)


def _cool_down(group_ids: Sequence[str]) -> None:
    until = time.monotonic() + NAMING_RETRY_SEC
    with _STATE_LOCK:
        for gid in group_ids:
            _COOLDOWN_UNTIL[gid] = until


def _name_batch(group_ids: Sequence[str], llm: Any) -> int:
    rows = fetch_all(
        f"SELECT group_id, source_tables, dimensions, measures, composed_components, example_sql "
        f"FROM {S}.metric_view_candidates WHERE group_id = ANY(%s)",
        (list(group_ids),),
    )
    groups = []
    for row in rows:
        groups.append(
            {
                "group_id": row.get("group_id"),
                "source_tables": _json_value(row.get("source_tables"), []),
                "dimensions": _json_value(row.get("dimensions"), []),
                "measures": _json_value(row.get("measures"), []),
                "composed_components": _json_value(row.get("composed_components"), {}),
                "example_sql": row.get("example_sql") or "",
            }
        )
    if not groups:
        _release(group_ids)
        return 0

    raw = llm.generate(build_naming_prompt(groups), temperature=0.0, max_tokens=NAMING_MAX_TOKENS)
    named = parse_naming_response(raw, groups)
    written = 0
    for gid, names in named.items():
        # Only a row that is still a fallback is written: a concurrent naming or discovery run wins.
        updated = fetch_all(
            f"UPDATE {S}.metric_view_candidates "
            f"SET display_name = %s, description = COALESCE(NULLIF(%s, ''), description), "
            f"naming_source = %s, naming_claimed_at = NULL "
            f"WHERE group_id = %s AND naming_source = %s "
            f"RETURNING group_id",
            (names["display_name"], names["description"], NAMING_SOURCE_LLM, gid, NAMING_SOURCE_FALLBACK),
        )
        written += len(updated)
    unnamed = [g for g in group_ids if g not in named]
    if unnamed:
        _cool_down(unnamed)
        _release(unnamed)
    logger.info("Named %d of %d fallback group(s) in this batch", written, len(group_ids))
    return written
