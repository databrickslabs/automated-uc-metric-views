"""Data-access gate: the caller's own token decides whether they may read source tables.

Generation, DDL and the stored definition run as the app service principal, so before any of them
the app checks, with the caller's OBO token, that the caller can read every source table the view
reads (stored sources, the mined SQL and every table in an edited YAML). Unity Catalog privileges,
row filters and column masks then apply to the check exactly as they do to a query.

The gate fails closed: an empty table set is refused, because "no tables" would mean "nothing to
check", not "allowed".
"""

from __future__ import annotations

import logging

from fastapi import HTTPException

from src.ddl_guard import DDLRejected, quote_fqn, split_identifier
from src.discovery_filters import with_probe_marker
from src.sql_executor import is_permission_error

logger = logging.getLogger(__name__)

ACCESS_REQUIREMENT = "SELECT on each source table and CAN_USE on the SQL warehouse"
_NOT_FOUND_MARKERS = ("NOT_FOUND", "TABLE_OR_VIEW_NOT_FOUND", "DOES NOT EXIST", "CANNOT BE FOUND")


def source_read_probe_sql(table: str) -> str:
    """Zero-row probe: planning and the privilege check run, no data is returned."""
    return with_probe_marker(f"SELECT 1 FROM {quote_fqn(table)} WHERE 1 = 0")


def _unique(tables) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for table in tables or []:
        name = str(table or "").strip()
        if not name or name.lower() in seen:
            continue
        seen.add(name.lower())
        out.append(name)
    return out


def _is_denied(exc: BaseException) -> bool:
    """Permission refusals, and tables the caller cannot see at all, count as denied."""
    if is_permission_error(exc):
        return True
    text = str(exc).upper()
    return any(marker in text for marker in _NOT_FOUND_MARKERS)


def _no_tables_403() -> HTTPException:
    return HTTPException(
        status_code=403,
        detail={
            "message": (
                "No source tables could be identified for this metric view, so your read access "
                "cannot be verified. Generate it from a query that names its source tables."
            ),
            "tables": [],
            "requirement": ACCESS_REQUIREMENT,
        },
    )


def _record_probe(on_statement, statement_id) -> None:
    """Hand a probe's statement id to the recorder (adoption excludes the app's own probes from usage)."""
    if on_statement is None or not statement_id:
        return
    try:
        on_statement(str(statement_id), "access_probe")
    except Exception as exc:  # noqa: BLE001 - a failed event write must not change the access decision
        logger.warning("access probe statement not recorded: %s", type(exc).__name__)


def enforce_source_read_access(tables, *, token: str, on_statement=None) -> list[str]:
    """Probe each source table with the caller's token; 403 lists the tables they cannot read.

    Raises 403 for an empty set (fail closed) and 400 for a name that is not catalog.schema.table.
    *on_statement*, when given, is called with ``(statement_id, "access_probe")`` for every probe that ran,
    including the ones that were refused: the warehouse still ran them with the caller's token.
    """
    from src.sql_executor import SQLExecutor

    from .auth import get_warehouse_id, get_workspace_host

    names = _unique(tables)
    if not names:
        raise _no_tables_403()
    for name in names:
        try:
            parts = split_identifier(name)
        except DDLRejected as exc:
            raise HTTPException(status_code=400, detail=f"Invalid source table name: {exc}") from exc
        if len(parts) != 3:
            raise HTTPException(
                status_code=400,
                detail=f"Source table {name!r} must be a three-part catalog.schema.table name",
            )
    probes = [(name, source_read_probe_sql(name)) for name in names]

    executor = SQLExecutor(get_workspace_host(), get_warehouse_id(), token)
    denied: list[str] = []
    for name, sql in probes:
        try:
            result = executor.execute(sql, wait_timeout="30s", row_limit=1)
        except Exception as exc:  # classified below
            _record_probe(on_statement, getattr(exc, "statement_id", None))
            if _is_denied(exc):
                denied.append(name)
                continue
            logger.warning("Access probe for %s failed: %s", name, type(exc).__name__)
            raise HTTPException(
                status_code=502,
                detail=f"Could not check your read access to {name}. Try again, or ask an app admin.",
            ) from exc
        _record_probe(on_statement, (result or {}).get("statement_id"))
    if denied:
        raise HTTPException(
            status_code=403,
            detail={
                "message": (
                    f"You cannot read {len(denied)} source table(s). "
                    f"Ask the owner for {ACCESS_REQUIREMENT}: {', '.join(denied)}"
                ),
                "tables": denied,
                "requirement": ACCESS_REQUIREMENT,
            },
        )
    return names
