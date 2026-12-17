"""Metric View Workflow: generate YAML, create, validate, finalize, rollback."""

import asyncio
import json
import logging
import os
import re
import sys
import threading
import time
import uuid
from collections import Counter
from typing import Any, Collection, cast

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse
from starlette.concurrency import run_in_threadpool

from ..access import ACCESS_REQUIREMENT, enforce_source_read_access
from ..auth import (
    caller_context,
    caller_context_or_none,
    caller_is_admin,
    caller_is_admin_or_false,
    current_user_token,
    get_app_bearer_token,
    get_serving_bearer_token,
    get_user_email,
    get_warehouse_id,
    get_workspace_host,
    require_admin,
    require_owner_or_admin,
)
from ..db import (
    ensure_measure_token_key_loaded,
    execute,
    fetch_all,
    fetch_one,
    fetch_val,
    insert_with_generated_id,
)
from ..group_naming import schedule_group_naming
from ..redact import (
    error_text_for,
    identity_view,
    mask_sql,
    new_error_id,
    redact_payload,
    redact_rows,
    restrict_fields,
)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

from src.consumption_profile import profile_for_non_admin
from src.ddl_guard import (
    MAX_DDL_BODY_BYTES,
    DDLFunctionRejected,
    DDLRejected,
    check_target,
    metric_view_doc_tables,
    owner_edit_document,
    parse_metric_view_ddl,
    quote_fqn,
    quote_identifier,
    quote_string_literal,
    render_metric_view_ddl,
    resolve_table_name,
    split_identifier,
    structural_edit_violations,
    tables_in_sql,
    with_create_target,
)
from src.discovery_filters import strip_probe_marker
from src.materialization_planner import plan_for_non_admin
from src.source_object_metadata import normalize_source_object_table_type

logger = logging.getLogger(__name__)
# Every workflow route computes or checks measure tokens (generate, validate, create, render), so each request
# first makes sure this process holds the token key. The check is a no-op once the key is installed.
router = APIRouter(dependencies=[Depends(ensure_measure_token_key_loaded)])

S = "automated_uc_metric_views"
METRIC_VIEW = "METRIC_VIEW"
# Generation type MATERIALIZED_VIEW (LLM-authored CREATE MATERIALIZED VIEW DDL) is never generated or executed.
# A row with it is refused, and only an admin can roll it back.
LEGACY_MATERIALIZED_VIEW = "MATERIALIZED_VIEW"
LEGACY_TYPE_MESSAGE = "only metric views are supported; regenerate as a metric view"
# Request body caps: generate is a small candidate or group reference; DDL edits carry a metric view.
GENERATE_BODY_LIMIT = 16 * 1024
# Validate, finalize, schedule and rollback carry only an id and a few words.
ACTION_BODY_LIMIT = 16 * 1024
DDL_BODY_LIMIT = MAX_DDL_BODY_BYTES


def _llm_primary_mode_from_env() -> str:
    raw = (os.getenv("LLM_PRIMARY_MODE") or "gateway").strip().lower()
    if raw in {"gateway", "serving"}:
        return raw
    logger.warning("Unknown LLM_PRIMARY_MODE=%r; defaulting to gateway", raw)
    return "gateway"


def _llm_gateway_url_from_env() -> str:
    return (os.getenv("LLM_GATEWAY_URL") or "").strip()


def _llm_gateway_model_from_env() -> str:
    return (os.getenv("LLM_GATEWAY_MODEL") or "").strip() or "system.ai.claude-opus-5-5"


def _llm_gateway_workspace_id_from_env() -> str | None:
    raw = (os.getenv("LLM_GATEWAY_WORKSPACE_ID") or "").strip()
    return raw or None


def _mv_stream_check_disconnect_enabled() -> bool:
    """If true, NDJSON streams exit early when ``request.is_disconnected()`` (can false-positive behind HTTP2/proxies). Default: off."""
    raw = os.getenv("MV_STREAM_CHECK_DISCONNECT", "").strip().lower()
    return raw in ("1", "true", "yes")


def _mv_stream_heartbeat_interval_sec() -> float:
    """Idle heartbeat cadence for NDJSON streams to avoid silent-proxy timeouts."""
    raw = os.getenv("MV_STREAM_HEARTBEAT_SEC", "").strip()
    if not raw:
        return 5.0
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return 5.0
    # Keep sensible bounds to avoid chatty logs or very sparse heartbeats.
    return max(1.0, min(val, 30.0))


def _mv_create_force_json_from_env() -> bool:
    """When true, ``POST /api/mv/create`` always returns JSON (ignores ``stream: true``) for proxy/diagnostics."""
    raw = os.getenv("AUMV_MV_CREATE_FORCE_JSON", "").strip().lower()
    return raw in ("1", "true", "yes")


def _resolve_text_gen_endpoint() -> tuple[str, str]:
    """Foundation Model API endpoint name for MV generation and where it came from."""
    env_ep = os.getenv("LLM_ENDPOINT", "").strip()
    if env_ep:
        return env_ep, "env_LLM_ENDPOINT"
    return "databricks-claude-opus-5-5", "code_default"


def _app_llm_client():
    """LLM client for app-side work (background group naming) on the app service principal."""
    from src.config import DatabricksConfig
    from src.llm_client import LLMClient

    return LLMClient(
        DatabricksConfig(
            workspace_url=get_workspace_host(),
            token=get_serving_bearer_token(),
            text_gen_endpoint=_resolve_text_gen_endpoint()[0],
            llm_primary_mode=_llm_primary_mode_from_env(),
            llm_gateway_url=_llm_gateway_url_from_env() or None,
            llm_gateway_model=_llm_gateway_model_from_env() or None,
            llm_gateway_workspace_id=_llm_gateway_workspace_id_from_env(),
            timeout=120,
        )
    )


def _schema_cache_max_age_hours() -> float:
    """Reuse schema cache rows from the same run, or recent rows within this TTL."""
    raw = os.getenv("AUMV_SCHEMA_CACHE_MAX_AGE_HOURS", "").strip()
    if not raw:
        return 168.0
    try:
        return max(1.0, float(raw))
    except (TypeError, ValueError):
        return 168.0


def _fetch_cached_spine_columns(
    spine_tables: list[str],
    *,
    preferred_run_id: str | None = None,
) -> tuple[dict[str, set], dict[str, dict[str, str]], dict[str, str]]:
    """Read cached UC table columns, types, and table_type from Lakebase."""
    triples: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    for fqn in spine_tables or []:
        parts = fqn.replace("`", "").replace('"', "").strip().split(".")
        if len(parts) != 3:
            continue
        triple = cast(tuple[str, str, str], tuple(p.lower() for p in parts))
        if triple not in seen:
            seen.add(triple)
            triples.append(triple)
    if not triples:
        return {}, {}, {}

    freshness_parts = []
    freshness_params: list[object] = []
    if preferred_run_id:
        freshness_parts.append("run_id = %s")
        freshness_params.append(preferred_run_id)
    freshness_parts.append("refreshed_at >= NOW() - (%s * INTERVAL '1 hour')")
    freshness_params.append(_schema_cache_max_age_hours())

    table_predicates = " OR ".join("(table_catalog = %s AND table_schema = %s AND table_name = %s)" for _ in triples)
    table_params: list[object] = []
    for catalog, schema, table in triples:
        table_params.extend([catalog, schema, table])

    rows = fetch_all(
        f"SELECT table_catalog, table_schema, table_name, column_names, column_types, table_type, run_id, refreshed_at "
        f"FROM {S}.uc_table_columns_cache "
        f"WHERE ({' OR '.join(freshness_parts)}) AND ({table_predicates})",
        tuple(freshness_params + table_params),
    )

    out: dict[str, set] = {}
    out_types: dict[str, dict[str, str]] = {}
    out_table_types: dict[str, str] = {}
    for row in rows:
        cols = row.get("column_names") or []
        if isinstance(cols, str):
            cols = json.loads(cols or "[]")
        col_types = row.get("column_types") or {}
        if isinstance(col_types, str):
            col_types = json.loads(col_types or "{}")
        table_type = normalize_source_object_table_type(row.get("table_type") or "")
        norm_fqn = ".".join(
            [
                str(row.get("table_catalog") or "").strip().lower(),
                str(row.get("table_schema") or "").strip().lower(),
                str(row.get("table_name") or "").strip().lower(),
            ]
        )
        if norm_fqn and table_type:
            out_table_types[norm_fqn] = table_type
        norm_cols = {str(c).strip().lower() for c in (cols or []) if str(c).strip()}
        if norm_fqn and norm_cols:
            out[norm_fqn] = norm_cols
            out_types[norm_fqn] = {
                str(k).strip().lower(): str(v).strip().lower() for k, v in (col_types or {}).items() if str(k).strip()
            }
    return out, out_types, out_table_types


_SAFE_IDENTIFIER = re.compile(r'^[a-zA-Z0-9_. -]+$')


# Any edit of a metric view's DDL (owner or admin, schedule or YAML) invalidates its earlier validation.
# A view that already exists in UC is re-created from the new DDL before it can be validated again, and a
# finalized view goes back to PREVIEWING.
_REVALIDATE_SQL = (
    "validation_status = NULL, validated_at = NULL, "
    "status = CASE WHEN status IN ('CREATED', 'VALIDATED', 'PARTIALLY_VALIDATED', 'VALIDATION_FAILED', 'NOT_VALIDATED', 'FINALIZED') "
    "THEN 'PREVIEWING' ELSE status END, "
    # Every edit counts as a write, so a preview that its owner keeps editing does not age out of its name.
    "status_changed_at = NOW()"
)


def _validate_identifier(name: str, label: str) -> str:
    """Validate that a string is safe to use as a SQL identifier (catalog.schema.name)."""
    if not name or not _SAFE_IDENTIFIER.match(name):
        raise ValueError(f"Invalid {label}: {name!r}")
    return name


async def _read_json_capped(request: Request, limit: int) -> dict:
    """The JSON object in the request body.

    415 unless the Content-Type is application/json (a cross-site HTML form cannot send it). The body is read
    chunk by chunk and refused with 413 as soon as the running total passes ``limit`` bytes, so an oversized
    body is never buffered past the limit or decoded.
    """
    media_type = (request.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
    if media_type != "application/json":
        raise HTTPException(415, "Request Content-Type must be application/json")
    raw = bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw) > limit:
            raise HTTPException(413, f"Request body is larger than {limit // 1024} KB")
    if not raw.strip():
        return {}
    try:
        body = json.loads(bytes(raw))
    except ValueError as exc:
        raise HTTPException(400, "Request body must be JSON") from exc
    if not isinstance(body, dict):
        raise HTTPException(400, "Request body must be a JSON object")
    return body


def _maybe_redact(rows: list, request: Request) -> list:
    """Non-admins get literal-masked SQL and no infrastructure detail; admins get the stored payload."""
    return rows if caller_is_admin_or_false(request) else redact_rows(rows)


def _for_caller(request: Request, payload):
    """Admins get the payload as stored; everyone else gets it with infrastructure and literals removed."""
    return payload if caller_is_admin_or_false(request) else redact_payload(payload)


def _group_rows_for_caller(rows: list, request: Request) -> list:
    """Groups carry the shared metric view YAML: admins see it, other users get the group without it.
    The consumption profile keeps its counts and histograms for everyone; consumer pseudonyms and the
    periodic source ids are admin only (see profile_for_non_admin)."""
    admin = caller_is_admin_or_false(request)
    out = []
    for r in _maybe_redact(rows, request):
        r = restrict_fields(r, ("metric_view_yaml",), allowed=admin)
        if not admin and "consumption_profile" in r:
            r = {**r, "consumption_profile": profile_for_non_admin(r["consumption_profile"])}
        out.append(r)
    return out


def _output_catalog_schema() -> tuple:
    """Configured output catalog and schema: the only place metric views may be created."""
    from ..discovery_job_params import NOTEBOOK_PARAM_DEFAULTS

    rows = (
        fetch_all(f"SELECT key, value FROM {S}.discovery_config WHERE key IN ('output_catalog', 'output_schema')") or []
    )
    values = {str(r.get("key")): str(r.get("value") or "").strip() for r in rows}
    return (
        values.get("output_catalog") or NOTEBOOK_PARAM_DEFAULTS["output_catalog"],
        values.get("output_schema") or NOTEBOOK_PARAM_DEFAULTS["output_schema"],
    )


def _default_catalog_schema() -> tuple:
    """discovery_config default_catalog / default_schema: how mined SQL resolves short table names."""
    rows = (
        fetch_all(f"SELECT key, value FROM {S}.discovery_config WHERE key IN ('default_catalog', 'default_schema')")
        or []
    )
    values = {str(r.get("key")): str(r.get("value") or "").strip() for r in rows}
    return values.get("default_catalog", ""), values.get("default_schema", "")


def _stored_source_tables(group_id, candidate_id) -> list:
    """Every table the SP would read for this group or candidate, fully qualified.

    Covers the stored source list, the J:table features of the group and of every member pattern,
    and every table the mined SQL references. Raises DDLRejected for a name it cannot resolve.
    """
    default_catalog, default_schema = _default_catalog_schema()
    names: list = []
    features: list = []
    sqls: list = []
    if group_id:
        grp = fetch_one(
            f"SELECT source_tables, join_features, example_sql, member_pattern_ids "
            f"FROM {S}.metric_view_candidates WHERE group_id = %s ORDER BY id DESC LIMIT 1",
            (group_id,),
        )
        if not grp:
            raise HTTPException(404, "Metric view group not found")
        names += _json_field(grp, "source_tables")
        features += _json_field(grp, "join_features")
        sqls.append(str(grp.get("example_sql") or ""))
        member_ids = [str(m) for m in _json_field(grp, "member_pattern_ids") if str(m or "").strip()]
        if member_ids:
            placeholders = ", ".join(["%s"] * len(member_ids))
            members = (
                fetch_all(
                    f"SELECT full_features, feature_path, example_sql FROM {S}.mv_candidates "
                    f"WHERE pattern_id IN ({placeholders})",
                    tuple(member_ids),
                )
                or []
            )
            for member in members:
                features += _json_field(member, "full_features") + _json_field(member, "feature_path")
                sqls.append(str(member.get("example_sql") or ""))
    elif candidate_id:
        cand = fetch_one(
            f"SELECT full_features, feature_path, example_sql FROM {S}.mv_candidates WHERE id = %s",
            (candidate_id,),
        )
        if not cand:
            raise HTTPException(404, "Candidate not found")
        features += _json_field(cand, "full_features") + _json_field(cand, "feature_path")
        sqls.append(str(cand.get("example_sql") or ""))
    else:
        return []

    tables = [
        resolve_table_name(n, default_catalog=default_catalog, default_schema=default_schema)
        for n in names
        if str(n or "").strip()
    ]
    for feature in features:
        if isinstance(feature, str) and feature.startswith("J:table(") and feature.endswith(")"):
            tables.append(
                resolve_table_name(
                    feature[len("J:table(") : -1],
                    default_catalog=default_catalog,
                    default_schema=default_schema,
                )
            )
        elif isinstance(feature, str) and feature.startswith("J:join("):
            # The right side of a mined join is a table the SP reads. Fail closed when it cannot be
            # parsed or resolved (for example ON-only or "?" placeholders): DDLRejected -> 403 upstream.
            join_match = re.match(r"^J:join\(([^,]+),([^,]+),ON:(.*)\)$", feature.strip())
            if not join_match:
                raise DDLRejected("a join feature does not parse, so the table it joins cannot be checked")
            tables.append(
                resolve_table_name(
                    join_match.group(2).strip(),
                    default_catalog=default_catalog,
                    default_schema=default_schema,
                )
            )
    for sql in sqls:
        tables += tables_in_sql(sql, default_catalog=default_catalog, default_schema=default_schema)
    return list(dict.fromkeys(tables))


def _generation_source_tables(group_id, candidate_id) -> list:
    """Source tables that generate or create would read under the SP (input to the caller's access gate).

    Fails closed: a table the app cannot identify is a 403 with the reason, never a silent skip.
    """
    try:
        return _stored_source_tables(group_id, candidate_id)
    except DDLRejected as exc:
        raise HTTPException(
            status_code=403,
            detail={
                "message": f"Your read access cannot be verified: {exc}.",
                "tables": [],
                "requirement": ACCESS_REQUIREMENT,
            },
        ) from exc


def _access_probe_recorder(mv_status_id=None):
    """Records each access probe as an ``access_probe`` statement event (no status id before generation)."""

    def record(statement_id: str, phase: str) -> None:
        _record_mv_statement_event(
            mv_status_id=mv_status_id,
            mv_name="",
            phase=phase,
            statement_id=statement_id,
            statement_kind="access_probe",
        )

    return record


def _enforce_mv_source_access(request: Request, *, group_id, candidate_id, edited_doc=None, mv_status_id=None) -> list:
    """Caller-token gate over every table the SP will read: the stored sources and any edited YAML's
    source and join tables. Runs before any SP statement, so a refusal reveals nothing about the SP's view."""
    tables = list(_generation_source_tables(group_id, candidate_id))
    if edited_doc is not None:
        try:
            tables += metric_view_doc_tables(edited_doc)
        except DDLRejected as exc:
            raise HTTPException(
                400,
                detail=f"Refusing to run this DDL: {_ddl_refusal(exc, is_admin=caller_is_admin_or_false(request))}",
            ) from exc
    return enforce_source_read_access(
        tables,
        token=current_user_token(request),
        on_statement=_access_probe_recorder(mv_status_id),
    )


def _require_group_owner_or_admin(request: Request, group_id) -> None:
    """The group's metric view YAML is shared: only the user who last generated it, or an admin, replaces it."""
    latest = fetch_one(
        f"SELECT created_by FROM {S}.mv_status WHERE group_id = %s ORDER BY id DESC LIMIT 1",
        (group_id,),
    )
    if not latest:
        return
    ctx = caller_context(request)
    owner = str(latest.get("created_by") or "").strip().lower()
    if ctx.is_admin or (owner and owner in ctx.identities):
        return
    raise HTTPException(
        403,
        detail="This metric view group was last generated by another user. Only that user or an app admin can regenerate it.",
    )


# --- View name ownership ------------------------------------------------------------------------
#
# A metric view name belongs to one live row (any status but REJECTED) and to the Unity Catalog
# object of that name. Generation picks a free name; create refuses a name another row or an
# untracked object holds; rollback drops an object only when this row created it.

# Statuses in which this row has created its object (the object may exist in Unity Catalog).
CREATED_STATUSES = frozenset(
    {"CREATED", "VALIDATED", "PARTIALLY_VALIDATED", "FINALIZED", "VALIDATION_FAILED", "NOT_VALIDATED"}
)
NAME_SUFFIX_LIMIT = 50


# A preview (PREVIEWING or GENERATION_FAILED) that has not been written for this many days no longer reserves its
# name, so abandoned previews cannot exhaust the name suffixes of a popular view. Its name is still checked against
# Unity Catalog before a create, so an object that exists is never overwritten. The last write is the later of
# created_at and status_changed_at: a row that was moved into a preview state long after it was created (a failed
# generation, an edit sent back to PREVIEWING) reserves its name from that move, not from its creation.
PREVIEW_NAME_RESERVATION_DAYS = 7
_STALE_PREVIEW_SQL = (
    "(status IN ('PREVIEWING', 'GENERATION_FAILED') "
    "AND GREATEST(created_at, COALESCE(status_changed_at, created_at)) < NOW() - make_interval(days => %s))"
)


def _active_rows_named(mv_name: str, *, exclude_id=None) -> list:
    """Live mv_status rows (not REJECTED, not a stale preview) that use this view name, case-insensitively."""
    sql = (
        f"SELECT id, status FROM {S}.mv_status "
        "WHERE lower(mv_name) = lower(%s) AND COALESCE(status, '') <> 'REJECTED' "
        f"AND NOT {_STALE_PREVIEW_SQL}"
    )
    params: tuple = (mv_name, PREVIEW_NAME_RESERVATION_DAYS)
    if exclude_id is not None:
        sql += " AND id <> %s"
        params = (mv_name, PREVIEW_NAME_RESERVATION_DAYS, exclude_id)
    return fetch_all(sql, params) or []


# Live preview rows (PREVIEWING or GENERATION_FAILED) per candidate or group, across all users. A caller
# who already has one regenerates into it; a new row beyond this cap is refused with 429.
PREVIEW_ROWS_PER_CANDIDATE_LIMIT = 10
_LIVE_PREVIEW_STATUSES_SQL = "('PREVIEWING', 'GENERATION_FAILED')"


def _preview_row_key(candidate_id, group_id) -> tuple:
    """SQL predicate and params that select the mv_status rows of one candidate or group."""
    if group_id:
        return "group_id = %s", (group_id,)
    return "candidate_id = %s", (candidate_id,)


def _own_preview_row(candidate_id, group_id, user_email) -> dict | None:
    """The caller's own live preview row for this candidate or group (regeneration reuses it)."""
    clause, params = _preview_row_key(candidate_id, group_id)
    return fetch_one(
        f"SELECT id, mv_name FROM {S}.mv_status WHERE {clause} AND created_by = %s "
        f"AND status IN {_LIVE_PREVIEW_STATUSES_SQL} ORDER BY id DESC LIMIT 1",
        (*params, user_email),
    )


# One user's live previews across all candidates and groups. Without this a single user could fill the name
# suffixes of every popular view. Regenerating an existing preview adds no row, so it is never refused here.
PREVIEW_ROWS_PER_USER_LIMIT = 25


def _check_preview_row_cap(candidate_id, group_id, user_email=None) -> None:
    """Refuse a new preview row once the candidate or group, or the caller, already has the live-preview cap."""
    clause, params = _preview_row_key(candidate_id, group_id)
    row = (
        fetch_one(
            f"SELECT COUNT(*) AS n FROM {S}.mv_status WHERE {clause} AND status IN {_LIVE_PREVIEW_STATUSES_SQL}",
            params,
        )
        or {}
    )
    if int(row.get("n") or 0) >= PREVIEW_ROWS_PER_CANDIDATE_LIMIT:
        raise HTTPException(
            429,
            f"This candidate already has {PREVIEW_ROWS_PER_CANDIDATE_LIMIT} live previews across users. "
            "Finalize, reject or discard an existing preview before generating again.",
        )
    if user_email:
        user_row = (
            fetch_one(
                f"SELECT COUNT(*) AS n FROM {S}.mv_status WHERE created_by = %s "
                f"AND status IN {_LIVE_PREVIEW_STATUSES_SQL}",
                (user_email,),
            )
            or {}
        )
        if int(user_row.get("n") or 0) >= PREVIEW_ROWS_PER_USER_LIMIT:
            raise HTTPException(
                429,
                f"You already have {PREVIEW_ROWS_PER_USER_LIMIT} live metric view previews across candidates and "
                "groups. Finalize, reject or discard some of them before generating again.",
            )


def _uc_object_exists(executor, fqn: str) -> bool:
    """True when Unity Catalog already has a table, view or metric view with this three-part name.

    Raises when the lookup itself fails; callers treat a failed lookup as taken.
    """
    catalog, schema, name = split_identifier(fqn)
    result = executor.execute(
        f"SELECT 1 FROM {quote_identifier(catalog)}.information_schema.tables "
        f"WHERE lower(table_schema) = lower({quote_string_literal(schema)}) "
        f"AND lower(table_name) = lower({quote_string_literal(name)}) LIMIT 1"
    )
    rows = (result or {}).get("result", {}).get("data_array", []) or []
    return bool(rows)


def _row_created_object(mv: dict) -> bool:
    """True when this row created the view. Its status says so, or the activity log records the creation.

    The status alone is not enough: a DDL edit moves a created row back to PREVIEWING while the view
    it created still exists under the same name.
    """
    if str(mv.get("status") or "").strip().upper() in CREATED_STATUSES:
        return True
    created = fetch_val(
        f"SELECT COUNT(*) FROM {S}.activity_log "
        "WHERE event_type = 'MV_CREATED' AND entity_type = 'mv_status' AND entity_id = %s",
        (mv.get("id"),),
    )
    return bool(created)


# A create claims its row: status CREATING and status_changed_at = now. Another create that finds a live claim
# gets 409. A claim older than the window is an abandoned create (its worker died), so a new create may take it.
CREATE_CLAIM_WINDOW_MINUTES = 30
CREATE_IN_PROGRESS_MESSAGE = (
    "This metric view is already being created. Wait for that create to finish, then check its status."
)


def _create_claim_is_live(mv_status_id) -> bool:
    """True while a create's claim on this row is inside the claim window."""
    return bool(
        fetch_val(
            f"SELECT 1 FROM {S}.mv_status WHERE id = %s AND status = 'CREATING' "
            "AND status_changed_at IS NOT NULL AND status_changed_at > NOW() - make_interval(mins => %s)",
            (mv_status_id, CREATE_CLAIM_WINDOW_MINUTES),
        )
    )


def _claim_mv_for_create(mv_status_id) -> bool:
    """Mark the row CREATING unless another create holds a live claim on it. False when refused."""
    claimed = fetch_val(
        f"UPDATE {S}.mv_status SET status = 'CREATING', status_changed_at = NOW() WHERE id = %s "
        "AND NOT (status = 'CREATING' AND status_changed_at IS NOT NULL "
        "AND status_changed_at > NOW() - make_interval(mins => %s)) RETURNING id",
        (mv_status_id, CREATE_CLAIM_WINDOW_MINUTES),
    )
    return claimed is not None


def _refuse_name_taken_for_create(executor, mv: dict) -> None:
    """Refuse the create (409) when another live row holds the name, or when an object of that name
    exists that this row did not create. Runs before any statement that creates or replaces the view."""
    name = str(mv.get("mv_name") or "")
    if _active_rows_named(name, exclude_id=mv.get("id")):
        raise HTTPException(
            409,
            f"Another metric view already uses the name {name}. Generate this view again to get a free name.",
        )
    owned = _row_created_object(mv)
    try:
        exists = _uc_object_exists(executor, name)
    except Exception as exc:  # an unverified name is refused, never overwritten
        error_id = new_error_id()
        logger.warning("Name lookup failed for %s error_id=%s: %s", name, error_id, exc)
        raise HTTPException(
            409,
            f"Could not confirm that {name} is free. Try again later. (error_id {error_id})",
        ) from exc
    if exists and not owned:
        raise HTTPException(
            409,
            f"A Unity Catalog object named {name} already exists and is not tracked by this metric view. "
            "Generate this view again to get a free name.",
        )


def _free_view_name(executor, mv_name: str, own_row_id=None) -> str:
    """``mv_name`` when no live row and no UC object uses it, else the first ``_N`` suffix (N from 2)
    that is free. A failed UC lookup counts as taken, so a name that was not checked is never handed out.
    *own_row_id* is the caller's preview row being regenerated: its own name does not count as taken."""
    for attempt in range(1, NAME_SUFFIX_LIMIT + 1):
        candidate = mv_name if attempt == 1 else f"{mv_name}_{attempt}"
        if _active_rows_named(candidate, exclude_id=own_row_id):
            continue
        try:
            if not _uc_object_exists(executor, candidate):
                return candidate
        except Exception:  # noqa: BLE001 - try the next suffix
            logger.warning("Name lookup failed for %s; trying the next name", candidate)
    raise HTTPException(409, f"No free metric view name near {mv_name}. Choose a different name.")


def _free_view_name_and_ddl(executor, mv_name: str, ddl: str, own_row_id=None) -> tuple:
    """The free name and the DDL retargeted to it (the YAML body is unchanged)."""
    free = _free_view_name(executor, mv_name, own_row_id)
    if free == mv_name:
        return mv_name, ddl
    try:
        return free, with_create_target(ddl, free)
    except DDLRejected as exc:
        raise HTTPException(422, f"Refusing to run this DDL: {exc}") from exc


def _one_to_many_rejected(ddl: str, err: Exception) -> bool:
    """True when CREATE failed on a one_to_many join: the DDL declares one, and the error names the cardinality."""
    from src.metric_view_generator import ddl_has_one_to_many

    return bool(re.search(r"one_to_many|one-to-many|cardinality", str(err), re.IGNORECASE)) and ddl_has_one_to_many(ddl)


def _check_create_ddl(mv: dict, ddl: str, *, is_admin: bool = False):
    """Refuse DDL the SP must not run: wrong target, outside the output schema, or malformed YAML.

    Returns the parsed metric view document.
    """
    catalog, schema = _output_catalog_schema()
    try:
        check_target(ddl, mv_name=str(mv.get("mv_name") or ""), output_catalog=catalog, output_schema=schema)
        parsed = parse_metric_view_ddl(ddl)
        metric_view_doc_tables(parsed.doc, planner_config=_planner_config())
        return parsed
    except DDLRejected as exc:
        raise HTTPException(400, detail=f"Refusing to run this DDL: {_ddl_refusal(exc, is_admin=is_admin)}") from exc


def _planner_config() -> dict:
    """Planner caps (refreshes per day, materializations) from the discovery configuration."""
    rows = fetch_all(f"SELECT key, value FROM {S}.discovery_config")
    return {r["key"]: r["value"] for r in rows}


def _parsed_doc(ddl) -> dict | None:
    """Parsed YAML of a stored metric view DDL, or None when it is missing or no longer parses."""
    if not ddl:
        return None
    try:
        return parse_metric_view_ddl(str(ddl)).doc
    except DDLRejected:
        return None


def _stored_doc(mv: dict) -> dict | None:
    return _parsed_doc(mv.get("ddl"))


DDL_REFUSAL_GENERIC = "A function in this metric view is not allowed. Ask an app admin for the details."


def _ddl_refusal(exc: DDLRejected, *, is_admin: bool) -> str:
    """The text a caller gets for a refused DDL. A refusal that names a function (the allowlist) is admin detail."""
    if isinstance(exc, DDLFunctionRejected):
        return str(error_text_for(str(exc), is_admin=is_admin, generic=DDL_REFUSAL_GENERIC))
    return str(exc)


def _owner_metadata_ddl(mv: dict, submitted_ddl: str, *, catalog: str, schema: str) -> str:
    """The DDL an owner's edit produces: the stored statement with only the submitted metadata applied.

    Expressions in the submitted body are never used, whether they are masked ``?`` text or changed SQL.
    The submitted target must still be the registered view. Anything structural other than removals is 403.
    """
    stored = _stored_doc(mv)
    if stored is None:
        raise HTTPException(403, "structural changes need an admin; regenerate the view instead")
    mv_name = str(mv.get("mv_name") or "")
    try:
        submitted = parse_metric_view_ddl(submitted_ddl)
        check_target(submitted_ddl, mv_name=mv_name, output_catalog=catalog, output_schema=schema)
        merged, reasons = owner_edit_document(stored, submitted.doc)
    except DDLRejected as exc:
        raise HTTPException(400, _ddl_refusal(exc, is_admin=False)) from exc
    if reasons:
        logger.info("Owner edit refused as structural: %s", "; ".join(reasons[:5]))
        raise HTTPException(403, "structural changes need an admin; regenerate the view instead")
    return render_metric_view_ddl(str(mv.get("ddl") or ""), merged)


def _require_metadata_only_edit(baseline_doc: dict | None, edited_doc: dict) -> None:
    """Owners may change agent metadata and remove fields only; anything structural needs an admin."""
    if baseline_doc is None:
        raise HTTPException(403, "structural changes need an admin; regenerate the view instead")
    reasons = structural_edit_violations(baseline_doc, edited_doc)
    if reasons:
        logger.info("Owner edit refused as structural: %s", "; ".join(reasons[:5]))
        raise HTTPException(403, "structural changes need an admin; regenerate the view instead")


def _doc_source_tables(doc: dict) -> list:
    """Source and join tables of an edited YAML: three-part names only, plain expressions only."""
    try:
        return metric_view_doc_tables(doc)
    except DDLRejected as exc:
        raise HTTPException(400, detail=f"Refusing to run this DDL: {exc}") from exc


def _verify_edited_binding(executor, doc: dict):
    """Bind the edited YAML's column references against Unity Catalog before the SP executes it.

    The skeleton check above validates what was generated; this one validates what will run.
    Returns the compile probe for the edited YAML.
    """
    import copy

    from src.metric_view_generator import _validate_column_bindings, build_compile_probe_sql, resolve_spine_columns

    names = sorted({t.lower() for t in _doc_source_tables(doc)})
    if not names:
        raise HTTPException(400, detail="The metric view YAML must name a source table.")
    cached_columns, cached_types, _ = _fetch_cached_spine_columns(names)
    column_types: dict = {}
    catalog_columns = resolve_spine_columns(
        executor,
        names,
        cached_columns=cached_columns,
        cached_column_types=cached_types,
        column_types_out=column_types,
    )
    missing = [t for t in names if t not in catalog_columns]
    if missing:
        raise HTTPException(
            status_code=400,
            detail={
                "message": "Source tables not found in Unity Catalog: " + ", ".join(missing),
                "missing_tables": missing,
            },
        )
    _cleaned, removed = _validate_column_bindings(
        copy.deepcopy(doc),
        None,
        None,
        names,
        catalog_columns,
        column_types,
        allow_unresolved_without_catalog=False,
    )
    if removed:
        raise HTTPException(
            status_code=400,
            detail={
                "message": "Some fields reference columns that do not exist in their source tables.",
                "removed_fields": [str(r) for r in removed],
            },
        )
    return build_compile_probe_sql(doc)


def _consumer_principals(creator: str) -> list:
    raw = fetch_val(f"SELECT value FROM {S}.discovery_config WHERE key = 'consumer_principals'") or ""
    out, seen = [], set()
    for item in [creator, *str(raw).split(",")]:
        name = str(item or "").strip()
        if not name or name.lower() in ("unknown", "none") or any(ord(ch) < 32 for ch in name):
            continue
        if name.lower() in seen:
            continue
        seen.add(name.lower())
        out.append(name)
    return out


BROAD_CONSUMER_GROUPS = ("account users", "users")


def _broad_consumer_warnings(principals) -> list:
    """Governance warnings for broad consumer groups. They are reported with the create response and never block it."""
    out = []
    for principal in principals:
        name = str(principal or "").strip()
        if name.lower() in BROAD_CONSUMER_GROUPS:
            out.append(
                {
                    "code": "BROAD_CONSUMER_GROUP",
                    "principal": name,
                    "message": (
                        "Consumers granted SELECT read the view with the owner's rights (the app service principal): "
                        f"every member of {name} can read all source rows the view exposes."
                    ),
                }
            )
    return out


def _grant_consumer_access(executor, mv: dict, *, creator: str, include_error_detail: bool = True) -> dict:
    """GRANT SELECT on the new view to its creator and configured principals.

    Metric views read their sources with the view owner's (the SP's) privileges, so consumers
    only need SELECT on the view itself. A failed grant is recorded as a diagnostic and does not
    fail the create. The warehouse error text is returned only when ``include_error_detail`` is
    set (app admins); other callers get a generic reason.
    """
    target = quote_fqn(str(mv.get("mv_name") or ""))
    granted, failed = [], []
    for principal in _consumer_principals(creator):
        try:
            executor.execute(
                f"GRANT SELECT ON VIEW {target} TO {quote_identifier(principal)}",
                wait_timeout="30s",
                row_limit=1,
            )
            granted.append(principal)
        except Exception as exc:  # noqa: BLE001 - recorded, never raised
            failed.append({"principal": principal, "error": str(exc)[:300]})
    if failed:
        summary = f"Consumer GRANT failed for {len(failed)} principal(s); the view was created."
        _insert_mv_generation_diagnostic(
            {
                # severity "error" is what should_persist_diagnostics keys on; without it the failure is dropped.
                "severity": "error",
                "failure_code": "CONSUMER_GRANT_FAILED",
                "user_summary": summary,
                "hints": ["Grant SELECT on the view to these principals, or fix consumer_principals."],
                "technical": {"failed": failed, "mv_name": mv.get("mv_name")},
            },
            stage="CONSUMER_GRANT",
            group_id=mv.get("group_id"),
            mv_status_id=mv.get("id"),
            candidate_id=mv.get("candidate_id"),
            example_sql_snapshot=None,
            user_email=creator,
        )
        _log_activity("MV_GRANT_FAILED", "mv_status", mv.get("id"), summary, creator)
    if not include_error_detail:
        # Non-admins see only their own principal (the creator) and a generic reason; other principals stay internal.
        own = str(creator or "").strip().lower()
        granted = [p for p in granted if p.lower() == own]
        failed = [
            {"principal": item["principal"], "error": "The GRANT was refused. Ask an app admin for the details."}
            for item in failed
            if str(item["principal"]).lower() == own
        ]
    return {"granted": granted, "failed": failed}


def _log_activity(event_type: str, entity_type: str, entity_id: int | None, message: str, user: str = ""):
    insert_with_generated_id(
        f"{S}.activity_log",
        f"INSERT INTO {S}.activity_log (id, event_type, entity_type, entity_id, message, user_email) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (event_type, entity_type, entity_id, message, user),
    )


def _insert_mv_generation_diagnostic(
    diagnostics: dict,
    *,
    stage: str,
    group_id,
    mv_status_id,
    candidate_id,
    example_sql_snapshot,
    user_email: str,
) -> None:
    """Persist structured MV failure/degradation to Lakebase for retry workflows."""
    if not diagnostics:
        return
    try:
        from src.mv_diagnostics import diagnostics_row_for_insert, should_persist_diagnostics

        if not should_persist_diagnostics(diagnostics):
            return
        tup = diagnostics_row_for_insert(
            diagnostics,
            stage=stage,
            group_id=group_id,
            mv_status_id=mv_status_id,
            candidate_id=candidate_id,
            example_sql_snapshot=example_sql_snapshot,
            created_by=user_email or "",
        )
        insert_with_generated_id(
            f"{S}.mv_generation_diagnostics",
            f"INSERT INTO {S}.mv_generation_diagnostics "
            "(id, group_id, mv_status_id, candidate_id, stage, failure_code, user_summary, "
            "hints, technical, example_sql_snapshot, created_by) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s)",
            tup,
        )
    except Exception as ex:  # noqa: BLE001 - a diagnostics row is best effort
        logger.warning("mv_generation_diagnostics insert failed: %s", ex)


def _record_mv_statement_event(
    *,
    mv_status_id: int | None,
    mv_name: str,
    phase: str,
    statement_id: str = "",
    statement_kind: str = "",
) -> None:
    statement_id = str(statement_id or "")
    if not statement_id:
        return
    existing = None
    existing = fetch_one(
        f"SELECT id FROM {S}.mv_statement_events "
        "WHERE mv_status_id = %s AND phase = %s AND statement_id = %s "
        "ORDER BY id DESC LIMIT 1",
        (mv_status_id, phase, statement_id),
    )

    if existing:
        execute(
            f"UPDATE {S}.mv_statement_events SET mv_name = %s, statement_kind = %s WHERE id = %s",
            (
                mv_name,
                statement_kind,
                existing["id"],
            ),
        )
        return

    insert_with_generated_id(
        f"{S}.mv_statement_events",
        f"INSERT INTO {S}.mv_statement_events "
        "(id, mv_status_id, mv_name, phase, statement_id, statement_kind) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (
            mv_status_id,
            mv_name,
            phase,
            statement_id,
            statement_kind,
        ),
    )


def _join_cardinality_mode() -> str:
    """join_cardinality_check from Lakebase discovery_config: strict (default), warn, or off."""
    from src.join_cardinality import normalize_cardinality_mode

    try:
        raw = fetch_val(f"SELECT value FROM {S}.discovery_config WHERE key = 'join_cardinality_check'")
    except Exception as exc:  # noqa: BLE001 - a config read failure falls back to the strict default
        logger.warning("join_cardinality_check read failed, using strict: %s", exc)
        raw = None
    return normalize_cardinality_mode(raw)


def _record_cardinality_warnings(gen, *, group_id, candidate_id) -> None:
    """warn mode: persist each join cardinality warning as a GENERATE diagnostic (non-blocking)."""
    for warning in getattr(gen, "last_cardinality_warnings", None) or []:
        _insert_mv_generation_diagnostic(
            {
                "failure_code": warning.get("code"),
                "severity": "warning",
                "user_summary": warning.get("detail"),
                "technical": {"join_cardinality": warning},
            },
            stage="GENERATE",
            group_id=group_id,
            mv_status_id=None,
            candidate_id=candidate_id,
            example_sql_snapshot="",
            user_email="system",
        )


def _json_field(row: dict, key: str) -> list:
    val = row.get(key, [])
    if isinstance(val, str):
        return json.loads(val or "[]")
    return val if isinstance(val, list) else []


def _json_field_dict(row: dict, key: str) -> dict:
    val = row.get(key) or {}
    if isinstance(val, str):
        return json.loads(val or "{}")
    return val if isinstance(val, dict) else {}


def _normalize_generation_type(raw: str | None) -> str:
    """The only generation type the app creates is a UC metric view. Anything else is refused."""
    val = str(raw or "").strip().upper()
    if val in ("", "AUTO", "MV", METRIC_VIEW):
        return METRIC_VIEW
    if val == LEGACY_MATERIALIZED_VIEW:
        raise HTTPException(400, "generation_type MATERIALIZED_VIEW is not supported")
    raise HTTPException(400, f"generation_type {val} is not supported")


def _refuse_legacy_row(mv: dict) -> None:
    """Refuse create and DDL edits for a MATERIALIZED_VIEW row. Only an admin can roll it back."""
    if str(mv.get("generation_type") or "").strip().upper() == LEGACY_MATERIALIZED_VIEW:
        raise HTTPException(409, LEGACY_TYPE_MESSAGE)


def _publish_uc_tags(
    executor,
    mv_name: str,
    uc_tags: dict,
    description: str,
):
    """Attach UC tags and comment to a finalized asset. Best-effort."""
    _validate_identifier(mv_name, "mv_name")
    if description:
        try:
            executor.execute(f"COMMENT ON TABLE {quote_fqn(mv_name)} IS {quote_string_literal(description)}")
        except Exception as e:  # noqa: BLE001 - metadata is best effort; the view exists either way
            logger.warning("Failed to set comment on %s: %s", mv_name, e)

    for key, value in uc_tags.items():
        _validate_identifier(key, "tag key")
        try:
            safe_key = quote_string_literal(key)
            safe_val = quote_string_literal(value)
            executor.execute(f"ALTER VIEW {quote_fqn(mv_name)} SET TAGS ({safe_key} = {safe_val})")
        except Exception as e:  # noqa: BLE001 - metadata is best effort; the view exists either way
            logger.warning("Failed to set tag %s on %s: %s", key, mv_name, e)


@router.get("/metric-views")
def list_metric_view_candidates(
    request: Request,
    background_tasks: BackgroundTasks,
    run_id: str | None = None,
    pipeline_id: int | None = None,
    include_covered: bool = False,
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    groups = f"{S}.metric_view_candidates g JOIN {S}.pipeline_candidates m ON m.kind = 'group' AND m.candidate_key = g.group_id"
    if run_id:
        # The groups the run saw: its pipeline's memberships last seen in that run.
        total = fetch_val(f"SELECT COUNT(*) FROM {groups} WHERE m.last_seen_run_id = %s", (run_id,)) or 0
        rows = fetch_all(
            f"SELECT g.* FROM {groups} WHERE m.last_seen_run_id = %s "
            f"ORDER BY g.total_impact DESC, g.total_frequency DESC, g.group_id ASC "
            f"LIMIT %s OFFSET %s",
            (run_id, limit, offset),
        )
    elif pipeline_id is not None:
        # One pipeline's groups: archived from that pipeline's view, covered or invalid from the group itself, and
        # ranked by that pipeline's metrics.
        state_filter = (
            ""
            if include_covered
            else "AND m.state != 'ARCHIVED' AND g.group_state NOT IN ('COVERED', 'INVALID') "
            "AND COALESCE(g.status, 'SUGGESTED') != 'GENERATION_FAILED'"
        )
        total = fetch_val(f"SELECT COUNT(*) FROM {groups} WHERE m.pipeline_id = %s {state_filter}", (pipeline_id,)) or 0
        rows = fetch_all(
            f"SELECT g.* FROM {groups} WHERE m.pipeline_id = %s {state_filter} "
            f"ORDER BY m.total_impact DESC NULLS LAST, m.total_frequency DESC NULLS LAST, g.group_id ASC "
            f"LIMIT %s OFFSET %s",
            (pipeline_id, limit, offset),
        )
    else:
        state_filter = (
            ""
            if include_covered
            else "AND group_state NOT IN ('ARCHIVED', 'COVERED', 'INVALID') "
            "AND COALESCE(status, 'SUGGESTED') != 'GENERATION_FAILED'"
        )
        total = (
            fetch_val(
                f"SELECT COUNT(*) FROM {S}.metric_view_candidates WHERE 1=1 {state_filter}",
            )
            or 0
        )
        rows = fetch_all(
            f"SELECT * FROM {S}.metric_view_candidates "
            f"WHERE 1=1 {state_filter} "
            f"ORDER BY total_impact DESC, total_frequency DESC, group_id ASC "
            f"LIMIT %s OFFSET %s",
            (limit, offset),
        )
    # Groups still on a deterministic name get an LLM name in the background (never blocks the page).
    schedule_group_naming(background_tasks, rows, make_llm=_app_llm_client)
    return {"groups": _group_rows_for_caller(rows, request), "total": int(total)}


@router.get("/metric-views/{group_id}")
def get_metric_view_detail(group_id: str, request: Request, background_tasks: BackgroundTasks):
    row = fetch_one(
        f"SELECT * FROM {S}.metric_view_candidates WHERE group_id = %s",
        (group_id,),
    )
    if not row:
        raise HTTPException(404, "Metric view group not found")
    schedule_group_naming(background_tasks, [row], make_llm=_app_llm_client)
    return _group_rows_for_caller([row], request)[0]


@router.get("/metric-views/{group_id}/examples")
def get_metric_view_examples(group_id: str, request: Request, limit: int = Query(25, ge=1, le=500)):
    group = fetch_one(
        f"SELECT member_pattern_ids FROM {S}.metric_view_candidates WHERE group_id = %s ORDER BY id DESC LIMIT 1",
        (group_id,),
    )
    if not group:
        raise HTTPException(404, "Metric view group not found")

    member_ids = _json_field(group, "member_pattern_ids")
    admin = caller_is_admin_or_false(request)
    examples = []
    if member_ids:
        member_ids = [str(mid) for mid in member_ids if mid]
        placeholders = ", ".join(["%s"] * len(member_ids))
        rows = fetch_all(
            f"SELECT pattern_id, feature_path, frequency, avg_duration_sec, "
            f"compute_waste_sec, impact_score, complexity, example_sql "
            f"FROM {S}.mv_candidates "
            f"WHERE pattern_id IN ({placeholders}) "
            f"ORDER BY impact_score DESC, frequency DESC, pattern_id ASC LIMIT %s",
            tuple(member_ids) + (limit,),
        )
        for r in rows:
            if r.get("example_sql"):
                examples.append(
                    {
                        "pattern_id": r["pattern_id"],
                        "feature_path": r["feature_path"],
                        "frequency": r["frequency"],
                        "avg_duration_sec": r["avg_duration_sec"],
                        "impact_score": r["impact_score"],
                        "sql": r["example_sql"] if admin else mask_sql(r["example_sql"]),
                    }
                )

    return {"group_id": group_id, "examples": examples}


@router.get("/metric-views/diagnostics/empty-dimensions")
def list_zero_dimension_groups(
    request: Request,
    run_id: str = Query("", description="Discovery run_id; empty = latest completed run"),
    pipeline_id: int | None = Query(None, description="With no run_id: the latest completed run of this pipeline"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    requested_run_id = (run_id or "").strip()
    pipeline_filter, pipeline_params = (
        ("AND pipeline_id = %s ", (pipeline_id,)) if pipeline_id is not None else ("", ())
    )
    effective_run_id = requested_run_id or (
        fetch_val(
            f"SELECT run_id FROM {S}.pipeline_runs "
            f"WHERE status = 'COMPLETED' {pipeline_filter}"
            f"ORDER BY completed_at DESC NULLS LAST, started_at DESC "
            f"LIMIT 1",
            pipeline_params or None,
        )
        or ""
    )
    if not effective_run_id:
        raise HTTPException(404, "No completed discovery runs found")

    # The groups the run saw: its pipeline's memberships last seen in that run.
    groups = (
        f"{S}.metric_view_candidates g JOIN {S}.pipeline_candidates m "
        "ON m.kind = 'group' AND m.candidate_key = g.group_id"
    )
    zero_dim_predicate = "COALESCE(jsonb_array_length(COALESCE(g.dimensions, '[]'::jsonb)), 0) = 0"
    total = (
        fetch_val(
            f"SELECT COUNT(*) FROM {groups} WHERE m.last_seen_run_id = %s AND {zero_dim_predicate}",
            (effective_run_id,),
        )
        or 0
    )
    rows = fetch_all(
        f"SELECT g.* FROM {groups} "
        f"WHERE m.last_seen_run_id = %s AND {zero_dim_predicate} "
        f"ORDER BY g.total_impact DESC, g.total_frequency DESC, g.group_id ASC "
        f"LIMIT %s OFFSET %s",
        (effective_run_id, limit, offset),
    )

    member_ids: list[str] = []
    seen_member_ids: set[str] = set()
    group_ids: list[str] = []
    for row in rows:
        gid = str(row.get("group_id") or "").strip()
        if gid:
            group_ids.append(gid)
        for member_id in _json_field(row, "member_pattern_ids"):
            mid = str(member_id or "").strip()
            if mid and mid not in seen_member_ids:
                seen_member_ids.add(mid)
                member_ids.append(mid)

    pattern_by_id: dict[str, dict] = {}
    if member_ids:
        placeholders = ", ".join(["%s"] * len(member_ids))
        pattern_rows = fetch_all(
            f"SELECT pattern_id, feature_path, full_features, feature_support, example_sql "
            f"FROM {S}.mv_candidates WHERE pattern_id IN ({placeholders})",
            tuple(member_ids),
        )
        pattern_by_id = {
            str(row.get("pattern_id") or "").strip(): row
            for row in pattern_rows
            if str(row.get("pattern_id") or "").strip()
        }

    diagnostic_by_group: dict[str, dict] = {}
    if group_ids:
        placeholders = ", ".join(["%s"] * len(group_ids))
        diagnostic_rows = fetch_all(
            f"SELECT DISTINCT ON (group_id) group_id, failure_code, user_summary, technical, attempt_at "
            f"FROM {S}.mv_generation_diagnostics "
            f"WHERE group_id IN ({placeholders}) "
            f"ORDER BY group_id ASC, attempt_at DESC, id DESC",
            tuple(group_ids),
        )
        diagnostic_by_group = {
            str(row.get("group_id") or "").strip(): row
            for row in diagnostic_rows
            if str(row.get("group_id") or "").strip()
        }

    from src.zero_dim_diagnostics import classify_zero_dimension_group

    analyses = []
    for row in rows:
        group_data = dict(row)
        group_data["dimensions"] = _json_field(row, "dimensions")
        group_data["source_tables"] = _json_field(row, "source_tables")
        group_data["join_features"] = _json_field(row, "join_features")
        group_data["member_pattern_ids"] = _json_field(row, "member_pattern_ids")
        group_data["dimension_support"] = _json_field_dict(row, "dimension_support")
        group_data["derived_expressions"] = _json_field_dict(row, "derived_expressions")

        member_patterns = [
            pattern_by_id[mid]
            for mid in (str(v or "").strip() for v in group_data["member_pattern_ids"])
            if mid and mid in pattern_by_id
        ]
        cached_columns, _cached_types, _cached_table_types = _fetch_cached_spine_columns(
            group_data["source_tables"],
            preferred_run_id=row.get("run_id"),
        )
        latest_diag = diagnostic_by_group.get(str(row.get("group_id") or "").strip())
        analysis = classify_zero_dimension_group(
            group_data,
            member_patterns=member_patterns,
            cached_columns=cached_columns,
            latest_generation_diagnostic=latest_diag,
        )
        analysis.update(
            {
                "run_id": row.get("run_id"),
                "dimensions": group_data["dimensions"],
                "source_tables": group_data["source_tables"],
                "member_pattern_ids": group_data["member_pattern_ids"],
                "group_state": row.get("group_state"),
                "status": row.get("status"),
                "suppression_reason": row.get("suppression_reason"),
                "total_impact": row.get("total_impact"),
                "total_frequency": row.get("total_frequency"),
                "latest_generation_diagnostic": latest_diag,
            }
        )
        analyses.append(analysis)

    category_counts = dict(Counter(a["category"] for a in analyses if a.get("category")))
    return _for_caller(
        request,
        {
            "run_id": effective_run_id,
            "groups": analyses,
            "total": int(total),
            "category_counts": category_counts,
        },
    )


@router.get("/mv/diagnostics")
def list_mv_diagnostics(
    request: Request,
    group_id: str = Query(..., min_length=1),
    limit: int = Query(25, ge=1, le=100),
):
    """Latest MV generation diagnostics for a merged group (retry / audit)."""
    rows = fetch_all(
        f"SELECT id, group_id, mv_status_id, candidate_id, attempt_at, stage, failure_code, "
        f"user_summary, hints, technical, example_sql_snapshot, created_by "
        f"FROM {S}.mv_generation_diagnostics WHERE group_id = %s "
        f"ORDER BY attempt_at DESC LIMIT %s",
        (group_id, limit),
    )
    if rows:
        ctx = caller_context_or_none(request)
        admin = bool(ctx and ctx.is_admin)
        identities = ctx.identities if ctx else frozenset()
        rows = [identity_view(r, "created_by", is_admin=admin, identities=identities) for r in rows]
        rows = _maybe_redact(rows, request)
    return {"group_id": group_id, "diagnostics": rows, "count": len(rows)}


def _execute_generate_mv(request: Request, body: dict, on_progress=None, cancel_event=None):
    """Core MV generate logic; *on_progress* is optional ``(stage_id, message)`` for streaming.

    *cancel_event* is set when the stream's client has gone: the model call stops retrying.
    """
    user_email = get_user_email(request)
    app_token = get_app_bearer_token()

    candidate_id = body.get("candidate_id")
    group_id = body.get("group_id")
    requested_generation_type = body.get("generation_type", METRIC_VIEW)
    generation_type = _normalize_generation_type(requested_generation_type)
    enforce_source_read_access(
        _generation_source_tables(group_id, candidate_id),
        token=current_user_token(request),
        on_statement=_access_probe_recorder(None),
    )
    if group_id:
        _require_group_owner_or_admin(request, group_id)

    # Regenerating reuses the caller's live preview row; a new row is only added below the per-candidate cap.
    own_row = _own_preview_row(candidate_id, group_id, user_email)
    if own_row is None:
        _check_preview_row_cap(candidate_id, group_id, user_email)
    own_row_id = own_row["id"] if own_row else None

    if on_progress:
        on_progress("init", "Loading discovery configuration and asset generator…")

    config_rows = fetch_all(f"SELECT key, value FROM {S}.discovery_config")
    cfg = {r["key"]: r["value"] for r in config_rows}

    from src.config import DatabricksConfig, PipelineConfig
    from src.metric_view_generator import (
        BindingDropGenerationError,
        MetricViewGenerator,
        normalize_join_attributions,
    )
    from src.sql_executor import SQLExecutor

    llm_primary_mode = _llm_primary_mode_from_env()
    llm_gateway_url = _llm_gateway_url_from_env()
    llm_gateway_model = _llm_gateway_model_from_env()
    llm_gateway_workspace_id = _llm_gateway_workspace_id_from_env()
    text_ep, text_ep_source = _resolve_text_gen_endpoint()
    logger.info(
        "MV generate LLM routing: primary_mode=%s gateway_configured=%s text_gen_endpoint=%s source=%s",
        llm_primary_mode,
        bool(llm_gateway_url),
        text_ep,
        text_ep_source,
    )
    dbx_config = DatabricksConfig(
        workspace_url=get_workspace_host(),
        token=get_serving_bearer_token(),
        text_gen_endpoint=text_ep,
        llm_primary_mode=llm_primary_mode,
        llm_gateway_url=llm_gateway_url or None,
        llm_gateway_model=llm_gateway_model or None,
        llm_gateway_workspace_id=llm_gateway_workspace_id,
        temperature=float(cfg.get("llm_temperature", "0.1")),
        max_tokens=int(cfg.get("llm_max_tokens", "4096")),
        timeout=int(float(cfg.get("llm_timeout_sec", "300"))),
    )
    pipeline_cfg = PipelineConfig(
        output_catalog=cfg.get("output_catalog", "main"),
        output_schema=cfg.get("output_schema", "metric_views"),
    )
    executor = SQLExecutor(get_workspace_host(), get_warehouse_id(), app_token)
    gen = MetricViewGenerator(
        dbx_config,
        pipeline_cfg,
        executor=executor,
        require_catalog_provenance=True,
        join_cardinality_mode=_join_cardinality_mode(),
        cancel_event=cancel_event,
    )
    materialization_plan = None

    try:
        if group_id:
            group = fetch_one(
                f"SELECT * FROM {S}.metric_view_candidates WHERE group_id = %s",
                (group_id,),
            )
            if not group:
                raise HTTPException(404, "Metric view group not found")

            group_data = {
                "source_tables": _json_field(group, "source_tables"),
                "join_features": _json_field(group, "join_features"),
                "dimensions": _json_field(group, "dimensions"),
                "measures": _json_field(group, "measures"),
                "predicates": _json_field(group, "predicates"),
                "windows": _json_field(group, "windows"),
                "window_measures": _json_field(group, "window_measures"),
                # Composed measures (MEASURE(a) / MEASURE(b)) need their components: without them the spine treats
                # the composed token as downstream and the view loses the ratio.
                "composed_components": _json_field_dict(group, "composed_components"),
                "example_sql": group.get("example_sql", ""),
                "group_id": group["group_id"],
                "display_name": group.get("display_name", ""),
                "description": group.get("description", ""),
                "num_patterns_merged": group.get("num_patterns_merged", 1),
                "total_impact": group.get("total_impact", 0),
                "total_frequency": group.get("total_frequency", 0),
                "derived_expressions": _json_field_dict(group, "derived_expressions"),
            }
            if on_progress:
                on_progress(
                    "load_group",
                    "Loaded merged group from Lakebase; starting metric view pipeline…",
                )
            cached_columns, cached_column_types, cached_table_types = _fetch_cached_spine_columns(
                group_data["source_tables"],
                preferred_run_id=group.get("run_id"),
            )
            # Member grains let the generator pick the source that serves the most member impact (src/measure_grain.py).
            from src.measure_grain import member_grain_inputs

            group_data["member_grains"] = member_grain_inputs(_planner_members(group_id, None))
            # Member examples supply keyed expression-dimension ASTs the group's own examples lack.
            group_data["member_example_sqls"] = _member_example_sqls(group_id)
            gen = MetricViewGenerator(
                dbx_config,
                pipeline_cfg,
                executor=executor,
                require_catalog_provenance=True,
                join_cardinality_mode=_join_cardinality_mode(),
                cancel_event=cancel_event,
            )
            result = gen.generate(
                group_data,
                on_progress=on_progress,
                cached_columns=cached_columns,
                cached_column_types=cached_column_types,
                cached_table_types=cached_table_types,
                join_attributions=normalize_join_attributions(group.get("join_attributions")),
            )
            _record_cardinality_warnings(gen, group_id=group.get("group_id"), candidate_id=None)
            materialization_plan = _plan_materialization_for_generate(
                result=result,
                group_id=group_id,
                candidate_id=None,
                executor=executor,
                cfg=cfg,
                cached_column_types=cached_column_types,
                cached_table_types=cached_table_types,
            )
            ddl = result.get("create_sql", result.get("yaml", ""))
            mv_name = result.get(
                "full_name",
                f"{pipeline_cfg.output_catalog}.{pipeline_cfg.output_schema}.{result.get('metric_view_name', 'unnamed')}",
            )
            mv_name, ddl = _free_view_name_and_ddl(executor, mv_name, ddl, own_row_id)

            execute(
                f"UPDATE {S}.metric_view_candidates SET metric_view_yaml = %s, status = 'PREVIEWING', "
                f"group_state = 'ACTIVE', suppression_reason = NULL "
                f"WHERE group_id = %s",
                (ddl, group_id),
            )
        elif candidate_id:
            candidate = fetch_one(f"SELECT * FROM {S}.mv_candidates WHERE id = %s", (candidate_id,))
            if not candidate:
                raise HTTPException(404, "Candidate not found")

            feature_path = candidate["feature_path"]
            if isinstance(feature_path, str):
                feature_path = json.loads(feature_path)

            full_features = _json_field(candidate, "full_features") or feature_path
            pattern_data = {
                "path": full_features,
                "frequency": candidate["frequency"],
                "impact_score": candidate.get("impact_score", 0),
            }
            member_sqls = [candidate.get("example_sql", "")]
            if on_progress:
                on_progress(
                    "load_candidate",
                    "Loaded candidate pattern from Lakebase; starting metric view pipeline…",
                )
            gen = MetricViewGenerator(
                dbx_config,
                pipeline_cfg,
                executor=executor,
                require_catalog_provenance=True,
                join_cardinality_mode=_join_cardinality_mode(),
                cancel_event=cancel_event,
            )
            result = gen.generate_from_raw(
                pattern_data,
                member_sqls,
                on_progress=on_progress,
            )
            materialization_plan = _plan_materialization_for_generate(
                result=result,
                group_id=None,
                candidate_id=candidate_id,
                executor=executor,
                cfg=cfg,
                cached_column_types=None,
                cached_table_types=None,
            )
            ddl = result.get("create_sql", result.get("yaml", ""))
            mv_name = result.get(
                "full_name",
                f"{pipeline_cfg.output_catalog}.{pipeline_cfg.output_schema}.unnamed",
            )
            mv_name, ddl = _free_view_name_and_ddl(executor, mv_name, ddl, own_row_id)
        else:
            raise HTTPException(400, "Either candidate_id or group_id is required")
    except BindingDropGenerationError as ex:
        diagnostics = ex.diagnostics or {}
        summary = diagnostics.get("user_summary") or "Metric view generation rejected."
        if group_id:
            execute(
                f"UPDATE {S}.metric_view_candidates SET status = 'GENERATION_FAILED', "
                f"group_state = 'INVALID', suppression_reason = %s, metric_view_yaml = NULL "
                f"WHERE group_id = %s",
                (summary, group_id),
            )
        _insert_mv_generation_diagnostic(
            diagnostics,
            stage="GENERATE",
            group_id=group_id,
            mv_status_id=None,
            candidate_id=candidate_id,
            example_sql_snapshot=ex.example_sql_snapshot,
            user_email=user_email,
        )
        raise HTTPException(
            status_code=422,
            detail={
                "message": summary,
                "diagnostics": _for_caller(request, diagnostics),
            },
        )

    uc_tags = result.get("uc_tags", {})
    description = result.get("description", "")

    linked_pattern_ids = []
    if group_id:
        group = fetch_one(
            f"SELECT member_pattern_ids FROM {S}.metric_view_candidates WHERE group_id = %s",
            (group_id,),
        )
        if group:
            linked_pattern_ids = _json_field(group, "member_pattern_ids")

    compile_probe_sql = result.get("compile_probe_sql")

    if on_progress:
        on_progress("persist", "Saving generated DDL and workflow state to Lakebase…")

    # Regeneration rewrites the caller's live row in place (no new id, no new name suffix); otherwise a new row.
    preview_params = (
        candidate_id,
        group_id,
        json.dumps(linked_pattern_ids),
        mv_name,
        ddl,
        generation_type,
        user_email,
        json.dumps(uc_tags),
        description,
        compile_probe_sql,
        json.dumps(result.get("field_map") or {}),
        json.dumps(materialization_plan, default=str) if materialization_plan else None,
        ddl,
        json.dumps(result.get("view_scope") or {}),
    )
    if own_row_id is not None:
        row = fetch_one(
            f"UPDATE {S}.mv_status SET candidate_id = %s, group_id = %s, linked_pattern_ids = %s::jsonb, "
            "mv_name = %s, status = 'PREVIEWING', ddl = %s, generation_type = %s, created_by = %s, "
            "uc_tags = %s::jsonb, mv_description = %s, compile_probe_sql = %s, field_map = %s::jsonb, "
            "materialization_plan = %s::jsonb, approved_ddl = %s, view_scope = %s::jsonb, error_message = NULL, "
            "created_at = NOW() "
            "WHERE id = %s RETURNING *",
            (*preview_params, own_row_id),
        )
    else:
        row = insert_with_generated_id(
            f"{S}.mv_status",
            f"INSERT INTO {S}.mv_status "
            "(id, candidate_id, group_id, linked_pattern_ids, mv_name, status, ddl, "
            "generation_type, created_by, uc_tags, mv_description, compile_probe_sql, "
            "field_map, materialization_plan, approved_ddl, view_scope) "
            "VALUES (%s, %s, %s, %s::jsonb, %s, 'PREVIEWING', %s, %s, %s, %s::jsonb, %s, %s, "
            "%s::jsonb, %s::jsonb, %s, %s::jsonb) RETURNING *",
            preview_params,
            fetch="one",
        )

    _log_activity(
        "MV_GENERATED",
        "mv_status",
        cast(dict[str, Any], row)["id"],
        f"Generated {generation_type}: {mv_name}",
        user_email,
    )

    _insert_mv_generation_diagnostic(
        result.get("diagnostics") or {},
        stage="GENERATE",
        group_id=group_id,
        mv_status_id=cast(dict[str, Any], row)["id"],
        candidate_id=candidate_id,
        example_sql_snapshot=result.get("example_sql_snapshot"),
        user_email=user_email,
    )
    response = {
        "mv_status_id": cast(dict[str, Any], row)["id"],
        "mv_name": mv_name,
        "ddl": ddl,
        "generation_type": generation_type,
        "group_id": group_id,
        "candidate_id": candidate_id,
        "description": description,
        "uc_tags": uc_tags,
        "downstream_notes": result.get("downstream_notes", ""),
        "compile_probe_sql": compile_probe_sql,
        "diagnostics": result.get("diagnostics"),
        # Mined SQL with literal values: admins see it as stored, everyone else sees it masked.
        "example_sql_snapshot": result.get("example_sql_snapshot"),
        "materialization_plan": (
            materialization_plan if caller_is_admin_or_false(request) else plan_for_non_admin(materialization_plan)
        ),
        "field_map": result.get("field_map") or {},
    }
    return _for_caller(request, response)


# Stream workers (generate, create and validate) share two caps. A process holds at most
# MV_STREAM_WORKERS_GLOBAL workers at once, and one user at most MV_STREAM_WORKERS_PER_USER. A worker keeps its
# slot until its thread exits, so a stream whose client left still counts until its worker has stopped.
MV_STREAM_WORKERS_GLOBAL = 8
MV_STREAM_WORKERS_PER_USER = 2
_STREAM_GLOBAL_SLOTS = threading.BoundedSemaphore(MV_STREAM_WORKERS_GLOBAL)
_stream_slots_lock = threading.Lock()
_stream_user_counts: dict = {}


class _StreamSlot:
    """One held worker slot. ``release`` is idempotent: the worker releases it when its thread exits, and the
    stream releases it when no worker was started.

    ``claim`` hands the slot to a started worker thread. ``release_unclaimed`` is the response's safety net: it
    releases only when no worker owns the slot, so a stream whose client left still counts until its worker
    has stopped, and a response that never ran its body (the send failed first) does not hold the slot forever.
    """

    def __init__(self, user: str):
        self._user = user
        self._lock = threading.Lock()
        self._held = True
        self._claimed = False

    def claim(self) -> None:
        with self._lock:
            self._claimed = True

    def release_unclaimed(self) -> None:
        with self._lock:
            if self._claimed:
                return
        self.release()

    def release(self) -> None:
        with self._lock:
            if not self._held:
                return
            self._held = False
        with _stream_slots_lock:
            left = _stream_user_counts.get(self._user, 0) - 1
            if left > 0:
                _stream_user_counts[self._user] = left
            else:
                _stream_user_counts.pop(self._user, None)
        _STREAM_GLOBAL_SLOTS.release()


def acquire_mv_stream_slot(user) -> _StreamSlot:
    """Hold one worker slot for *user*. Raises 429 when the user or the process is at its cap."""
    key = str(user or "anonymous").strip().lower()
    with _stream_slots_lock:
        if _stream_user_counts.get(key, 0) >= MV_STREAM_WORKERS_PER_USER:
            raise HTTPException(
                429,
                "You already have the maximum number of metric view jobs running. "
                "Wait for one to finish, then try again.",
            )
        if not _STREAM_GLOBAL_SLOTS.acquire(blocking=False):
            raise HTTPException(
                429,
                "The metric view service is busy with other jobs. Try again in a minute.",
            )
        _stream_user_counts[key] = _stream_user_counts.get(key, 0) + 1
    return _StreamSlot(key)


async def _run_capped_in_threadpool(request: Request, fn, *args, **kwargs):
    """Run a non-stream generate, create or validate under the same caps as the streams.

    The slot is held until the worker thread returns, so a JSON request and a stream count against one
    per-user limit and one process limit. The thread releases its own slot: a cancelled handler does not
    free it while the work still runs. The handler releases only a slot that no thread claimed.
    """
    slot = acquire_mv_stream_slot(get_user_email(request))

    def _run_and_release():
        slot.claim()
        try:
            return fn(*args, **kwargs)
        finally:
            slot.release()

    try:
        return await run_in_threadpool(_run_and_release)
    finally:
        slot.release_unclaimed()


def _abort_status_row(mv_status_id) -> dict:
    """The status fields that an aborted stream logs. Blocking; run it off the event loop."""
    return (
        fetch_one(
            f"SELECT status, error_message, refreshed_at FROM {S}.mv_status WHERE id = %s",
            (mv_status_id,),
        )
        or {}
    )


async def _mv_ndjson_stream(
    request: Request,
    body: dict,
    op: str,
    execute_fn,
    cancel_event: threading.Event | None = None,
    slot: _StreamSlot | None = None,
):
    """Async NDJSON generator: worker thread + queue, with disconnect checks and logging.

    *cancel_event* is set when the stream ends for any reason, so a worker that still runs with
    the caller's token stops issuing statements (see ``_CallerExecutor``). *slot* is released when the
    worker thread exits, or here when the stream ends before a worker started.
    """
    correlation_id = uuid.uuid4().hex[:12]
    t0 = time.monotonic()
    heartbeat_sec = _mv_stream_heartbeat_interval_sec()
    # Wait slice for the queue: never longer than the heartbeat cadence.
    poll_sec = min(1.0, heartbeat_sec)
    last_heartbeat = t0
    # Items reach the loop through call_soon_threadsafe, so no executor thread is ever parked on a getter.
    aq: asyncio.Queue = asyncio.Queue()
    loop = asyncio.get_running_loop()

    safe_ctx = {k: body.get(k) for k in ("candidate_id", "group_id", "mv_status_id") if body.get(k) is not None}

    disc_check = _mv_stream_check_disconnect_enabled()
    logger.info(
        "mv_stream_start op=%s correlation_id=%s disconnect_check=%s heartbeat_sec=%.1f context=%s",
        op,
        correlation_id,
        disc_check,
        heartbeat_sec,
        safe_ctx,
    )

    def _post(item) -> None:
        # Runs on the worker thread. Once the stream has closed the loop may be gone; the item is then dropped.
        try:
            loop.call_soon_threadsafe(aq.put_nowait, item)
        except RuntimeError:
            pass

    def worker():
        try:

            def on_progress(stage: str, message: str):
                _post(("ev", {"type": "progress", "stage": stage, "message": message}))

            out = execute_fn(request, body, on_progress=on_progress)
            _post(("ev", {"type": "complete", "result": jsonable_encoder(out)}))
        except HTTPException as he:
            _post(("http", (he, new_error_id())))
        except BaseException as ex:  # every exit still ends the stream with an error event
            error_id = new_error_id()
            logger.exception("stream %s failed correlation_id=%s error_id=%s", op, correlation_id, error_id)
            _post(("err", (ex, error_id)))
        finally:
            if slot is not None:
                slot.release()

    outcome = "aborted"
    started = False
    try:
        # The init event is the server's acknowledgement that the request was accepted. The client only
        # retries through the non-stream fallback when no init arrived (see client.ts readNdjsonStream).
        yield json.dumps({"type": "init", "op": op, "correlation_id": correlation_id}) + "\n"
        # Daemon thread: the generator never joins it, so teardown never holds an executor thread.
        threading.Thread(target=worker, daemon=True).start()
        started = True
        if slot is not None:
            slot.claim()
        while True:
            if disc_check and await request.is_disconnected():
                logger.warning(
                    "mv_stream_client_disconnected op=%s correlation_id=%s elapsed_s=%.2f",
                    op,
                    correlation_id,
                    time.monotonic() - t0,
                )
                outcome = "client_disconnected"
                break

            try:
                kind, payload = await asyncio.wait_for(aq.get(), timeout=poll_sec)
            except asyncio.TimeoutError:
                now = time.monotonic()
                if (now - last_heartbeat) >= heartbeat_sec:
                    elapsed = now - t0
                    hb = {
                        "type": "progress",
                        "stage": "heartbeat",
                        "message": f"{op} still running ({elapsed:.0f}s)",
                    }
                    logger.info(
                        "mv_stream_heartbeat op=%s correlation_id=%s elapsed_s=%.2f",
                        op,
                        correlation_id,
                        elapsed,
                    )
                    yield json.dumps(hb, default=str) + "\n"
                    last_heartbeat = now
                continue

            if kind == "ev":
                yield json.dumps(payload, default=str) + "\n"
                last_heartbeat = time.monotonic()
                if payload.get("type") == "complete":
                    outcome = "complete"
                    break
                continue

            if kind == "http":
                he, error_id = payload
                detail = he.detail
                if not isinstance(detail, (str, dict, list)):
                    detail = str(detail)
                # Admins see the detail; others get a generic message for server errors (the detail is logged
                # under error_id) and the authored 4xx text with infrastructure and SQL literals removed.
                admin = caller_is_admin_or_false(request)
                if he.status_code >= 500:
                    logger.warning(
                        "stream %s http %s error_id=%s detail=%s", op, he.status_code, error_id, str(he.detail)[:500]
                    )
                    detail = error_text_for(detail, is_admin=admin)
                elif not admin:
                    detail = redact_payload(detail)
                yield (
                    json.dumps(
                        {"type": "error", "status_code": he.status_code, "detail": detail, "error_id": error_id},
                        default=str,
                    )
                    + "\n"
                )
                outcome = "http_error"
                break

            if kind == "err":
                ex, error_id = payload
                admin = caller_is_admin_or_false(request)
                detail = error_text_for(str(ex), is_admin=admin)
                yield json.dumps({"type": "error", "detail": detail, "error_id": error_id}, default=str) + "\n"
                outcome = "exception"
                break
    finally:
        if slot is not None and not started:
            slot.release()
        elapsed = time.monotonic() - t0
        if cancel_event is not None:
            cancel_event.set()
        if outcome == "aborted":
            mv_status_id = safe_ctx.get("mv_status_id")
            if mv_status_id is not None:
                try:
                    mv_row = await asyncio.to_thread(_abort_status_row, mv_status_id)
                    logger.info(
                        "mv_stream_abort_status op=%s correlation_id=%s mv_status_id=%s db_status=%s refreshed_at=%s has_error=%s",
                        op,
                        correlation_id,
                        mv_status_id,
                        mv_row.get("status"),
                        mv_row.get("refreshed_at"),
                        bool(mv_row.get("error_message")),
                    )
                except Exception as ex:  # noqa: BLE001 - a lookup while a stream aborts; the abort is reported either way
                    logger.warning(
                        "mv_stream_abort_status lookup failed op=%s correlation_id=%s mv_status_id=%s err=%s",
                        op,
                        correlation_id,
                        mv_status_id,
                        ex,
                    )
        logger.info(
            "mv_stream_end op=%s correlation_id=%s outcome=%s elapsed_s=%.2f",
            op,
            correlation_id,
            outcome,
            elapsed,
        )
        # No join: the worker is a daemon and observes cancel_event; waiting here would hold a thread.


class _SlotStreamingResponse(StreamingResponse):
    """A StreamingResponse that gives back its worker slot when the response call ends.

    The slot is released here only when no worker owns it. Without this, a client that closes the connection
    before ``http.response.start`` never runs the body generator, so its ``finally`` never releases the slot.
    """

    def __init__(self, content, *, slot: _StreamSlot, **kwargs):
        super().__init__(content, **kwargs)
        self._slot = slot

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._slot.release_unclaimed()


def _ndjson_streaming_response(content, *, slot: _StreamSlot) -> StreamingResponse:
    """NDJSON body with headers that reduce proxy buffering (Databricks Apps).

    Do not set ``Connection`` / connection-specific headers: HTTP/2 forbids them
    (RFC 7540 §8.1.2.2) and clients may raise ``ERR_HTTP2_PROTOCOL_ERROR``.
    """
    return _SlotStreamingResponse(
        content,
        slot=slot,
        media_type="application/x-ndjson",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )


def _stream_generate_mv(request: Request, body: dict) -> StreamingResponse:
    """NDJSON stream: lines of ``{type: progress|complete|error, ...}``.

    A disconnect sets the cancel event, which stops the LLM retries of the generation.
    """
    slot = acquire_mv_stream_slot(get_user_email(request))
    try:
        cancel = threading.Event()

        def run_generate(req: Request, body_work: dict, on_progress=None):
            return _execute_generate_mv(req, body_work, on_progress=on_progress, cancel_event=cancel)

        async def ndjson_iter():
            async for chunk in _mv_ndjson_stream(
                request,
                body,
                "generate_mv",
                run_generate,
                cancel_event=cancel,
                slot=slot,
            ):
                yield chunk

        return _ndjson_streaming_response(ndjson_iter(), slot=slot)
    except BaseException:
        slot.release()
        raise


@router.post("/mv/generate")
async def generate_mv(request: Request):
    """Generate metric view YAML for a candidate or merged group.

    Set ``\"stream\": true`` in the JSON body to receive ``application/x-ndjson``
    with ``progress`` events then a final ``complete`` event.
    """
    body = await _read_json_capped(request, GENERATE_BODY_LIMIT)
    stream = bool(body.get("stream"))
    body_work = {k: v for k, v in body.items() if k != "stream"}
    if stream:
        return _stream_generate_mv(request, body_work)
    return await _run_capped_in_threadpool(request, _execute_generate_mv, request, body_work, on_progress=None)


def _stream_create_mv(request: Request, body: dict) -> StreamingResponse:
    """NDJSON stream of a create. Not cancellable: once the DDL starts, a disconnect does not stop it.

    The worker runs to the end of the create and keeps its slot until it exits.
    """
    slot = acquire_mv_stream_slot(get_user_email(request))
    try:

        async def ndjson_iter():
            async for chunk in _mv_ndjson_stream(
                request,
                body,
                "create_mv",
                _execute_create_mv,
                slot=slot,
            ):
                yield chunk

        return _ndjson_streaming_response(ndjson_iter(), slot=slot)
    except BaseException:
        slot.release()
        raise


def _execute_create_mv(request: Request, body: dict, on_progress=None):
    """Execute CREATE VIEW WITH METRICS, then publish UC tags."""
    mv_status_id = body.get("mv_status_id")
    t_start = time.monotonic()
    t_last = t_start
    current_sql_stage = "not_started"
    preflight_succeeded = False

    def _timing(stage: str) -> None:
        nonlocal t_last
        now = time.monotonic()
        logger.info(
            "create_mv_timing mv_status_id=%s stage=%s delta_s=%.3f total_s=%.3f",
            mv_status_id,
            stage,
            now - t_last,
            now - t_start,
        )
        t_last = now

    if on_progress:
        on_progress("init", "Loading mv_status and connecting to the SQL warehouse…")

    mv = fetch_one(f"SELECT * FROM {S}.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(404, "MV status not found")
    _timing("loaded_mv_status")

    auth_source = "app_service_principal"
    app_token = get_app_bearer_token()
    user_email = get_user_email(request)
    is_admin = caller_is_admin_or_false(request)
    workspace_host = get_workspace_host()
    warehouse_id = get_warehouse_id()
    ddl = mv["ddl"]
    probe_sql = mv.get("compile_probe_sql")

    from src.sql_executor import SQLExecutor, StatementApiError

    executor = SQLExecutor(workspace_host, warehouse_id, app_token)

    # Identity, data-access and DDL guards run before any statement executes as the SP.
    require_owner_or_admin(mv, request)
    _refuse_legacy_row(mv)
    if str(mv.get("status") or "") == "CREATING" and _create_claim_is_live(mv_status_id):
        raise HTTPException(409, detail=CREATE_IN_PROGRESS_MESSAGE)
    if str(mv.get("status") or "") in ("REJECTED", "FINALIZED"):
        raise HTTPException(
            409,
            detail=f"This metric view is {mv.get('status')}; generate it again before creating it.",
        )
    # Strict DDL checks are pure. The caller-token gate covers the stored sources and every table in
    # the edited YAML, and it runs before the binding check below, which makes SP statements.
    edited = _check_create_ddl(mv, ddl, is_admin=is_admin)
    _enforce_mv_source_access(
        request,
        group_id=mv.get("group_id"),
        candidate_id=mv.get("candidate_id"),
        edited_doc=edited.doc,
        mv_status_id=mv.get("id"),
    )
    if not caller_is_admin(request):
        # The view runs as the app SP, so an owner may create only what the approved structure
        # allows. A row with no approved_ddl has no approved structure.
        _require_metadata_only_edit(_parsed_doc(mv.get("approved_ddl")), edited.doc)
    _refuse_name_taken_for_create(executor, mv)
    edited_probe_sql = _verify_edited_binding(executor, edited.doc)

    def _sql_with_heartbeat(
        sql: str,
        *,
        stage_key: str,
        label: str,
        wait_timeout: str = "50s",
        row_limit: int = 10000,
        cost_phase: str | None = None,
        statement_kind: str | None = None,
    ):
        def on_poll(statement_id: str, state: str, elapsed: float) -> None:
            if on_progress:
                sid = (statement_id or "")[:12]
                on_progress(
                    stage_key,
                    f"{label}: {state} ({elapsed:.0f}s) id={sid}…",
                )

        result = executor.execute(
            sql,
            wait_timeout=wait_timeout,
            row_limit=row_limit,
            on_poll=on_poll if on_progress else None,
        )
        if cost_phase:
            _record_mv_statement_event(
                mv_status_id=mv_status_id,
                mv_name=str(mv.get("mv_name") or ""),
                phase=cost_phase,
                statement_id=str(result.get("statement_id") or ""),
                statement_kind=statement_kind or label.lower().replace(" ", "_"),
            )
        return result

    def _fail_catalog_validation(diag: dict, *, group_id: str | None, example_sql_snapshot: str = "") -> None:
        summary = diag.get("user_summary", "Catalog validation failed")
        execute(
            f"UPDATE {S}.mv_status SET status = 'GENERATION_FAILED', status_changed_at = NOW(), "
            f"error_message = %s WHERE id = %s",
            (summary, mv_status_id),
        )
        _insert_mv_generation_diagnostic(
            diag,
            stage="CATALOG_VALIDATE",
            group_id=group_id,
            mv_status_id=mv_status_id,
            candidate_id=mv.get("candidate_id"),
            example_sql_snapshot=example_sql_snapshot,
            user_email=user_email,
        )
        _log_activity(
            "MV_FAILED",
            "mv_status",
            mv_status_id,
            f"Catalog validation: {summary}",
            user_email,
        )
        raise HTTPException(
            400,
            detail={
                "message": summary,
                "diagnostics": _for_caller(request, diag),
            },
        )

    # The claim is atomic: of two creates that passed the checks above, only one marks the row CREATING.
    if not _claim_mv_for_create(mv_status_id):
        raise HTTPException(409, detail=CREATE_IN_PROGRESS_MESSAGE)

    if on_progress:
        on_progress("status", "Marked workflow status as CREATING…")
    _timing("updated_status_creating")

    # --- Catalog-backed column validation before DDL execution ---
    group_id = mv.get("group_id")

    if group_id and mv.get("generation_type") == METRIC_VIEW:
        if on_progress:
            on_progress("catalog", "Validating metric view columns against Unity Catalog…")
        _timing("catalog_validate_start")
        try:
            from src.metric_view_generator import (
                _prepare_bindable_skeleton,
                _resolve_best_example_sql_context,
                build_compile_probe_sql,
                normalize_join_attributions,
                resolve_spine_columns,
                resolve_spine_table_types,
            )
            from src.mv_diagnostics import build_diagnostics_from_generate_result
            from src.source_object_metadata import classify_source_objects, source_status_supported

            grp = fetch_one(
                f"SELECT run_id, source_tables, join_features, dimensions, measures, "
                f"derived_expressions, example_sql "
                f"FROM {S}.metric_view_candidates WHERE group_id = %s",
                (group_id,),
            )
            if grp:
                spine_tables = _json_field(grp, "source_tables")
                spine_joins = _json_field(grp, "join_features")
                spine_measures = _json_field(grp, "measures")
                spine_dims = _json_field(grp, "dimensions")
                derived_exprs = _json_field_dict(grp, "derived_expressions")
                _timing("catalog_cache_lookup_start")
                cached_columns, cached_column_types, cached_table_types = _fetch_cached_spine_columns(
                    spine_tables,
                    preferred_run_id=grp.get("run_id"),
                )
                _timing("catalog_cache_lookup_end")
                logger.info(
                    "create_mv_catalog_cache mv_status_id=%s group_id=%s run_id=%s requested_tables=%d cached_tables=%d",
                    mv_status_id,
                    group_id,
                    grp.get("run_id"),
                    len({str(t).strip().lower() for t in spine_tables if str(t).strip()}),
                    len(cached_columns),
                )
                if on_progress:
                    on_progress(
                        "catalog_cache",
                        f"Loaded schema cache for {len(cached_columns)}/{len({str(t).strip().lower() for t in spine_tables if str(t).strip()})} source table(s)…",
                    )
                source_object_resolution_trace: dict[str, dict] = {}
                source_object_types = resolve_spine_table_types(
                    executor,
                    spine_tables,
                    on_progress=on_progress,
                    cached_table_types=cached_table_types,
                    resolution_trace_out=source_object_resolution_trace,
                )
                source_validation = classify_source_objects(spine_tables, source_object_types)
                if not source_status_supported(source_validation["status"]):
                    unknown_source_objects = list(source_validation["unknown_source_objects"] or [])
                    if source_validation["status"] == "NO_SOURCE_OBJECTS" and not unknown_source_objects:
                        unknown_source_objects = ["(no source objects resolved)"]
                    diag = build_diagnostics_from_generate_result(
                        example_sql_snapshot=grp.get("example_sql") or "",
                        non_base_source_objects=source_validation["non_base_source_objects"],
                        unknown_source_objects=unknown_source_objects,
                        source_object_types=source_object_types,
                        source_object_resolution_trace=source_object_resolution_trace,
                        catalog_required=True,
                    )
                    _fail_catalog_validation(
                        diag,
                        group_id=group_id,
                        example_sql_snapshot=grp.get("example_sql") or "",
                    )

                catalog_columns = resolve_spine_columns(
                    executor,
                    spine_tables,
                    on_progress=on_progress,
                    cached_columns=cached_columns,
                    cached_column_types=cached_column_types,
                    column_types_out=(catalog_column_types := cast(dict[str, dict[str, str]], {})),
                )
                missing_catalog_tables = sorted(
                    t
                    for t in {str(s).strip().lower() for s in spine_tables if str(s).strip()}
                    if t not in catalog_columns
                )
                if missing_catalog_tables:
                    diag = build_diagnostics_from_generate_result(
                        example_sql_snapshot=grp.get("example_sql") or "",
                        catalog_attempted=True,
                        catalog_columns_non_empty=bool(catalog_columns),
                        spine_measure_count=len(spine_measures),
                        spine_dimension_count=len(spine_dims),
                        source_object_types=source_object_types,
                        source_object_resolution_trace=source_object_resolution_trace,
                        missing_catalog_tables=missing_catalog_tables,
                        catalog_required=True,
                    )
                    _fail_catalog_validation(
                        diag,
                        group_id=group_id,
                        example_sql_snapshot=grp.get("example_sql") or "",
                    )

                # Parse example SQL for lineage (best-effort)
                example_sql = grp.get("example_sql", "")
                parse_ctx = _resolve_best_example_sql_context(
                    [example_sql] if example_sql else [],
                    spine_tables,
                    spine_dims,
                    spine_measures,
                    derived_exprs,
                )
                lg = parse_ctx["lineage_graph"]
                ast = parse_ctx["query_ast"]
                prepared_derived = parse_ctx["derived_expressions"]
                prepared_expr_asts = parse_ctx["expression_asts"]
                prepared_composed = parse_ctx["composed_expressions"]

                skeleton, removed, chosen_source = _prepare_bindable_skeleton(
                    spine_tables=spine_tables,
                    spine_joins=spine_joins,
                    spine_dims=spine_dims,
                    spine_measures=spine_measures,
                    derived_expressions=prepared_derived,
                    expression_asts=prepared_expr_asts,
                    composed_expressions=prepared_composed,
                    query_ast=ast,
                    lineage_graph=lg,
                    catalog_columns=catalog_columns,
                    catalog_column_types=catalog_column_types,
                    comment=mv.get("mv_description", ""),
                    allow_unresolved_without_catalog=False,
                    join_attributions=normalize_join_attributions(grp.get("join_attributions")),
                )
                if removed:
                    diag = build_diagnostics_from_generate_result(
                        example_sql_snapshot=grp.get("example_sql") or "",
                        lineage_graph_present=lg is not None,
                        removed_unbound_fields=removed,
                        catalog_attempted=True,
                        catalog_columns_non_empty=True,
                        measure_count=len(skeleton.get("measures") or []),
                        dimension_count=len(skeleton.get("dimensions") or []),
                        spine_measure_count=len(spine_measures),
                        spine_dimension_count=len(spine_dims),
                        chosen_source=chosen_source,
                        derived_expressions=prepared_derived,
                        expression_ast_sql={
                            str(key): value.sql(dialect="databricks")
                            for key, value in (prepared_expr_asts or {}).items()
                            if hasattr(value, "sql")
                        }
                        if prepared_expr_asts
                        else None,
                        source_object_types=source_object_types,
                        source_object_resolution_trace=source_object_resolution_trace,
                        catalog_required=True,
                        fail_on_removed_fields=True,
                    )
                    diag.setdefault("technical", {})["create_path_revalidation"] = True
                    diag["technical"]["preview_compile_probe_sql_preview"] = (
                        str(probe_sql).strip()[:2000] if probe_sql else None
                    )
                    _fail_catalog_validation(
                        diag,
                        group_id=group_id,
                        example_sql_snapshot=grp.get("example_sql") or "",
                    )

                # Regenerate probe SQL from the validated skeleton.
                new_probe = build_compile_probe_sql(skeleton)
                if new_probe:
                    probe_sql = new_probe

        except HTTPException:
            raise
        except Exception as ex:  # noqa: BLE001 - pre-validation is advisory; create still runs the compile probe
            logger.warning("Catalog pre-validation skipped: %s", ex)
        _timing("catalog_validate_end")
    # The probe must bind the DDL that will run, not the skeleton it was generated from.
    probe_sql = edited_probe_sql

    try:
        current_sql_stage = "preflight"
        if on_progress:
            on_progress("preflight", "Submitting a minimal warehouse preflight query…")
        _sql_with_heartbeat(
            "SELECT 1",
            stage_key="sql_poll",
            label="Statement API preflight",
            wait_timeout="10s",
            row_limit=1,
        )
        preflight_succeeded = True
        if probe_sql and str(probe_sql).strip():
            if on_progress:
                on_progress("probe", "Running compile-probe SQL on the warehouse…")
            _timing("probe_sql_start")
            current_sql_stage = "probe"
            _sql_with_heartbeat(
                str(probe_sql).strip(),
                stage_key="sql_poll",
                label="Compile probe",
                cost_phase="compile_probe",
                statement_kind="compile_probe",
            )
            _timing("probe_sql_end")
        if on_progress:
            on_progress("ddl", "Executing CREATE VIEW WITH METRICS on the warehouse…")
        _timing("ddl_start")
        current_sql_stage = "ddl"
        from src.field_map import build_view_scope, reconcile_field_map
        from src.metric_view_generator import drop_one_to_many_from_create_sql, split_create_sql

        try:
            _sql_with_heartbeat(
                ddl,
                stage_key="sql_poll",
                label="CREATE metric view",
                cost_phase="create",
                statement_kind="create_metric_view",
            )
        except Exception as create_err:
            if _one_to_many_rejected(ddl, create_err):
                # The warehouse rejects one_to_many joins (or runs a release without them). Create the view again
                # without those joins and the measures that read them; the reason and the dropped fields are kept
                # in the plan and the field map is reconciled to the YAML that was created.
                ddl, dropped_fields = drop_one_to_many_from_create_sql(ddl)
                _check_create_ddl(mv, ddl, is_admin=is_admin)
                plan = _json_field_dict(mv, "materialization_plan")
                plan["materialization"] = None
                plan["eligibility_reason"] = (
                    "CREATE rejected one_to_many joins; created without them and without materialization: "
                    f"{str(create_err)[:300]}"
                )
                plan["schedule"] = None
                plan["expected_refreshes_per_day"] = 0
                plan["one_to_many_dropped_fields"] = dropped_fields
                created_yaml = split_create_sql(ddl)[1]
                field_map = reconcile_field_map(_json_field_dict(mv, "field_map"), created_yaml)
                execute(
                    f"UPDATE {S}.mv_status SET ddl = %s, materialization_plan = %s::jsonb, field_map = %s::jsonb, "
                    "view_scope = %s::jsonb WHERE id = %s",
                    (
                        ddl,
                        json.dumps(plan, default=str),
                        json.dumps(field_map, default=str),
                        json.dumps(build_view_scope(created_yaml)),
                        mv_status_id,
                    ),
                )
                _log_activity(
                    "MV_ONE_TO_MANY_DROPPED",
                    "mv_status",
                    mv_status_id,
                    f"Created without one_to_many joins: {str(create_err)[:200]}",
                    user_email,
                )
                _sql_with_heartbeat(
                    ddl,
                    stage_key="sql_poll",
                    label="CREATE metric view (without one_to_many joins)",
                    cost_phase="create",
                    statement_kind="create_metric_view",
                )
            elif "METRIC_VIEW_MATERIALIZATION" not in str(create_err):
                raise
            else:
                # The warehouse rejects some materialization shapes (for example invoker-dependent
                # expressions). Create the view once more without the materialization block and keep
                # the reason in the plan, so the view still exists and the rejection stays visible.
                from src.metric_view_generator import create_sql_with_materialization

                ddl = create_sql_with_materialization(ddl, None, planner_config=_planner_config())
                # The fallback runs as the app SP, so it gets the same target and document checks as a create.
                _check_create_ddl(mv, ddl, is_admin=is_admin)
                plan = _json_field_dict(mv, "materialization_plan")
                plan["materialization"] = None
                plan["eligibility_reason"] = (
                    "CREATE rejected the materialization block; created without materialization: "
                    f"{str(create_err)[:300]}"
                )
                plan["schedule"] = None
                plan["expected_refreshes_per_day"] = 0
                execute(
                    f"UPDATE {S}.mv_status SET ddl = %s, materialization_plan = %s::jsonb WHERE id = %s",
                    (ddl, json.dumps(plan, default=str), mv_status_id),
                )
                _log_activity(
                    "MV_MATERIALIZATION_DROPPED",
                    "mv_status",
                    mv_status_id,
                    f"Created without materialization: {str(create_err)[:200]}",
                    user_email,
                )
                _sql_with_heartbeat(
                    ddl,
                    stage_key="sql_poll",
                    label="CREATE metric view (without materialization)",
                    cost_phase="create",
                    statement_kind="create_metric_view",
                )
        _timing("ddl_end")

        uc_tags = mv.get("uc_tags", {})
        if isinstance(uc_tags, str):
            try:
                uc_tags = json.loads(uc_tags)
            except (TypeError, ValueError):
                uc_tags = {}
        description = mv.get("mv_description", "")

        if on_progress:
            on_progress("tags", "Publishing Unity Catalog comments and tags…")
        _timing("uc_tags_start")
        current_sql_stage = "uc_tags"
        _publish_uc_tags(
            executor,
            mv["mv_name"],
            uc_tags or {},
            description or "",
        )
        _timing("uc_tags_end")

        consumer_grants = _grant_consumer_access(
            executor,
            mv,
            creator=user_email,
            include_error_detail=is_admin,
        )
        execute(
            f"UPDATE {S}.mv_status SET status = 'CREATED', refreshed_at = NOW() WHERE id = %s",
            (mv_status_id,),
        )

        _log_activity("MV_CREATED", "mv_status", mv_status_id, f"Created: {mv['mv_name']}", user_email)
        _timing("create_complete_success")
        return {
            "status": "CREATED",
            "mv_status_id": mv_status_id,
            "consumer_grants": consumer_grants,
            "warnings": _broad_consumer_warnings(_consumer_principals(user_email)),
        }

    except Exception as e:  # noqa: BLE001 - every create failure is recorded on the row and as a diagnostic
        from src.mv_diagnostics import build_diagnostics_ddl_failure

        err_text = str(e)[:2000]
        diag = build_diagnostics_ddl_failure(err_text, compile_probe_sql=probe_sql)
        technical = diag.setdefault("technical", {})
        technical["create_mv_stage"] = current_sql_stage
        technical["preflight_succeeded"] = preflight_succeeded
        technical["auth_source"] = auth_source
        technical["workspace_host"] = workspace_host
        technical["warehouse_id"] = warehouse_id
        if isinstance(e, StatementApiError):
            technical["statement_api_status_code"] = e.status_code
            technical["statement_api_response_text"] = e.response_text[:1000]
            technical["statement_kind"] = e.statement_kind
            technical["statement_preview"] = e.statement_preview
        execute(
            f"UPDATE {S}.mv_status SET status = 'FAILED', error_message = %s WHERE id = %s",
            (err_text, mv_status_id),
        )
        _insert_mv_generation_diagnostic(
            diag,
            stage="CREATE_MV",
            group_id=mv.get("group_id"),
            mv_status_id=mv_status_id,
            candidate_id=mv.get("candidate_id"),
            example_sql_snapshot=None,
            user_email=user_email,
        )
        _log_activity("MV_FAILED", "mv_status", mv_status_id, f"Creation failed: {str(e)[:200]}", user_email)
        if is_admin:
            detail = {"message": f"Creation failed: {e}", "diagnostics": diag}
        else:
            # Warehouse text and infrastructure detail stay with admins; the summary and hints stay with the caller.
            detail = {
                "message": "Creation failed. Ask an app admin for the warehouse diagnostics.",
                "diagnostics": redact_payload(diag),
            }
        raise HTTPException(status_code=500, detail=detail)


@router.post("/mv/create")
async def create_mv(request: Request):
    """Execute CREATE VIEW WITH METRICS, then publish UC tags. Use ``stream: true`` for NDJSON progress."""
    body = await _read_json_capped(request, DDL_BODY_LIMIT)
    body_work = {k: v for k, v in body.items() if k != "stream"}
    use_stream = bool(body.get("stream"))
    force_json = _mv_create_force_json_from_env()
    if force_json:
        if use_stream:
            logger.warning(
                "AUMV_MV_CREATE_FORCE_JSON is set: ignoring stream=true for /api/mv/create (diagnostic JSON only)"
            )
        use_stream = False
    logger.info(
        "create_mv_transport mv_status_id=%s requested_stream=%s effective_stream=%s force_json=%s",
        body_work.get("mv_status_id"),
        bool(body.get("stream")),
        use_stream,
        force_json,
    )
    if use_stream:
        return _stream_create_mv(request, body_work)
    return await _run_capped_in_threadpool(request, _execute_create_mv, request, body_work, on_progress=None)


# Example queries validated per metric view (each one is two warehouse statements under the caller's token).
MAX_VALIDATION_EXAMPLES = 10
# Member example rows read before ranking; the ranking needs them all, the cap keeps the top of it.
_MEMBER_EXAMPLE_FETCH_LIMIT = 50


def _example_dedup_key(sql: str) -> str:
    """Whitespace collapsed, trailing semicolons dropped. Case and literals are kept: they change the result."""
    return re.sub(r"\s+", " ", str(sql or "")).strip().rstrip(";").strip()


def _example_source_tables(sql: str) -> set:
    """Qualified tables an example reads (lower case). Empty when the example does not parse."""
    from src.ast_parser import parse_query

    try:
        parsed = parse_query(sql)
    except Exception:  # noqa: BLE001 - an unparseable example ranks last; the rewriter reports it
        return set()
    graph = parsed.lineage_graph
    return {str(t).lower() for t in (graph.source_tables if graph else ())}


# Example candidates for validation: fetched, deduplicated and ranked (rewriting and execution are separate steps).
def _example_candidates_for_mv(mv: dict) -> tuple:
    """(candidates, consensus) for validation.

    Each candidate is ``{"sql": str, "pattern_ids": [...]}``. Members are the view's linked patterns
    (mv_status.linked_pattern_ids) and the group's member_pattern_ids. Candidates are the group's example and each
    member's example and alternatives, deduplicated by normalized text (a duplicate keeps every pattern it belongs
    to). Examples that read only tables the group covers come first. Capped at _MEMBER_EXAMPLE_FETCH_LIMIT. The
    rewriter decides per query; a query that does not fit reports NOT_COVERED without failing the view.
    ``consensus`` is the group's feature list that fit ranks the examples against (src/example_selection.py).
    """
    group_id = mv.get("group_id")
    grp = (
        fetch_one(
            f"SELECT example_sql, member_pattern_ids, source_tables, dimensions, measures, join_features "
            f"FROM {S}.metric_view_candidates WHERE group_id = %s",
            (group_id,),
        )
        if group_id
        else None
    )
    member_ids: list = []
    for pid in _json_field(mv, "linked_pattern_ids") + (_json_field(grp, "member_pattern_ids") if grp else []):
        if pid and pid not in member_ids:
            member_ids.append(pid)

    raw: list = []  # (sql, pattern id or None)
    if grp and grp.get("example_sql"):
        raw.append((str(grp["example_sql"]), None))
    if member_ids:
        placeholders = ", ".join(["%s"] * len(member_ids))
        rows = fetch_all(
            f"SELECT pattern_id, example_sql, alternative_example_sqls FROM {S}.mv_candidates "
            f"WHERE pattern_id IN ({placeholders}) AND example_sql IS NOT NULL "
            f"ORDER BY impact_score DESC LIMIT {_MEMBER_EXAMPLE_FETCH_LIMIT}",
            tuple(member_ids),
        )
        for r in rows:
            pid = r.get("pattern_id")
            raw.append((str(r.get("example_sql") or ""), pid))
            # Alternatives are the member's top examples by consensus fit (src/example_selection.py).
            raw.extend((str(sql or ""), pid) for sql in _json_field(r, "alternative_example_sqls"))

    view_sources = {str(t).lower() for t in _json_field(grp, "source_tables")} if grp else set()
    by_key: dict = {}
    for raw_sql, pid in raw:
        sql = raw_sql.strip()
        key = _example_dedup_key(sql)
        if not sql:
            continue
        if key in by_key:
            if pid is not None:
                by_key[key]["pattern_ids"].append(pid)
            continue
        tables = _example_source_tables(sql) if view_sources else set()
        by_key[key] = {
            "sql": sql,
            "pattern_ids": [pid] if pid is not None else [],
            "fits": bool(tables) and tables <= view_sources,
        }
    # Stable sort: within each rank the impact order of the member rows is kept.
    ranked = sorted(by_key.values(), key=lambda c: 0 if c["fits"] else 1)[:_MEMBER_EXAMPLE_FETCH_LIMIT]
    candidates = [{"sql": c["sql"], "pattern_ids": sorted(set(c["pattern_ids"]), key=str)} for c in ranked]
    consensus = (
        [
            str(x)
            for x in _json_field(grp, "join_features") + _json_field(grp, "dimensions") + _json_field(grp, "measures")
        ]
        if grp
        else []
    )
    return candidates, consensus


def _catalog_columns_for_mv(mv: dict) -> dict | None:
    """Cached catalog columns for the group's sources, so the rewriter maps tokens like mining did."""
    group_id = mv.get("group_id")
    if not group_id:
        return None
    try:
        grp = fetch_one(f"SELECT source_tables FROM {S}.metric_view_candidates WHERE group_id = %s", (group_id,))
        tables = _json_field(grp, "source_tables") if grp else []
        if not tables:
            return None
        columns, _types, _table_types = _fetch_cached_spine_columns(tables)
        return columns or None
    except Exception as exc:  # noqa: BLE001 - mapping without catalog columns is still safe (NOT_COVERED)
        logger.warning("Catalog columns unavailable for validation: %s", exc)
        return None


def _materialized_view_names(mv: dict) -> list:
    plan = _json_field_dict(mv, "materialization_plan")
    block = plan.get("materialization") or {}
    return [v.get("name") for v in (block.get("materialized_views") or []) if v.get("name")]


def _validation_status_from_outcomes(
    outcomes: list,
    *,
    totals_outcomes: Collection[Any] = (),
    unvalidated_measures: Collection[Any] = (),
    unvalidated_dimensions: Collection[Any] = (),
) -> str:
    """Status from the example outcomes, the totals verdicts and the proof per field.

    VALIDATION_FAILED: any MISMATCH (an example or a totals check). VALIDATED: an example MATCHed, every measure is
    proven and every dimension is proven. PARTIALLY_VALIDATED: the same, with some dimensions unproven (finalize needs
    an owner acknowledgement). Otherwise NOT_VALIDATED.
    """
    if "MISMATCH" in outcomes or "MISMATCH" in list(totals_outcomes):
        return "VALIDATION_FAILED"
    if "MATCH" not in outcomes or unvalidated_measures:
        return "NOT_VALIDATED"
    if unvalidated_dimensions:
        return "PARTIALLY_VALIDATED"
    return "VALIDATED"


class CallerCancelled(Exception):
    """The client disconnected; no further statement runs with the caller's token."""

    def __init__(self, message: str = "client disconnected", statement_id: str | None = None):
        super().__init__(message)
        if statement_id:
            self.statement_id = str(statement_id)


class _CallerExecutor:
    """Caller-token SQL executor that stops once the stream has closed.

    After the cancel event is set, no statement is submitted, and a statement that is still being
    polled is cancelled on the warehouse, so the caller's token is not used after disconnect.
    """

    def __init__(self, inner, cancel_event, on_statement=None):
        self._inner = inner
        self._cancel_event = cancel_event
        # Called with (statement_id, statement_kind) for every statement that ran, so the view's
        # validation traffic is recorded and the adoption job can leave it out of the usage counts.
        self._on_statement = on_statement

    def _cancelled(self) -> bool:
        return self._cancel_event is not None and self._cancel_event.is_set()

    def _check(self) -> None:
        if self._cancelled():
            raise CallerCancelled("client disconnected")

    def execute(self, sql, **kwargs):
        self._check()
        caller_on_poll = kwargs.pop("on_poll", None)

        def on_poll(statement_id, state, elapsed):
            if self._cancelled():
                if statement_id:
                    self._inner._cancel(statement_id)
                raise CallerCancelled("client disconnected", statement_id=statement_id)
            if caller_on_poll:
                caller_on_poll(statement_id, state, elapsed)

        try:
            result = self._inner.execute(sql, on_poll=on_poll, **kwargs)
        except Exception as exc:
            # A statement that ran and then failed, timed out or was cancelled still hit the warehouse
            # with the caller's token, so it is recorded (for the adoption exclusion) before re-raising.
            statement_id = getattr(exc, "statement_id", None)
            if statement_id:
                self._record(str(statement_id), sql)
            raise
        if isinstance(result, dict) and result.get("statement_id"):
            self._record(str(result["statement_id"]), sql)
        return result

    def _record(self, statement_id: str, sql) -> None:
        if self._on_statement is None:
            return
        try:
            self._on_statement(statement_id, _validation_statement_kind(sql))
        except Exception as exc:  # noqa: BLE001 - the statement ran; a failed event write must not mask its outcome
            logger.warning("validation statement event not recorded: %s", type(exc).__name__)

    # Describes, EXPLAIN probes and version reads go through execute() too, so they are recorded.
    def execute_fetchall(self, sql):
        result = self.execute(sql)
        return result.get("result", {}).get("data_array", [])

    def get_table_version(self, table_name):
        rows = self.execute_fetchall(f"DESCRIBE HISTORY {table_name} LIMIT 1")
        if rows:
            return int(rows[0][0])
        raise RuntimeError(f"Could not get version for {table_name}")

    def __getattr__(self, name):
        # Any method that runs SQL must go through the wrappers above (statement recording and the cancel
        # check). An unwrapped one, such as a probe_ method, would run on the inner executor unrecorded, so it is refused.
        if name.startswith(("execute", "probe_")):
            raise AttributeError(f"{name} is not available on the caller-bound executor")
        self._check()
        return getattr(self._inner, name)


def _validation_statement_kind(sql) -> str:
    """Statement kind recorded for a validation statement: describe, probe (EXPLAIN) or query."""
    words = strip_probe_marker(sql).lstrip().split(None, 1)
    head = words[0].upper() if words else ""
    return {"DESCRIBE": "describe", "EXPLAIN": "probe"}.get(head, "validation_query")


def _execute_validate_mv(request: Request, body: dict, on_progress=None, cancel_event=None):
    """Validate a created metric view. Results are masked for non-admins (see ``_for_caller``).

    The live caller keeps the structural reason (counts, column names). Sample rows are admin only: a
    row value is literal data, and a sample drawn with another user's masked literal would reveal it.
    """
    from src.validation_engine import public_totals_check

    result = _execute_validate_mv_core(request, body, on_progress=on_progress, cancel_event=cancel_event)
    if not caller_is_admin_or_false(request):
        summary = result.get("summary") or {}
        result = {
            **result,
            "summary": {**summary, "totals_check": public_totals_check(summary.get("totals_check") or {})},
            "details": [{**detail, "sample_diff": None} for detail in (result.get("details") or [])],
        }
    return _for_caller(request, result)


# At most this many NOT_COVERED or ORIGINAL_FAN_OUT examples are recorded per validation (never executed).
MAX_REFUSAL_RECORDS = 3


def _derived_view_scope(mv: dict) -> tuple:
    """(scope, derived) for a row stored before view_scope was kept: the scope is read from the stored DDL YAML."""
    from src.field_map import build_view_scope

    doc = _stored_doc(mv)
    scope = build_view_scope(doc) if doc else {}
    return (scope or None), bool(scope)


def _scope_tables(view_scope) -> list:
    if not view_scope:
        return []
    tables = [view_scope.get("source")] + [join.get("table") for join in view_scope.get("joins") or []]
    return [str(t) for t in tables if t]


def _example_fit(sql: str, consensus: list, catalog_columns) -> float:
    """How closely an example's features match the group's consensus. A tie-break only: unreadable examples score 0."""
    from src.adoption import legacy_coverage_features
    from src.example_selection import fit_score

    try:
        feats = legacy_coverage_features(sql, catalog_columns)
    except Exception:  # noqa: BLE001 - a fit that cannot be computed ranks the example last among equals
        return 0.0
    if not feats:
        return 0.0
    return fit_score(consensus, list(feats["dimensions"]) + list(feats["measures"]) + list(feats["joins"]))


def _example_record(cand: dict, rewrite: dict, view_scope) -> dict:
    from src.mv_query_rewriter import SCOPE_NOT_CHECKED

    rec: dict = {
        "original_sql": cand["sql"],
        "rewritten_sql": rewrite.get("sql"),
        "served_by": None,
        "dimensions": list(rewrite.get("dimensions") or []),
        "measures": list(rewrite.get("measures") or []),
        "pattern_ids": list(cand.get("pattern_ids") or []),
    }
    if view_scope is None:
        rec["scope_reason"] = SCOPE_NOT_CHECKED
    if rewrite.get("note"):
        rec["note"] = rewrite["note"]
    return rec


def _check_example(
    executor, cand: dict, rewrite: dict, mv_name: str, expected_views: list, view_scope, *, full_compare: bool = False
) -> dict:
    """One example's record. Only REWRITTEN examples run; NOT_COVERED and ORIGINAL_FAN_OUT are recorded as they are.

    With *full_compare*, an example that is NOT_COMPARABLE_TOO_LARGE in memory is compared again by the full check.
    """
    from src.mv_query_rewriter import ORIGINAL_FAN_OUT, REWRITTEN
    from src.validation_engine import (
        MATCH,
        MISMATCH,
        NOT_COMPARABLE_TOO_LARGE,
        STALE_MATERIALIZATION,
        is_stale_materialization,
        latest_commit_time,
        probe_materialization,
        run_equivalence,
        run_full_comparison,
    )

    sql = cand["sql"]
    rec = _example_record(cand, rewrite, view_scope)
    if rewrite["outcome"] == ORIGINAL_FAN_OUT:
        # The original double counts, so no comparison can say whether the view is right: recorded, not executed.
        rec.update(outcome=ORIGINAL_FAN_OUT, reason=rewrite.get("reason"))
        return rec
    if rewrite["outcome"] != REWRITTEN:
        rec.update(outcome="NOT_COVERED", reason=rewrite.get("reason"))
        return rec

    equivalence = run_equivalence(executor, sql, rewrite["sql"])
    if full_compare and equivalence["outcome"] == NOT_COMPARABLE_TOO_LARGE:
        equivalence = run_full_comparison(executor, sql, rewrite["sql"])
    rec.update({k: v for k, v in equivalence.items() if k != "outcome"})
    rec["outcome"] = equivalence["outcome"]
    if equivalence["outcome"] in (MATCH, MISMATCH):
        try:
            probe = probe_materialization(executor, mv_name, rewrite["sql"], expected_views)
            rec["served_by"] = probe.get("served_by")
            rec["refresh_status"] = probe.get("refresh_status")
            rec["refresh_time"] = probe.get("refresh_time")
            if equivalence["outcome"] == MISMATCH and rec["served_by"] not in ("base", "pending", "unknown", None):
                watched = list(equivalence.get("source_versions") or {}) + list(
                    equivalence.get("source_refreshes") or {}
                )
                changed = [latest_commit_time(executor, t) for t in watched]
                changed = [c for c in changed if c]
                latest = max(cast(list[str], changed)) if changed else None
                if is_stale_materialization(rec["served_by"], probe.get("refresh_time"), latest):
                    rec["outcome"] = STALE_MATERIALIZATION
                    rec["reason"] = (
                        "served by a materialization refreshed before the source data last changed; "
                        "run the refresh and validate again"
                    )
        except Exception as probe_exc:  # noqa: BLE001 - the comparison stands; the probe is advisory
            logger.info("Materialization probe skipped for %s: %s", mv_name, type(probe_exc).__name__)
    return rec


def _validation_summary(field_map: dict, results: list, totals: dict, view_scope, *, scope_derived: bool) -> dict:
    """The validation summary: outcome counts, the proof per field and the totals verdicts (see validation_engine)."""
    from src.validation_engine import MATCH, field_proofs

    outcomes = [r["outcome"] for r in results]
    matched = [r for r in results if r["outcome"] == MATCH]
    coverage = field_proofs(field_map, results, totals)
    measures = [f for f in coverage if f["kind"] == "measure"]
    dimensions = [f for f in coverage if f["kind"] == "dimension"]
    return {
        "outcomes": {o: outcomes.count(o) for o in sorted(set(outcomes))},
        "queries": len(results),
        "validated_queries": outcomes.count(MATCH),
        "scope_checked": view_scope is not None,
        "scope_derived": bool(scope_derived),
        "validated_measures": [f["name"] for f in measures if f["proven_by"]],
        "unvalidated_measures": [f["name"] for f in measures if not f["proven_by"]],
        "validated_dimensions": [f["name"] for f in dimensions if f["proven_by"]],
        "unvalidated_dimensions": [f["name"] for f in dimensions if not f["proven_by"]],
        "field_coverage": coverage,
        "matched_pattern_ids": sorted({pid for r in matched for pid in r.get("pattern_ids") or []}, key=str),
        "totals_check": dict(totals),
    }


def _validation_reason(status: str, summary: dict, outcomes: list) -> str | None:
    """Plain-language reason for a status that is not VALIDATED (the unproven measures are listed by name)."""
    if status == "VALIDATED":
        return None
    totals = summary.get("totals_check") or {}
    parts = []
    if status == "VALIDATION_FAILED":
        parts.append("A comparison disagreed with the source data. See the mismatched example or totals check.")
    if "MATCH" not in outcomes:
        parts.append("No example query matched the metric view.")
    if summary.get("unvalidated_measures"):
        items = []
        for name in summary["unvalidated_measures"]:
            why = (totals.get(name) or {}).get("reason")
            items.append(
                f"{name} ({why})" if why and (totals.get(name) or {}).get("outcome") == "NOT_CHECKED" else name
            )
        parts.append("Measures not proven by a matching example or a totals check: " + ", ".join(items) + ".")
    if status == "PARTIALLY_VALIDATED":
        parts.append(
            "Dimensions not proven by a matching example: "
            + ", ".join(summary["unvalidated_dimensions"])
            + ". Finalizing needs an owner acknowledgement."
        )
    return " ".join(parts) or None


def _execute_validate_mv_core(request: Request, body: dict, on_progress=None, cancel_event=None):
    """Validate a created metric view: rewrite example queries, compare results, and totals-check each measure.

    Every example of the view's members is rewritten first (pure, no warehouse cost). At most
    MAX_VALIDATION_EXAMPLES of the rewritable ones run, chosen greedily for new field coverage (measures first,
    then dimensions, then fit). NOT_COVERED and ORIGINAL_FAN_OUT examples are recorded, never executed (at most
    MAX_REFUSAL_RECORDS). Each atomic measure is then compared with its own table (validation_engine.run_totals_check).

    Per example the outcome is MATCH, MISMATCH, NOT_COVERED, NOT_COMPARABLE_TOO_LARGE, INCONCLUSIVE_DATA_CHANGED,
    INCONCLUSIVE_EMPTY, STALE_MATERIALIZATION, ORIGINAL_FAN_OUT or ERROR. A field is proven by a MATCH example that
    uses it (a dimension in GROUP BY or WHERE), and a measure also by its own totals MATCH; a composed measure by
    its components. The metric view status is:

    - VALIDATION_FAILED: any MISMATCH, in an example or in a totals check;
    - VALIDATED: an example MATCHed, every measure and every dimension is proven;
    - PARTIALLY_VALIDATED: an example MATCHed, every measure is proven, some dimensions are not;
    - NOT_VALIDATED: otherwise. The summary reason lists the unproven measures.
    """
    from src.example_selection import coverage_order
    from src.mv_query_rewriter import REWRITTEN, rewrite_example
    from src.sql_executor import SQLExecutor
    from src.validation_engine import public_totals_check, run_totals_check

    mv_status_id = body.get("mv_status_id")
    mv = fetch_one(f"SELECT * FROM {S}.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(404, "MV not found")
    require_owner_or_admin(mv, request)
    if mv.get("status") not in ("CREATED", "VALIDATED", "PARTIALLY_VALIDATED", "VALIDATION_FAILED", "NOT_VALIDATED"):
        raise HTTPException(400, f"MV must be in CREATED status to validate, got {mv.get('status')}")
    mv_name = _validate_identifier(mv.get("mv_name", ""), "mv_name")
    user_email = get_user_email(request)

    def _record(status: str, summary: dict, results: list) -> dict:
        # Aggregate values in the totals check are shown to admins live; the stored copy keeps the verdicts only.
        stored = {**summary, "totals_check": public_totals_check(summary.get("totals_check") or {})}
        execute(
            f"UPDATE {S}.mv_status SET status = %s, status_changed_at = NOW(), validation_status = %s, "
            f"validated_at = NOW(), validation_summary = %s::jsonb WHERE id = %s",
            (status, status, json.dumps(stored), mv_status_id),
        )
        for rec in results:
            try:
                insert_with_generated_id(
                    f"{S}.validation_results",
                    f"INSERT INTO {S}.validation_results "
                    "(id, mv_status_id, original_sql, rewritten_sql, outcome, reason, served_by, "
                    "source_versions, overall_pass, row_count_baseline, row_count_mv, sample_diff, details, duration_sec) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb, %s::jsonb, %s)",
                    (
                        mv_status_id,
                        rec.get("original_sql"),
                        rec.get("rewritten_sql"),
                        rec.get("outcome"),
                        rec.get("reason"),
                        rec.get("served_by"),
                        json.dumps(rec.get("source_versions") or {}),
                        rec.get("outcome") == "MATCH",
                        rec.get("baseline_row_count"),
                        rec.get("mv_row_count"),
                        json.dumps([]),  # row values are shown to the caller live, never stored
                        json.dumps(
                            {
                                k: rec.get(k)
                                for k in (
                                    "join_hint",
                                    "refresh_status",
                                    "refresh_time",
                                    "note",
                                    "scope_reason",
                                    "dimensions",
                                    "measures",
                                    "pattern_ids",
                                )
                            }
                        ),
                        None,
                    ),
                )
            except Exception as persist_err:  # noqa: BLE001 - results are also returned to the caller
                logger.warning("Could not persist validation result: %s", persist_err)
        _log_activity(
            "MV_VALIDATED",
            "mv_status",
            mv_status_id,
            f"Validation {status}: " + ", ".join(f"{k}={v}" for k, v in sorted(summary["outcomes"].items())),
            user_email,
        )
        return {
            "status": status,
            "validation_status": status,
            "mv_status_id": mv_status_id,
            "rewrite_tested": bool(results),
            "summary": summary,
            "details": results,
        }

    if mv.get("generation_type") != METRIC_VIEW:
        summary: dict[str, Any] = {"outcomes": {}, "reason": "only metric views are validated by query rewriting"}
        return _record("NOT_VALIDATED", summary, [])

    field_map = _json_field_dict(mv, "field_map")
    if not field_map:
        raise HTTPException(409, "This metric view has no field map; generate it again before validating")
    # A row with no stored scope reads it from the stored DDL, and the summary says so.
    view_scope = _json_field_dict(mv, "view_scope") or None
    scope_derived = False
    if view_scope is None:
        view_scope, scope_derived = _derived_view_scope(mv)

    candidates, consensus = _example_candidates_for_mv(mv)
    if not candidates:
        summary = _validation_summary(field_map, [], {}, view_scope, scope_derived=scope_derived)
        summary.update(reason="no example SQL available", examples_available=0, examples_executed=0)
        return _record("NOT_VALIDATED", summary, [])

    # The caller's own token: UC privileges, row filters and column masks apply to the comparison.
    executor = _CallerExecutor(
        SQLExecutor(get_workspace_host(), get_warehouse_id(), current_user_token(request)),
        cancel_event,
        on_statement=lambda statement_id, kind: _record_mv_statement_event(
            mv_status_id=mv_status_id,
            mv_name=mv_name,
            phase="validation",
            statement_id=statement_id,
            statement_kind=kind,
        ),
    )
    catalog_columns = _catalog_columns_for_mv(mv)
    expected_views = _materialized_view_names(mv)

    # Rewrite everything first: no warehouse cost, and the coverage choice needs every rewrite.
    rewrites = [
        rewrite_example(cand["sql"], mv_name, field_map, catalog_columns, view_scope=view_scope) for cand in candidates
    ]
    runnable = [i for i, rw in enumerate(rewrites) if rw["outcome"] == REWRITTEN]
    order = coverage_order(
        [
            {
                "measures": rewrites[i].get("measures") or [],
                "dimensions": rewrites[i].get("dimensions") or [],
                "fit": _example_fit(candidates[i]["sql"], consensus, catalog_columns),
            }
            for i in runnable
        ],
        MAX_VALIDATION_EXAMPLES,
    )
    chosen = [runnable[j] for j in order]
    refused = [i for i, rw in enumerate(rewrites) if rw["outcome"] != REWRITTEN][:MAX_REFUSAL_RECORDS]
    total = len(chosen)
    if on_progress:
        on_progress("init", f"Found {len(candidates)} example SQL(s); running {total} against the metric view…")

    full_compare = bool(body.get("full_compare"))
    results: list = []
    for n, i in enumerate(chosen):
        if on_progress:
            on_progress(f"query_{n + 1}", f"Validating query {n + 1}/{total}: comparing results…")
        results.append(
            _check_example(
                executor,
                candidates[i],
                rewrites[i],
                mv_name,
                expected_views,
                view_scope,
                full_compare=full_compare,
            )
        )
    for i in refused:
        results.append(_check_example(executor, candidates[i], rewrites[i], mv_name, expected_views, view_scope))

    if on_progress:
        on_progress("totals", "Checking each measure against its source table…")
    sources = _scope_tables(view_scope)
    blocked = {key.lower() for key in _policy_blockers(executor, sources)} if sources else set()
    totals = run_totals_check(
        executor,
        mv_name,
        field_map,
        view_scope,
        blocked_tables=blocked,
        expected_names=expected_views,
    )

    outcomes = [r["outcome"] for r in results]
    summary = _validation_summary(field_map, results, totals, view_scope, scope_derived=scope_derived)
    status = _validation_status_from_outcomes(
        outcomes,
        totals_outcomes=[v.get("outcome") for v in totals.values()],
        unvalidated_measures=summary["unvalidated_measures"],
        unvalidated_dimensions=summary["unvalidated_dimensions"],
    )
    summary["reason"] = _validation_reason(status, summary, outcomes)
    summary["examples_available"] = len(candidates)
    summary["examples_executed"] = len(chosen)
    if full_compare:
        summary["full_compare_used"] = True
    return _record(status, summary, results)


def _stream_validate_mv(request: Request, body: dict) -> StreamingResponse:
    slot = acquire_mv_stream_slot(get_user_email(request))
    try:
        cancel = threading.Event()

        def run_validation(req: Request, body_work: dict, on_progress=None):
            try:
                return _execute_validate_mv(req, body_work, on_progress=on_progress, cancel_event=cancel)
            except CallerCancelled:
                raise HTTPException(499, detail="Validation stopped because the client disconnected.")

        async def ndjson_iter():
            async for chunk in _mv_ndjson_stream(
                request,
                body,
                "validate_mv",
                run_validation,
                cancel_event=cancel,
                slot=slot,
            ):
                yield chunk

        return _ndjson_streaming_response(ndjson_iter(), slot=slot)
    except BaseException:
        slot.release()
        raise


@router.post("/mv/validate")
async def validate_mv(request: Request):
    """Validate a created MV: rewrite and compare example queries, then totals-check each measure.

    The status is VALIDATED, PARTIALLY_VALIDATED (some dimensions not proven), NOT_VALIDATED or VALIDATION_FAILED;
    the summary lists the proven and unproven measures and dimensions. Set ``"stream": true`` in the JSON body to receive ``application/x-ndjson``
    with ``progress`` events then a final ``complete`` event. Set ``"full_compare": true`` to run the full check on the
    examples that are too large to compare in memory.
    """
    body = await _read_json_capped(request, ACTION_BODY_LIMIT)
    stream = bool(body.get("stream"))
    body_work = {k: v for k, v in body.items() if k != "stream"}
    if stream:
        return _stream_validate_mv(request, body_work)
    return await _run_capped_in_threadpool(request, _execute_validate_mv, request, body_work, on_progress=None)


def _analysis_window(cfg: dict) -> tuple:
    """(window start date string, window length in days) from the discovery config."""
    from datetime import date

    start = cfg.get("analysis_start_date")
    end = cfg.get("analysis_end_date")
    try:
        days = (date.fromisoformat(str(end)) - date.fromisoformat(str(start))).days + 1
    except (TypeError, ValueError):
        days = 7
    return start, float(max(days, 1))


def _member_example_sqls(group_id, limit: int = 50) -> list:
    """Example and alternative SQL of the group's member patterns, deduplicated, at most *limit*."""
    grp = fetch_one(f"SELECT member_pattern_ids FROM {S}.metric_view_candidates WHERE group_id = %s", (group_id,))
    ids = _json_field(grp, "member_pattern_ids") if grp else []
    if not ids:
        return []
    placeholders = ", ".join(["%s"] * len(ids))
    rows = fetch_all(
        f"SELECT example_sql, alternative_example_sqls FROM {S}.mv_candidates WHERE pattern_id IN ({placeholders})",
        tuple(ids),
    )
    out: list = []
    for row in rows:
        for sql in [row.get("example_sql"), *(_json_field(row, "alternative_example_sqls") or [])]:
            if sql and sql not in out:
                out.append(sql)
            if len(out) >= limit:
                return out
    return out


def _planner_members(group_id, candidate_id) -> list:
    """Member patterns (frequency, duration, features, consumption profile) for the planner."""
    if group_id:
        grp = fetch_one(f"SELECT member_pattern_ids FROM {S}.metric_view_candidates WHERE group_id = %s", (group_id,))
        ids = _json_field(grp, "member_pattern_ids") if grp else []
        if not ids:
            return []
        placeholders = ", ".join(["%s"] * len(ids))
        rows = fetch_all(
            f"SELECT pattern_id, frequency, avg_duration_sec, full_features, feature_path, consumption_profile "
            f"FROM {S}.mv_candidates WHERE pattern_id IN ({placeholders})",
            tuple(ids),
        )
    elif candidate_id:
        rows = fetch_all(
            f"SELECT pattern_id, frequency, avg_duration_sec, full_features, feature_path, consumption_profile "
            f"FROM {S}.mv_candidates WHERE id = %s",
            (candidate_id,),
        )
    else:
        return []
    members = []
    for r in rows:
        profile = r.get("consumption_profile")
        if isinstance(profile, str):
            profile = json.loads(profile) if profile else None
        members.append(
            {
                "pattern_id": r.get("pattern_id"),
                "frequency": int(r.get("frequency") or 0),
                "avg_duration_sec": float(r.get("avg_duration_sec") or 0.0),
                "features": _json_field(r, "full_features") or _json_field(r, "feature_path"),
                "consumption_profile": profile if isinstance(profile, dict) else None,
            }
        )
    return members


def _policy_blockers(executor, sources: list) -> dict:
    """Sources with row filters or column masks (materialization is not allowed on them).

    A view is checked through the tables behind it (src/view_resolution.py), and a filter or mask found there is
    reported on the view. information_schema.row_filters / column_masks are read per catalog. The check fails closed:
    an unreadable catalog marks its sources ``policy_unreadable``, and a view that cannot be expanded is
    ``view_unresolved``.
    """
    from src.view_resolution import resolve_view_leaves

    resolved = resolve_view_leaves(executor, [str(s) for s in sources])
    checked: dict = {}  # table to check (lowercase) -> sources it stands for
    blockers: dict = {}
    for fqn in sources:
        key = str(fqn).replace("`", "").strip().lower()
        if key in resolved["unresolved"]:
            blockers[str(fqn)] = "view_unresolved"
            continue
        for table in resolved["leaves"].get(key) or [key]:
            checked.setdefault(table, set()).add(str(fqn))
    by_catalog: dict = {}
    for table in checked:
        parts = table.split(".")
        if len(parts) == 3:
            by_catalog.setdefault(parts[0], set()).add(table)
    for catalog, wanted in by_catalog.items():
        try:
            _validate_identifier(catalog, "catalog")
        except ValueError:
            continue
        for kind, view in (("row_filter", "row_filters"), ("column_mask", "column_masks")):
            try:
                rows = executor.execute_fetchall(
                    f"SELECT table_catalog, table_schema, table_name FROM `{catalog}`.information_schema.{view}"
                )
            except Exception as exc:  # noqa: BLE001 - fail closed: unknown policy state allows no materialization
                logger.info("information_schema.%s not readable for %s: %s", view, catalog, str(exc)[:160])
                for table in wanted:
                    for fqn in checked[table]:
                        blockers.setdefault(fqn, "policy_unreadable")
                continue
            for row in rows or []:
                table = f"{row[0]}.{row[1]}.{row[2]}".lower()
                if table in wanted:
                    for fqn in checked[table]:
                        blockers.setdefault(fqn, kind)
    return blockers


def _plan_materialization_for_generate(
    *,
    result: dict,
    group_id,
    candidate_id,
    executor,
    cfg: dict,
    cached_column_types: dict | None,
    cached_table_types: dict | None,
) -> dict:
    """Plan grains and schedule, then re-render the YAML and DDL with the planned block."""
    from src.consumption_profile import rollup_consumption_profiles
    from src.materialization_planner import parse_planner_config, plan_materialization
    from src.measure_grain import has_one_to_many
    from src.metric_view_generator import render_with_materialization
    from src.source_object_metadata import freshness_for_sources

    members = _planner_members(group_id, candidate_id)
    window_start, window_days = _analysis_window(cfg)
    profiles = [m["consumption_profile"] for m in members if m.get("consumption_profile")]
    total_frequency = sum(m["frequency"] for m in members)
    if profiles:
        profile = rollup_consumption_profiles(profiles, window_days)
    else:
        profile = {
            "window_days": window_days,
            "reads": total_frequency,
            "reads_per_day": round(total_frequency / window_days, 4),
            "hour_histogram": [0] * 24,
            "first_read_p10_hour": None,
            "periodic_sources": [],
        }
    sources = [str(s) for s in (result.get("source_tables") or [])]
    freshness = freshness_for_sources(executor, sources, cached_table_types or {}, window_start)
    policy = _policy_blockers(executor, sources)
    plan = plan_materialization(
        members=members,
        field_map=result.get("field_map") or {},
        profile=profile,
        freshness=freshness,
        sources=sources,
        policy_blockers=policy,
        column_types=cached_column_types or {},
        # A one_to_many join aggregates its table at its own grain: only exact grain matches are served.
        exact_only_joins=has_one_to_many(result.get("skeleton") or {}),
        config=parse_planner_config(cfg),
    )
    if not profiles:
        plan["rationale"].insert(0, "No consumption history for these patterns yet; schedule uses default timing.")
    from src.metric_view_generator import materialization_blocked_reason

    blocked = materialization_blocked_reason(result.get("skeleton") or {})
    if blocked and plan.get("eligible"):
        plan.update({"eligible": False, "eligibility_reason": blocked, "materialization": None, "schedule": None})
    yaml_str, create_sql = render_with_materialization(
        result["skeleton"], result["full_name"], plan.get("materialization")
    )
    result["yaml"] = yaml_str
    result["create_sql"] = create_sql
    return plan


def _expected_refreshes(schedule: str) -> int:
    from src.materialization_planner import expected_refreshes_per_day

    return expected_refreshes_per_day(schedule)


@router.post("/mv/finalize")
async def finalize_mv(request: Request):
    """Finalize a metric view.

    VALIDATED finalizes. PARTIALLY_VALIDATED needs ``acknowledge_unvalidated_dimensions: true`` (the owner or an admin);
    the 409 detail and the activity log name the unproven dimensions. NOT_VALIDATED and VALIDATION_FAILED need the
    admin ``force`` with a reason. Only the proven fields and the patterns they cover enter the coverage snapshot.
    """
    body = await _read_json_capped(request, ACTION_BODY_LIMIT)
    return await run_in_threadpool(_finalize_mv, request, body)


def _coverage_tokens(field_map: dict, proven_dimensions: set, proven_measures: set) -> tuple:
    """Proven fields as the coverage snapshot stores them: the feature tokens discovery compares patterns with."""
    from src.measure_tokens import COMPOSED_MEASURE_FUNC
    from src.pattern_merger import _normalize_identifier_token, _normalize_measure_inner

    dims: set = set()
    measures: set = set()
    for key, entry in field_map.items():
        name = str(entry.get("name") or "")
        token = str(key)
        if entry.get("kind") == "dimension" and name in proven_dimensions:
            dims.add(_normalize_identifier_token(token))
        elif entry.get("kind") == "measure" and name in proven_measures:
            if token.startswith("compose#"):
                measures.add(f"{COMPOSED_MEASURE_FUNC},{token}")
            else:
                measures.add(_normalize_measure_inner(token))
    return sorted(dims), sorted(measures)


def _covered_pattern_ids(
    linked_pids: list, summary: dict, cov_tables: list, cov_joins: list, cov_dims: list, cov_measures: list
) -> list:
    """Linked patterns the finalized view covers: their example MATCHed, or their features are proven fields."""
    from src.pattern_merger import _parse_features, is_covered_by

    pending = [pid for pid in linked_pids if pid]
    if not pending:
        return []
    matched = {str(pid) for pid in summary.get("matched_pattern_ids") or []}
    placeholders = ", ".join(["%s"] * len(pending))
    rows = fetch_all(
        f"SELECT pattern_id, full_features, feature_path FROM {S}.mv_candidates WHERE pattern_id IN ({placeholders})",
        tuple(pending),
    )
    by_pid = {str(r.get("pattern_id")): r for r in rows}
    covered = []
    for pid in pending:
        if str(pid) in matched:
            covered.append(pid)
            continue
        row = by_pid.get(str(pid))
        if not row:
            continue
        feats = _parse_features(_json_field(row, "full_features") or _json_field(row, "feature_path"))
        if is_covered_by(
            sorted(feats["tables"]),
            sorted(feats["dimensions"]),
            sorted(feats["measures"]),
            cov_tables,
            cov_dims,
            cov_measures,
            sorted(feats["joins"]),
            cov_joins,
        ):
            covered.append(pid)
    return covered


def _finalize_mv(request: Request, body: dict):
    mv_status_id = body.get("mv_status_id")
    mv = fetch_one(f"SELECT * FROM {S}.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(404, "MV not found")
    require_owner_or_admin(mv, request)
    user_email = get_user_email(request)

    validation_status = mv.get("validation_status") or "NOT_RUN"
    fully = validation_status == "VALIDATED"
    partial = validation_status == "PARTIALLY_VALIDATED"
    ack = body.get("acknowledge_unvalidated_dimensions") is True
    force = bool(body.get("force"))
    reason = str(body.get("reason") or "").strip()
    if str(mv.get("status") or "") == "REJECTED":
        raise HTTPException(409, "This metric view was rolled back; generate it again before finalizing.")
    if force and not caller_is_admin(request):
        raise HTTPException(403, "Finalizing without a passing validation is limited to app admins.")
    summary = _json_field_dict(mv, "validation_summary")
    unvalidated_dims = [str(d) for d in summary.get("unvalidated_dimensions") or []]
    if partial and not ack:
        raise HTTPException(
            409,
            detail={
                "message": (
                    "Some dimensions are not proven by a matching example. Send "
                    "acknowledge_unvalidated_dimensions=true to finalize with them unvalidated."
                ),
                "validation_status": validation_status,
                "unvalidated_dimensions": unvalidated_dims,
            },
        )
    if not fully and not partial and not (force and reason):
        raise HTTPException(
            409,
            detail={
                "message": (
                    "Validation must pass before finalize. Run Validate first, or send force=true "
                    "with a reason to finalize without a passing validation."
                ),
                "validation_status": validation_status,
            },
        )
    accepted = fully or partial
    if accepted and "validated_measures" not in summary:
        # A validation recorded before field-level proof has no per-field verdicts: the snapshot cannot be built from it.
        raise HTTPException(
            409,
            detail={
                "message": "This validation was recorded before field-level proof existed. Validate again before finalizing.",
                "validation_status": validation_status,
            },
        )

    group_id = mv.get("group_id")
    cov_tables, cov_joins = [], []
    group_candidate_id = None
    if group_id:
        grp = fetch_one(
            f"SELECT id, source_tables, join_features FROM {S}.metric_view_candidates WHERE group_id = %s",
            (group_id,),
        )
        if grp:
            group_candidate_id = grp["id"]
            cov_tables = _json_field(grp, "source_tables")
            cov_joins = _json_field(grp, "join_features")

    execute(
        f"UPDATE {S}.mv_status SET status = 'FINALIZED', finalized_at = NOW(), usage_state = 'NEW' WHERE id = %s",
        (mv_status_id,),
    )

    linked_pids = _json_field(mv, "linked_pattern_ids")
    covered_pids: list = []
    if accepted:
        # The snapshot holds proven fields only, so adoption and discovery never claim a field no example or totals check proved.
        field_map = _json_field_dict(mv, "field_map")
        proven_measures = {str(m) for m in summary.get("validated_measures") or []}
        proven_dimensions = {str(d) for d in summary.get("validated_dimensions") or []}
        cov_dims, cov_measures = _coverage_tokens(field_map, proven_dimensions, proven_measures)
        execute(
            f"UPDATE {S}.mv_status SET coverage_source_tables = %s::jsonb, coverage_join_features = %s::jsonb, "
            f"coverage_dimensions = %s::jsonb, coverage_measures = %s::jsonb, group_candidate_id = %s "
            f"WHERE id = %s",
            (
                json.dumps(cov_tables),
                json.dumps(cov_joins),
                json.dumps(cov_dims),
                json.dumps(cov_measures),
                group_candidate_id,
                mv_status_id,
            ),
        )
        if group_id:
            execute(
                f"UPDATE {S}.metric_view_candidates SET current_mv_status_id = %s, "
                f"group_state = 'FINALIZED' WHERE group_id = %s",
                (mv_status_id, group_id),
            )
        covered_pids = _covered_pattern_ids(linked_pids, summary, cov_tables, cov_joins, cov_dims, cov_measures)
        if covered_pids:
            placeholders = ", ".join(["%s"] * len(covered_pids))
            note = "validated and finalized" if fully else "proven fields validated and finalized"
            execute(
                f"UPDATE {S}.mv_candidates SET candidate_state = 'COVERED', "
                f"covered_by_mv_status_id = %s, suppression_reason = %s "
                f"WHERE pattern_id IN ({placeholders}) AND candidate_state = 'ACTIVE'",
                (mv_status_id, note, *covered_pids),
            )
    elif group_id:
        # Forced finalize without validation: keep the pointer, do not mark patterns or the group covered.
        execute(
            f"UPDATE {S}.metric_view_candidates SET current_mv_status_id = %s WHERE group_id = %s",
            (mv_status_id, group_id),
        )

    if partial:
        event = "MV_FINALIZED_PARTIAL"
        message = (
            f"Finalized: {mv['mv_name']} (validation: {validation_status}); unvalidated dimensions "
            f"acknowledged: {', '.join(unvalidated_dims) or 'none'}"
        )
    elif not accepted:
        event = "MV_FINALIZED_FORCED"
        message = (
            f"Finalized: {mv['mv_name']} (validation: {validation_status}); forced without passing validation: {reason}"
        )
    else:
        event = "MV_FINALIZED"
        message = f"Finalized: {mv['mv_name']} (validation: {validation_status})"
    _log_activity(event, "mv_status", mv_status_id, message, user_email)
    return {
        "status": "FINALIZED",
        "mv_status_id": mv_status_id,
        "validation_status": validation_status,
        "forced": not accepted,
        "reason": reason or None,
        "covered_patterns": bool(covered_pids),
        "covered_pattern_ids": [str(pid) for pid in covered_pids],
        "acknowledged_unvalidated_dimensions": unvalidated_dims if partial else [],
    }


@router.put("/mv/{mv_status_id}/schedule")
async def update_materialization_schedule(mv_status_id: int, request: Request):
    """Replace the planned refresh schedule of a metric view (edits the stored DDL)."""
    body = await _read_json_capped(request, ACTION_BODY_LIMIT)
    return await run_in_threadpool(_update_materialization_schedule, mv_status_id, request, body)


def _update_materialization_schedule(mv_status_id: int, request: Request, body: dict):
    from src.materialization_planner import valid_schedule
    from src.metric_view_generator import create_sql_with_materialization

    schedule = str(body.get("schedule") or "").strip()
    if not valid_schedule(schedule):
        raise HTTPException(
            400,
            "schedule must be 'every N hours' (N from 1 to 24) or CRON '<quartz expression>' AT TIME ZONE 'UTC'",
        )
    # Refresh schedules are an admin decision: they change how often the view reads its sources.
    require_admin(request)
    mv = fetch_one(f"SELECT * FROM {S}.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(404, "MV not found")
    if mv.get("generation_type") != METRIC_VIEW:
        raise HTTPException(409, "Only metric view schedules can be changed here.")
    plan = _json_field_dict(mv, "materialization_plan")
    block = plan.get("materialization")
    if not block:
        raise HTTPException(409, "No materialization is planned for this metric view")
    block = {**block, "schedule": schedule}
    plan["materialization"] = block
    plan["schedule"] = schedule
    plan["schedule_rule"] = "user_override"
    plan["expected_refreshes_per_day"] = _expected_refreshes(schedule)
    plan.setdefault("rationale", []).append(f"Schedule set by the user: {schedule}")
    # The rewritten DDL goes through the same strict checks as any edit, with the refresh cap.
    catalog, schema = _output_catalog_schema()
    try:
        new_ddl = create_sql_with_materialization(mv["ddl"], block, planner_config=_planner_config())
        parsed = parse_metric_view_ddl(new_ddl)
        check_target(new_ddl, mv_name=str(mv.get("mv_name") or ""), output_catalog=catalog, output_schema=schema)
        metric_view_doc_tables(parsed.doc, planner_config=_planner_config())
    except DDLRejected as exc:
        raise HTTPException(400, str(exc)) from exc
    # A new refresh schedule changes the DDL, so it needs the same re-validation as any DDL edit.
    execute(
        f"UPDATE {S}.mv_status SET ddl = %s, materialization_plan = %s::jsonb, approved_ddl = %s, "
        f"{_REVALIDATE_SQL} WHERE id = %s",
        (new_ddl, json.dumps(plan, default=str), new_ddl, mv_status_id),
    )
    return {
        "status": "updated",
        "schedule": schedule,
        "expected_refreshes_per_day": plan["expected_refreshes_per_day"],
        "revalidation_required": True,
    }


@router.post("/mv/rollback")
async def rollback_mv(request: Request):
    """DROP the view and mark the row REJECTED. If the DROP fails the row keeps its status."""
    body = await _read_json_capped(request, ACTION_BODY_LIMIT)
    return await run_in_threadpool(_rollback_mv, request, body)


def _rollback_mv(request: Request, body: dict):
    mv_status_id = body.get("mv_status_id")
    mv = fetch_one(f"SELECT * FROM {S}.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(404, "MV not found")
    require_owner_or_admin(mv, request)
    # A MATERIALIZED_VIEW row's object may still exist in UC: only an admin can drop it.
    if str(mv.get("generation_type") or "").strip().upper() == LEGACY_MATERIALIZED_VIEW:
        if not caller_is_admin(request):
            raise HTTPException(409, LEGACY_TYPE_MESSAGE)
    # A finalized view is in use: rolling it back drops the object it serves, so only an admin does that.
    if str(mv.get("status") or "") == "FINALIZED" and not caller_is_admin(request):
        raise HTTPException(409, "This metric view is finalized. Only an app admin can roll it back.")
    user_email = get_user_email(request)
    mv_name = str(mv.get("mv_name") or "")
    try:
        _validate_identifier(mv_name, "mv_name")
        target = quote_fqn(mv_name)
    except (ValueError, DDLRejected) as exc:
        raise HTTPException(400, f"Invalid metric view name: {exc}") from exc

    # MATERIALIZED_VIEW rows are materialized views (admin only); every other row is a metric view.
    is_legacy = str(mv.get("generation_type") or "").strip().upper() == LEGACY_MATERIALIZED_VIEW
    drop_kind = "MATERIALIZED VIEW" if is_legacy else "VIEW"
    # Only the row that created the object drops it, and only when no other live row uses the name.
    # Any other rollback marks the row REJECTED and leaves the Unity Catalog object in place.
    drop_object = _row_created_object(mv) and not _active_rows_named(mv_name, exclude_id=mv_status_id)
    if drop_object:
        try:
            from src.sql_executor import SQLExecutor

            executor = SQLExecutor(get_workspace_host(), get_warehouse_id(), get_app_bearer_token())
            executor.execute(f"DROP {drop_kind} IF EXISTS {target}")
        except Exception as exc:  # reported to the caller; the row keeps its status
            error_id = new_error_id()
            logger.warning("Failed to DROP %s error_id=%s: %s", mv_name, error_id, str(exc)[:500])
            _log_activity(
                "MV_ROLLBACK_FAILED",
                "mv_status",
                mv_status_id,
                f"Rollback could not drop {mv_name}: {str(exc)[:200]}",
                user_email,
            )
            if caller_is_admin_or_false(request):
                detail = f"Could not drop {mv_name}; the metric view was not rolled back. {str(exc)[:200]}"
            else:
                detail = "Could not drop the metric view; it was not rolled back. Ask an app admin for the details."
            raise HTTPException(
                status_code=502,
                detail=f"{detail} (error_id {error_id})",
            ) from exc

    execute(
        f"UPDATE {S}.mv_status SET status = 'REJECTED' WHERE id = %s",
        (mv_status_id,),
    )
    message = (
        f"Rolled back: {mv_name}"
        if drop_object
        else (
            f"Rolled back: {mv_name} (object left in place: this row did not create it, or another row uses the name)"
        )
    )
    _log_activity("MV_ROLLED_BACK", "mv_status", mv_status_id, message, user_email)
    return {"status": "REJECTED", "mv_status_id": mv_status_id, "dropped": drop_object}


@router.put("/mv/{mv_status_id}/ddl")
async def update_ddl(mv_status_id: int, request: Request):
    """Replace a metric view's DDL. Only strict metric view statements for the registered target pass."""
    body = await _read_json_capped(request, DDL_BODY_LIMIT)
    return await run_in_threadpool(_update_ddl, mv_status_id, request, body)


def _update_ddl(mv_status_id: int, request: Request, body: dict):
    new_ddl = body.get("ddl", "")
    if not new_ddl:
        raise HTTPException(400, "DDL is required")
    if len(str(new_ddl).encode("utf-8")) > DDL_BODY_LIMIT:
        raise HTTPException(413, f"DDL is larger than {DDL_BODY_LIMIT // 1024} KB")
    mv = fetch_one(f"SELECT * FROM {S}.mv_status WHERE id = %s", (mv_status_id,))
    if not mv:
        raise HTTPException(404, "MV not found")
    require_owner_or_admin(mv, request)
    _refuse_legacy_row(mv)
    is_admin = caller_is_admin(request)
    if str(mv.get("status") or "") == "FINALIZED" and not is_admin:
        raise HTTPException(409, "This metric view is finalized. Only an app admin can change its DDL.")
    catalog, schema = _output_catalog_schema()
    if not is_admin:
        # An owner's edit is applied to the stored statement: the submitted expressions are never used.
        new_ddl = _owner_metadata_ddl(mv, new_ddl, catalog=catalog, schema=schema)
    try:
        parsed = parse_metric_view_ddl(new_ddl)
        check_target(new_ddl, mv_name=str(mv.get("mv_name") or ""), output_catalog=catalog, output_schema=schema)
        # Strict document checks (keys, expressions, functions, materialization, references) apply
        # to every caller. A reference left dangling by a removal is refused here with its reason.
        metric_view_doc_tables(parsed.doc, planner_config=_planner_config())
    except DDLRejected as exc:
        raise HTTPException(400, _ddl_refusal(exc, is_admin=is_admin)) from exc
    # An edited YAML can name new sources and joins, so the caller must be able to read them too.
    _enforce_mv_source_access(
        request,
        group_id=mv.get("group_id"),
        candidate_id=mv.get("candidate_id"),
        edited_doc=parsed.doc,
        mv_status_id=mv.get("id"),
    )
    if not is_admin:
        _require_metadata_only_edit(_stored_doc(mv), parsed.doc)

    from src.field_map import build_view_scope, reconcile_field_map

    # An edited definition invalidates any earlier validation, and a view that already exists
    # in Unity Catalog must be re-created from the new DDL before it can be validated again.
    # A finalized view that an admin edits goes back to PREVIEWING and must be validated again.
    previous = _json_field_dict(mv, "field_map")
    reconciled = reconcile_field_map(previous, parsed.yaml_text)
    dropped = sorted((entry.get("name") or token) for token, entry in previous.items() if token not in reconciled)
    # An admin's edit becomes the approved structure; an owner's edit is metadata-only, so the
    # approved structure stays as it was.
    approved_sql = ", approved_ddl = %s" if is_admin else ""
    # The view scope follows the YAML, so the rewriter checks examples against what the view now reads.
    scope = build_view_scope(parsed.yaml_text)
    params = (new_ddl, json.dumps(reconciled), json.dumps(scope), *((new_ddl,) if is_admin else ()), mv_status_id)
    execute(
        f"UPDATE {S}.mv_status SET ddl = %s, field_map = %s::jsonb, view_scope = %s::jsonb{approved_sql}, "
        f"{_REVALIDATE_SQL} WHERE id = %s",
        params,
    )
    return {
        "status": "updated",
        "field_map_entries": len(reconciled),
        "dropped_fields": dropped,
        "revalidation_required": True,
    }
