"""Databricks auth helpers for app SP and optional user identity headers."""

import hashlib
import logging
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Optional

import requests
from databricks.sdk.core import Config
from fastapi import HTTPException, Request

from src.version import USER_AGENT

logger = logging.getLogger(__name__)

_sp_config: Optional[Config] = None
_LOCAL_DEV_TOKEN_ENV = "DATABRICKS_TOKEN"
ADMIN_CACHE_TTL_SEC = 300.0
_ADMIN_GROUP = "admins"
_CONTEXT_CACHE: dict[str, tuple[float, "CallerContext"]] = {}
_CONTEXT_LOCK = threading.Lock()
_CONTEXT_CACHE_MAX = 1024


@dataclass(frozen=True)
class CallerContext:
    """Identity of the caller resolved through their own (OBO) token. Never holds the token."""

    user_name: str
    identities: frozenset  # lower-cased userName and emails, used for owner matching
    groups: frozenset
    is_admin: bool


def get_sp_config() -> Config:
    """Service Principal config, auto-detected from injected env vars."""
    global _sp_config
    if _sp_config is None:
        _sp_config = Config()
    return _sp_config


def get_workspace_host() -> str:
    cfg = get_sp_config()
    return cfg.host.rstrip("/")


def get_warehouse_id() -> str:
    wid = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
    if not wid:
        raise RuntimeError("DATABRICKS_WAREHOUSE_ID not configured")
    return wid


def get_local_dev_bearer_token() -> str | None:
    """Explicit local-development PAT fallback for tooling outside Databricks Apps."""
    token = (os.getenv(_LOCAL_DEV_TOKEN_ENV) or "").strip()
    return token or None


def get_user_email(request: Request) -> str:
    """Best-effort extraction of user identity."""
    email = request.headers.get("x-forwarded-email", "")
    if not email:
        email = request.headers.get("x-forwarded-user", "unknown")
    return email


def _extract_bearer_token_from_headers(headers: dict, *, error_detail: str) -> str:
    raw = (headers.get("Authorization") or "").strip()
    if raw.lower().startswith("bearer "):
        raw = raw[7:].strip()
    if not raw:
        raise HTTPException(status_code=503, detail=error_detail)
    return raw


def get_app_bearer_token() -> str:
    """OAuth bearer token for workspace APIs using the app service principal."""
    cfg = get_sp_config()
    return _extract_bearer_token_from_headers(
        cfg.authenticate(),
        error_detail=(
            "Cannot authenticate to Databricks using the app service principal. "
            "Verify the app resources and Databricks Apps runtime credentials."
        ),
    )


def get_serving_bearer_token() -> str:
    """
    OAuth bearer token for Model Serving (OpenAI-compatible /invocations).

    Uses the **app service principal** (DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET in
    Databricks Apps), which must have **Can query** on the endpoint via an app **resource**
    (recommended). Do not use the user's x-forwarded-access-token here - user OAuth scopes
    often exclude serving unless explicitly added.

    In local development, ``Config()`` may resolve CLI/PAT auth explicitly configured for the user.
    """
    return _extract_bearer_token_from_headers(
        get_sp_config().authenticate(),
        error_detail=(
            "Cannot authenticate to Databricks for Model Serving. "
            "In Apps, ensure the app has a serving-endpoint resource with Can query."
        ),
    )


# --- Caller identity and authorization (OBO) -------------------------------------------------
#
# The app SP does shared work (config, background jobs, generation, DDL). Anything that decides
# *who may do what* is resolved from the caller's own token, forwarded by Databricks Apps in
# ``x-forwarded-access-token``. The token is used for SCIM Me and the app permissions read only;
# it is never logged or stored, and the cache key is a SHA-256 of it.


def is_databricks_app() -> bool:
    """Databricks Apps injects DATABRICKS_APP_NAME into the runtime environment."""
    return bool(os.getenv("DATABRICKS_APP_NAME"))


def app_name() -> str:
    """Name of this app, used to read its permissions (CAN_MANAGE means admin)."""
    return (os.getenv("DATABRICKS_APP_NAME") or os.getenv("AUMV_APP_NAME") or "").strip()


def current_user_token(request: Request) -> str:
    """The caller's OBO token. Outside Databricks Apps a local PAT is accepted for development."""
    token = (request.headers.get("x-forwarded-access-token") or "").strip()
    if token:
        return token
    if not is_databricks_app():
        local = get_local_dev_bearer_token()
        if local:
            return local
    raise HTTPException(
        status_code=401,
        detail="User authentication required: the caller's Databricks token is missing. "
        "Enable Databricks Apps user authorization for this app.",
    )


def _http_get_json(path: str, token: str) -> dict:
    resp = requests.get(
        f"{get_workspace_host()}{path}",
        headers={"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def _fetch_scim_me(token: str) -> dict:
    return _http_get_json("/api/2.0/preview/scim/v2/Me", token)


def _fetch_app_acl(token: str, name: str) -> dict:
    from urllib.parse import quote

    return _http_get_json(f"/api/2.0/permissions/apps/{quote(name, safe='')}", token)


def _has_app_manage(token: str, user_name: str, groups: frozenset) -> bool:
    name = app_name()
    if not name:
        return False
    try:
        acl = _fetch_app_acl(token, name)
    except Exception as exc:  # noqa: BLE001 - fail closed: an unreadable ACL grants nothing
        logger.warning("App permissions lookup failed (%s); treating caller as non-admin", type(exc).__name__)
        return False
    who = user_name.strip().lower()
    for entry in acl.get("access_control_list") or []:
        if not isinstance(entry, dict):
            continue
        principal_user = str(entry.get("user_name") or "").strip().lower()
        principal_group = str(entry.get("group_name") or "").strip()
        if not ((who and principal_user == who) or (principal_group and principal_group in groups)):
            continue
        levels = {
            str(p.get("permission_level") or "") for p in entry.get("all_permissions") or [] if isinstance(p, dict)
        }
        if "CAN_MANAGE" in levels:
            return True
    return False


def _resolve_caller(token: str) -> CallerContext:
    try:
        me = _fetch_scim_me(token)
    except requests.HTTPError as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if status in (401, 403):
            raise HTTPException(status_code=401, detail="Your Databricks session token was rejected. Sign in again.")
        raise HTTPException(status_code=503, detail="Could not resolve your Databricks identity right now.")
    except Exception:  # noqa: BLE001 - network failures are reported without the token
        raise HTTPException(status_code=503, detail="Could not resolve your Databricks identity right now.")

    user_name = str(me.get("userName") or "").strip()
    emails = [str(e.get("value") or "") for e in (me.get("emails") or []) if isinstance(e, dict)]
    groups = frozenset(
        str(g.get("display") or "") for g in (me.get("groups") or []) if isinstance(g, dict) and g.get("display")
    )
    identities = frozenset(v.strip().lower() for v in [user_name, *emails] if v and v.strip())
    is_admin = _ADMIN_GROUP in groups or _has_app_manage(token, user_name, groups)
    return CallerContext(user_name=user_name, identities=identities, groups=groups, is_admin=is_admin)


def caller_context(request: Request) -> CallerContext:
    """Caller identity and admin status, cached for ADMIN_CACHE_TTL_SEC per token hash."""
    token = current_user_token(request)
    key = hashlib.sha256(token.encode("utf-8")).hexdigest()
    now = time.monotonic()
    with _CONTEXT_LOCK:
        hit = _CONTEXT_CACHE.get(key)
        if hit and hit[0] > now:
            return hit[1]
    ctx = _resolve_caller(token)
    with _CONTEXT_LOCK:
        if len(_CONTEXT_CACHE) >= _CONTEXT_CACHE_MAX:
            _CONTEXT_CACHE.clear()
        _CONTEXT_CACHE[key] = (time.monotonic() + ADMIN_CACHE_TTL_SEC, ctx)
    return ctx


def caller_is_admin(request: Request) -> bool:
    return caller_context(request).is_admin


def require_admin(request: Request) -> CallerContext:
    """FastAPI dependency: 403 unless the caller is a workspace admin or can manage this app."""
    ctx = caller_context(request)
    if not ctx.is_admin:
        raise HTTPException(
            status_code=403,
            detail="This action is limited to app admins (workspace admins or users with CAN_MANAGE on this app).",
        )
    return ctx


def require_owner_or_admin(mv_row: Any, request: Request) -> CallerContext:
    """403 unless the caller generated this metric view (mv_status.created_by) or is an admin."""
    ctx = caller_context(request)
    owner = str((mv_row or {}).get("created_by") or "").strip().lower()
    if ctx.is_admin or (owner and owner in ctx.identities):
        return ctx
    raise HTTPException(
        status_code=403,
        detail="Only the user who generated this metric view or an app admin can change it.",
    )


def caller_is_admin_or_false(request: Request) -> bool:
    """Read-side redaction check: any identity failure counts as non-admin (fail closed)."""
    try:
        return caller_context(request).is_admin
    except HTTPException:
        return False


def caller_context_or_none(request: Request) -> Optional[CallerContext]:
    """Read-side identity view: None when the caller cannot be resolved (treated as non-admin)."""
    try:
        return caller_context(request)
    except HTTPException:
        return None
