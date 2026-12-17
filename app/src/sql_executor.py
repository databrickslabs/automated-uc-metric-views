"""SQL Statement API wrapper for app-scoped DBSQL/warehouse operations."""

import logging
import os
import re
import time
from typing import Any, Callable, Dict, List, Optional, cast

import requests

from .discovery_filters import strip_probe_marker, with_probe_marker
from .version import USER_AGENT

logger = logging.getLogger(__name__)

STATEMENT_API = "/api/2.0/sql/statements"
POLL_INTERVAL = 2.0
MAX_POLL_SECONDS = int(os.getenv("AUMV_SQL_MAX_POLL_SECONDS", "600"))


_PERMISSION_MARKERS = (
    "PERMISSION_DENIED",
    "INSUFFICIENT_PERMISSIONS",
    "INSUFFICIENT PRIVILEGES",
    "PERMISSION DENIED",
    "DOES NOT HAVE",
    "NOT AUTHORIZED",
)


def is_permission_error(exc: BaseException) -> bool:
    """True when a failed statement was refused for missing privileges (UC grant or warehouse CAN_USE)."""
    status = getattr(exc, "status_code", None)
    if status in (401, 403):
        return True
    text = str(exc).upper()
    if any(marker in text for marker in _PERMISSION_MARKERS):
        return True
    response_text = str(getattr(exc, "response_text", "") or "").upper()
    return any(marker in response_text for marker in _PERMISSION_MARKERS)


def _statement_kind(sql: str) -> str:
    # The leading APP_PROBE_COMMENT is not part of the statement; the kind checks below read the statement itself.
    normalized = " ".join(strip_probe_marker(sql).strip().split())
    upper = normalized.upper()
    if not upper:
        return "empty"
    if upper.startswith("CREATE") and "WITH METRICS LANGUAGE YAML" in upper:
        return "create_view_with_metrics"
    if upper.startswith("REFRESH MATERIALIZED VIEW"):
        return "refresh_materialized_view"
    if upper.startswith("COMMENT ON TABLE"):
        return "comment_on_table"
    if upper.startswith("ALTER MATERIALIZED VIEW"):
        return "alter_materialized_view"
    if upper.startswith("ALTER VIEW"):
        return "alter_view"
    if upper.startswith("EXPLAIN EXTENDED"):
        return "explain_extended"
    if upper.startswith("DESCRIBE "):
        return "describe"
    if upper.startswith("SELECT"):
        return "select"
    return upper.split(" ", 1)[0].lower()


def tag_statement_id(exc: BaseException, statement_id: str) -> BaseException:
    """Attach the warehouse statement id to an error raised after submission (FAILED, timeout, poll, cancel).

    Callers that record statement traffic (adoption exclusion) read ``exc.statement_id`` before re-raising.
    """
    if statement_id and not getattr(exc, "statement_id", None):
        cast(Any, exc).statement_id = str(statement_id)
    return exc


class StatementApiError(RuntimeError):
    """Statement API submission failure with structured HTTP details."""

    def __init__(
        self,
        *,
        status_code: Optional[int],
        response_text: str,
        statement_kind: str,
        statement_preview: str,
    ):
        self.status_code = status_code
        self.response_text = response_text
        self.statement_kind = statement_kind
        self.statement_preview = statement_preview
        super().__init__(
            f"Statement API HTTP {status_code}: {statement_kind}: {response_text[:300] or 'no response body'}"
        )


class SQLExecutor:
    """Execute SQL via Databricks Statement API with an explicit bearer token."""

    def __init__(
        self,
        workspace_host: str,
        warehouse_id: str,
        token: str,
    ):
        self.host = workspace_host.rstrip("/")
        self.warehouse_id = warehouse_id
        self.token = token
        self._url = f"{self.host}{STATEMENT_API}"
        self._headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT,
        }

    def execute(
        self,
        sql: str,
        wait_timeout: str = "50s",
        row_limit: int = 10000,
        on_poll: Optional[Callable[[str, str, float], None]] = None,
    ) -> Dict[str, Any]:
        """Submit SQL, poll until done, return full response dict.

        *on_poll* is invoked with ``(statement_id, state, elapsed_sec)`` after the initial
        submit and on each poll while the statement is *PENDING* or *RUNNING*. Use this to
        emit NDJSON heartbeats so Databricks Apps / proxies do not treat the stream as idle.
        """
        # Every app statement carries APP_PROBE_COMMENT so discovery never mines it (src/discovery_filters.py).
        # Caller-token statements run as the human user, so the marker is the only exclusion they have.
        payload: Dict[str, Any] = {
            "warehouse_id": self.warehouse_id,
            "statement": with_probe_marker(sql),
            "wait_timeout": wait_timeout,
            "on_wait_timeout": "CONTINUE",
            "row_limit": row_limit,
            "format": "JSON_ARRAY",
        }
        statement_kind = _statement_kind(sql)
        statement_preview = " ".join(str(sql or "").strip().split())[:160]
        resp = None
        try:
            resp = requests.post(self._url, headers=self._headers, json=payload, timeout=60)
            resp.raise_for_status()
        except requests.HTTPError as ex:
            response = ex.response or resp
            raise StatementApiError(
                status_code=getattr(response, "status_code", None),
                response_text=(getattr(response, "text", "") or "")[:2000],
                statement_kind=statement_kind,
                statement_preview=statement_preview,
            ) from ex
        except Exception:
            raise
        try:
            result = resp.json()
        except ValueError as ex:
            # The warehouse accepted the statement, so it ran under the caller's token. The id is read from
            # the raw body and tagged, so the adoption exclusion still records the statement.
            match = re.search(r'"statement_id"\s*:\s*"([^"]+)"', resp.text or "")
            failure = RuntimeError("Statement API response is not valid JSON")
            raise tag_statement_id(failure, match.group(1) if match else "") from ex
        statement_id = result.get("statement_id", "")

        t_submit = time.time()
        try:
            if on_poll and statement_id:
                st0 = result.get("status", {}).get("state", "UNKNOWN")
                on_poll(statement_id, st0, 0.0)

            while result.get("status", {}).get("state") in ("PENDING", "RUNNING"):
                if time.time() - t_submit > MAX_POLL_SECONDS:
                    self._cancel(statement_id)
                    raise TimeoutError(f"Statement {statement_id} timed out after {MAX_POLL_SECONDS}s")
                time.sleep(POLL_INTERVAL)
                result = self._get_status(statement_id)
                if on_poll and statement_id:
                    st = result.get("status", {}).get("state", "UNKNOWN")
                    on_poll(statement_id, st, time.time() - t_submit)
        except Exception as exc:  # noqa: BLE001 - re-raised with the statement id attached
            # Poll failures and cancels still ran a statement: the id travels with the exception.
            raise tag_statement_id(exc, statement_id)

        state = result.get("status", {}).get("state", "UNKNOWN")
        if state == "FAILED":
            err = result.get("status", {}).get("error", {})
            failure = RuntimeError(f"SQL failed: {err.get('message', 'unknown error')}")
            raise tag_statement_id(failure, statement_id)

        return result

    def execute_fetchall(self, sql: str) -> List[List[Any]]:
        """Execute and return all data rows."""
        result = self.execute(sql)
        return result.get("result", {}).get("data_array", [])

    def get_columns(self, result: Dict[str, Any]) -> List[str]:
        schema = result.get("manifest", {}).get("schema", {})
        return [c["name"] for c in schema.get("columns", [])]

    def get_table_version(self, table_name: str) -> int:
        """Get the latest Delta version for a table."""
        rows = self.execute_fetchall(f"DESCRIBE HISTORY {table_name} LIMIT 1")
        if rows:
            return int(rows[0][0])
        raise RuntimeError(f"Could not get version for {table_name}")

    def _get_status(self, statement_id: str) -> Dict[str, Any]:
        url = f"{self._url}/{statement_id}"
        resp = requests.get(url, headers=self._headers, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def _cancel(self, statement_id: str):
        url = f"{self._url}/{statement_id}/cancel"
        try:
            requests.post(url, headers=self._headers, timeout=10)
        except requests.RequestException:
            pass
