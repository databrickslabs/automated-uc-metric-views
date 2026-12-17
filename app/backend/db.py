"""Lakebase PostgreSQL connection.

Uses env vars PGHOST/PGDATABASE/PGUSER/PGPASSWORD/PGPORT/PGSSLMODE.
Falls back to in-memory stubs if psycopg2 is not available.
"""

import logging
import os
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Tuple

from src.measure_tokens import measure_token_key_is_set, set_measure_token_key

logger = logging.getLogger(__name__)

_pool = None
_psycopg2: Any = None
_psycopg2_extras: Any = None
_psycopg2_pool: Any = None
_EXPLICIT_PG_ENV_VARS = ("PGHOST", "PGDATABASE", "PGUSER", "PGPASSWORD")

try:
    import psycopg2
    import psycopg2.extras
    import psycopg2.pool

    _psycopg2 = psycopg2
    _psycopg2_extras = psycopg2.extras
    _psycopg2_pool = psycopg2.pool
    logger.info("psycopg2 available")
except ImportError:
    logger.warning("psycopg2 not available - Lakebase features will be disabled")


class LakebaseConfigError(RuntimeError):
    """Raised when the app does not have a valid Lakebase/Postgres configuration."""


def _optional_pg_setting(name: str, default: str) -> str:
    raw = (os.getenv(name) or "").strip()
    return raw or default


def _explicit_pg_env_values() -> dict[str, str]:
    return {name: (os.getenv(name) or "").strip() for name in _EXPLICIT_PG_ENV_VARS}


def validate_lakebase_config() -> None:
    """Validate the runtime Lakebase contract before opening a connection pool."""
    if _psycopg2 is None:
        raise LakebaseConfigError(
            "psycopg2 is not available. Install psycopg2-binary so the app can connect to Lakebase."
        )

    explicit_values = _explicit_pg_env_values()
    endpoint_name = (os.getenv("LAKEBASE_ENDPOINT") or "").strip()

    if all(explicit_values.values()):
        return

    if endpoint_name:
        return

    populated = {name: value for name, value in explicit_values.items() if value}
    if populated:
        missing = [name for name, value in explicit_values.items() if not value]
        raise LakebaseConfigError(
            "Lakebase configuration is partial. Missing "
            + ", ".join(missing)
            + ". Bind the Databricks Apps database resource or provide a complete local connection."
        )

    raise LakebaseConfigError(
        "Lakebase connection env vars are missing. Bind the Databricks Apps database resource "
        "so the app can receive LAKEBASE_ENDPOINT and PostgreSQL connection details."
    )


def _sdk_generated_conn_params() -> dict:
    from databricks.sdk import WorkspaceClient

    endpoint_name = (os.getenv("LAKEBASE_ENDPOINT") or "").strip()
    if not endpoint_name:
        raise LakebaseConfigError("LAKEBASE_ENDPOINT is required when using SDK-generated Lakebase credentials.")

    w = WorkspaceClient()
    ep = w.postgres.get_endpoint(name=endpoint_name)
    status = getattr(ep, "status", None)
    hosts = getattr(status, "hosts", None)
    host = str(getattr(hosts, "host", "") or "").strip()
    if not host:
        raise LakebaseConfigError(f"Could not resolve Lakebase host for endpoint {endpoint_name!r}.")

    cred = w.postgres.generate_database_credential(endpoint=endpoint_name)
    password = str(getattr(cred, "token", "") or "").strip()
    user = (os.getenv("PGUSER") or "").strip()
    if not user:
        user = (os.getenv("DATABRICKS_CLIENT_ID") or "").strip()
    if not user:
        user = str(getattr(w.current_user.me(), "user_name", "") or "").strip()
    if not user or not password:
        raise LakebaseConfigError(
            "SDK-generated Lakebase credentials are incomplete. Confirm your local Databricks auth."
        )

    logger.info("Using SDK-generated Lakebase credentials")
    return dict(
        host=(os.getenv("PGHOST") or "").strip() or host,
        dbname=_optional_pg_setting("PGDATABASE", "databricks_postgres"),
        user=user,
        password=password,
        port=_optional_pg_setting("PGPORT", "5432"),
        sslmode=_optional_pg_setting("PGSSLMODE", "require"),
        connect_timeout=int(_optional_pg_setting("PG_CONNECT_TIMEOUT", "15")),
    )


def _get_conn_params() -> dict:
    validate_lakebase_config()
    env_values = _explicit_pg_env_values()
    if all(env_values.values()):
        return dict(
            host=env_values["PGHOST"],
            dbname=env_values["PGDATABASE"],
            user=env_values["PGUSER"],
            password=env_values["PGPASSWORD"],
            port=_optional_pg_setting("PGPORT", "5432"),
            sslmode=_optional_pg_setting("PGSSLMODE", "require"),
            connect_timeout=int(_optional_pg_setting("PG_CONNECT_TIMEOUT", "15")),
        )
    return _sdk_generated_conn_params()


def _ensure_pool():
    global _pool
    if _psycopg2 is None:
        return None
    if _pool is None:
        params = _get_conn_params()
        minconn = max(1, int(os.getenv("PG_POOL_MIN", "1")))
        maxconn = max(minconn, int(os.getenv("PG_POOL_MAX", "8")))
        _pool = _psycopg2_pool.ThreadedConnectionPool(
            minconn=minconn,
            maxconn=maxconn,
            **params,
        )
        logger.info(
            "Lakebase pool established to %s (min=%d, max=%d)",
            params["host"],
            minconn,
            maxconn,
        )
    return _pool


def close_pool():
    global _pool
    if _pool is not None:
        try:
            _pool.closeall()
        except Exception:  # noqa: BLE001 - closing the pool is best effort
            pass
    _pool = None


@contextmanager
def get_conn():
    pool = _ensure_pool()
    if pool is None:
        yield None
        return

    conn = None
    try:
        conn = pool.getconn()
        conn.autocommit = False
        yield conn
    except Exception:
        if conn is not None and not conn.closed:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 - the original error is re-raised; a failed rollback must not hide it
                pass
        raise
    finally:
        if conn is not None:
            try:
                if _pool is not None and not conn.closed:
                    pool.putconn(conn)
            except Exception:  # noqa: BLE001 - a connection the pool cannot take back is dropped
                pass


def _exec(sql: str, params: Any = None, fetch: str = "none"):
    if _ensure_pool() is None:
        if fetch == "all":
            return []
        if fetch == "val":
            return None
        if fetch == "one":
            return None
        return None

    last_exc = None
    for attempt in range(2):
        try:
            with get_conn() as conn:
                if conn is None:
                    return [] if fetch == "all" else None

                with conn.cursor(cursor_factory=_psycopg2_extras.RealDictCursor) as cur:
                    cur.execute(sql, params)
                    if fetch == "one":
                        result = cur.fetchone()
                    elif fetch == "all":
                        result = cur.fetchall()
                    elif fetch == "val":
                        row = cur.fetchone()
                        result = list(row.values())[0] if row else None
                    else:
                        result = None
                conn.commit()
                return result
        except (_psycopg2.OperationalError, _psycopg2.InterfaceError) as exc:
            last_exc = exc
            if attempt == 0:
                close_pool()
            else:
                raise
        except Exception:
            raise

    if last_exc:
        raise last_exc


def execute(sql: str, params: Any = None) -> None:
    _exec(sql, params, "none")


def fetch_one(sql: str, params: Any = None) -> Optional[Dict[str, Any]]:
    result = _exec(sql, params, "one")
    return dict(result) if result else None


def fetch_all(sql: str, params: Any = None) -> List[Dict[str, Any]]:
    result = _exec(sql, params, "all")
    return [dict(r) for r in result] if result else []


def fetch_val(sql: str, params: Any = None) -> Any:
    return _exec(sql, params, "val")


_MEASURE_TOKEN_KEY_SQL = "SELECT value FROM automated_uc_metric_views.discovery_config WHERE key = 'token_key'"


def ensure_measure_token_key_loaded() -> bool:
    """Install the measure token key from discovery_config once per process (see src.measure_tokens).

    The discovery job creates the row and never returns it. A missing row or a failed read is logged, not
    raised: the token functions raise at the point of use, so only the work that needs tokens fails.
    Returns whether the key is installed.
    """
    if measure_token_key_is_set():
        return True
    try:
        value = fetch_val(_MEASURE_TOKEN_KEY_SQL)
    except Exception:  # a read failure is reported by the token functions when they run
        logger.warning("could not read discovery_config.token_key", exc_info=True)
        return False
    if not value:
        logger.warning("discovery_config.token_key is missing: run the discovery job first")
        return False
    set_measure_token_key(value)
    return True


def insert_with_generated_id(
    table_fqn: str,
    sql: str,
    params: Any = None,
    fetch: str = "none",
):
    """Insert into an ``id``-keyed table without relying on sequence privileges.

    Lakebase object ownership for this app schema is mixed, and the app service
    principal can authenticate but may not have ``nextval()`` access on existing
    sequences. For app-written rows, serialize inserts per table with an
    advisory lock and allocate ``MAX(id) + 1`` within the same transaction.
    """
    if _ensure_pool() is None:
        if fetch == "all":
            return []
        if fetch == "val":
            return None
        if fetch == "one":
            return None
        return None

    if params is None:
        tail_params: Tuple[Any, ...] = ()
    elif isinstance(params, tuple):
        tail_params = params
    elif isinstance(params, list):
        tail_params = tuple(params)
    else:
        tail_params = (params,)

    last_exc = None
    for attempt in range(2):
        try:
            with get_conn() as conn:
                if conn is None:
                    return [] if fetch == "all" else None

                with conn.cursor(cursor_factory=_psycopg2_extras.RealDictCursor) as cur:
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (table_fqn,))
                    cur.execute(f"SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM {table_fqn}")
                    row = cur.fetchone() or {}
                    next_id = int(row.get("next_id") or 1)
                    cur.execute(sql, (next_id,) + tail_params)
                    if fetch == "one":
                        result = cur.fetchone()
                    elif fetch == "all":
                        result = cur.fetchall()
                    elif fetch == "val":
                        first = cur.fetchone()
                        result = list(first.values())[0] if first else None
                    else:
                        result = None
                conn.commit()
                return result
        except (_psycopg2.OperationalError, _psycopg2.InterfaceError) as exc:
            last_exc = exc
            if attempt == 0:
                close_pool()
            else:
                raise
        except Exception:
            raise

    if last_exc:
        raise last_exc
