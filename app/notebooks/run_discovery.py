# Databricks notebook source
# MAGIC %md
# MAGIC # Automated UC Metric Views - Discovery Pipeline (Parallelized)
# MAGIC Uses Pandas UDFs for distributed SQL parsing and feature extraction.
# MAGIC Spark-native dedup/filter, then small collect for FP-Tree on driver.
# MAGIC
# MAGIC Mining exclusion rule: statements issued by the job with id `self_job_id` (this job) or `adoption_job_id`
# MAGIC (the adoption job) are dropped by `query_source.job_info.job_id`. This job's identity is excluded by name only
# MAGIC when it is a service principal (a UUID, or a value with no `@`); a human deployer's own queries are the
# MAGIC workload and are mined.

# COMMAND ----------

# MAGIC %pip install psycopg2-binary==2.9.10 sqlglot==30.23.0 "requests>=2.31.0" "databricks-sdk>=0.81.0" "protobuf>=4.25.8"
# MAGIC # sqlglot is pinned to app/requirements.txt (a test enforces it). The other specs match its lower bounds.
# MAGIC # Dependencies live in notebook bootstrap so the same notebook works on serverless and classic job tasks.
# MAGIC # Do not pip-install numpy here - it can break DBR's scipy/pyarrow stack and crash psycopg2 import.

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
import logging
import math
import os
import re
import resource
import sys
import time
import uuid
import warnings
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import as_completed as _as_completed
from datetime import datetime
from typing import Optional

import psycopg2
import psycopg2.extras
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BooleanType, FloatType, StringType, StructField, StructType

warnings.filterwarnings("ignore", message=".*INITCAP.*")
warnings.filterwarnings("ignore", message=".*sqlglot\\[rs\\].*")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("discovery")

_driver_stage_metrics = {}


def _driver_rss_mb() -> float | None:
    try:
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    except (OSError, ValueError):
        return None
    # macOS reports bytes, Linux reports KiB.
    if sys.platform == "darwin":
        return round(float(rss) / (1024.0 * 1024.0), 2)
    return round(float(rss) / 1024.0, 2)


def _record_driver_stage(name: str, started_at: float, **metrics):
    elapsed_sec = round(time.perf_counter() - started_at, 3)
    stage_metrics = {"elapsed_sec": elapsed_sec}
    rss_mb = _driver_rss_mb()
    if rss_mb is not None:
        stage_metrics["rss_mb"] = rss_mb
    for key, value in metrics.items():
        if value is not None:
            stage_metrics[key] = value
    _driver_stage_metrics[name] = stage_metrics
    logger.info("Driver stage %s metrics: %s", name, stage_metrics)
    return stage_metrics


_app_root = os.getenv("APP_ROOT", "")
if not _app_root:
    try:
        _nb_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        _nb_path = str(_nb_ctx.notebookPath().get())
        if "/notebooks/" in _nb_path:
            _derived = _nb_path.rsplit("/notebooks/", 1)[0]
            # notebookPath() may omit /Workspace prefix
            if not _derived.startswith("/Workspace"):
                _derived = "/Workspace" + _derived
            _app_root = _derived
    except Exception as _ctx_err:  # noqa: BLE001 - outside a notebook context the default app root is used
        logger.warning("Could not derive APP_ROOT from notebook context: %s", _ctx_err)
if _app_root:
    logger.info("APP_ROOT resolved to: %s", _app_root)
    if _app_root not in sys.path:
        sys.path.insert(0, _app_root)
else:
    logger.warning("APP_ROOT is empty - 'from src.*' imports will fail")

from src.version import register_user_agent  # needs APP_ROOT on sys.path first

register_user_agent()

# COMMAND ----------

dbutils.widgets.text("run_id", "")
dbutils.widgets.text("analysis_start_date", "")
dbutils.widgets.text("analysis_end_date", "")
dbutils.widgets.text("min_duration_sec", "10")
dbutils.widgets.text("min_frequency", "3")
dbutils.widgets.text("min_complexity", "2.0")
dbutils.widgets.text("min_daily_compute_waste_sec", "100")
dbutils.widgets.text("fp_tree_min_support", "2")
dbutils.widgets.text("top_patterns_limit", "0")
dbutils.widgets.text("output_catalog", "main")
dbutils.widgets.text("output_schema", "metric_views")
dbutils.widgets.text("lakebase_endpoint", "")
dbutils.widgets.text("lakebase_database", "databricks_postgres")
dbutils.widgets.text("arrow_max_records_per_batch", "16")
dbutils.widgets.text("parse_repartition_count", "512")
dbutils.widgets.text("driver_chunk_bucket_count", "128")
dbutils.widgets.text("mining_parallel_workers", "1")
dbutils.widgets.text("member_lookup_batch", "5000")
dbutils.widgets.text("max_parse_sql_chars", "50000")
dbutils.widgets.text("feature_support_bootstrap_n", "0")
dbutils.widgets.text("feature_support_stability_weight", "0.15")
dbutils.widgets.text("feature_support_adaptive_types", "G,A")
dbutils.widgets.text("udf_gc_after_batch", "0")
dbutils.widgets.text("materialize_parsed_delta", "0")
dbutils.widgets.text("staging_catalog", "main")
dbutils.widgets.text("staging_schema", "automated_uc_metric_views_staging")
dbutils.widgets.text("staging_table_raw", "discovery_raw_history")
dbutils.widgets.text("staging_table_filtered", "discovery_filtered_candidates")
dbutils.widgets.text("staging_table_parsed", "discovery_parsed_unique")
dbutils.widgets.text("default_catalog", "")
dbutils.widgets.text("default_schema", "")
dbutils.widgets.text("skip_catalog", "")
dbutils.widgets.text("skip_schema", "")
dbutils.widgets.text("metadata_scope_mode", "observed")
dbutils.widgets.text("metadata_observed_fallback_max", "50000")
dbutils.widgets.text("adoption_job_id", "")
dbutils.widgets.text("app_principal_id", "")
dbutils.widgets.text("self_job_id", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("pipeline_id", "")


def _runtime_str(widget_key: str, env_key: str, default: str) -> str:
    """Widget (from job/UI) overrides env; used for discovery runtime tuning."""
    raw = (_widget(widget_key) or "").strip()
    if raw:
        return raw
    ev = os.getenv(env_key)
    if ev is not None and str(ev).strip() != "":
        return str(ev).strip()
    return default


_UC_IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")


def _validate_uc_ident(segment: str, label: str) -> str:
    s = (segment or "").strip()
    if not _UC_IDENT_RE.match(s):
        raise ValueError(f"Invalid Unity Catalog {label}: {segment!r} (use letters, digits, underscore only)")
    return s


def _assert_safe_run_id_sql(rid: str) -> None:
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", rid):
        raise ValueError(f"Invalid run_id for SQL literal: {rid!r}")


def _ensure_staging_schema(spark, catalog: str, schema: str) -> None:
    """UC schema for saveAsTable. CREATE SCHEMA runs only when the schema is missing, so the job needs
    no CREATE SCHEMA privilege when the bundle already created the schema."""
    sch_fqn = f"`{catalog}`.`{schema}`"
    existing = {str(r[0]) for r in spark.sql(f"SHOW SCHEMAS IN `{catalog}` LIKE '{schema}'").collect()}
    if schema in existing:
        logger.info("Unity Catalog schema %s.%s already exists", catalog, schema)
        return
    spark.sql(f"CREATE SCHEMA {sch_fqn} COMMENT 'Automated UC Metric Views discovery staging'")
    logger.info("Created Unity Catalog schema %s.%s", catalog, schema)


def _delete_staging_rows_for_run(spark, backtick_three_part: str, rid: str) -> None:
    """Remove any rows from a prior attempt with the same run_id (table may not exist yet)."""
    _assert_safe_run_id_sql(rid)
    try:
        spark.sql(f"DELETE FROM {backtick_three_part} WHERE run_id = '{rid}'")
    except Exception as ex:
        em = str(ex).lower()
        if any(
            tok in em
            for tok in (
                "table_or_view_not_found",
                "cannot find",
                "does not exist",
                "not found",
                "nosuchtableexception",
                "no such table",
                "schema_not_found",
                "nosuchdatabase",
                "42704",
            )
        ):
            logger.debug("Staging DELETE skipped (table/schema missing): %s", ex)
            return
        raise


S = "automated_uc_metric_views"


def _connect_lakebase(endpoint: str, database: str):
    w = WorkspaceClient()
    ep = w.postgres.get_endpoint(name=endpoint)
    cred = w.postgres.generate_database_credential(endpoint=endpoint)
    conn = psycopg2.connect(
        host=ep.status.hosts.host,
        dbname=database,
        user=w.current_user.me().user_name,
        password=cred.token,
        port=5432,
        sslmode="require",
    )
    conn.autocommit = True
    return conn


def _insert_with_generated_id(conn, table_fqn: str, sql: str, params: tuple) -> None:
    """The app's id allocation (backend/db.insert_with_generated_id): MAX(id) + 1 under the table's advisory lock."""
    with conn.cursor() as cur:
        cur.execute("BEGIN")
        try:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (table_fqn,))
            cur.execute(f"SELECT COALESCE(MAX(id), 0) + 1 FROM {table_fqn}")
            cur.execute(sql, (cur.fetchone()[0],) + params)
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise


# A run the job schedule started has no run_id: the app did not start it. The notebook registers the run, reads the
# stored settings the app would have passed, and mines a window of the configured length that ends today.
_scheduled_params: dict = {}


def _widget(key: str) -> str:
    """Notebook parameter. A scheduled run reads the stored settings in place of the app's parameters."""
    if key in _scheduled_params:
        return _scheduled_params[key]
    return dbutils.widgets.get(key)


def _register_scheduled_run() -> dict:
    from src.discovery_runtime import discovery_config_map, scheduled_run_params

    conn = _connect_lakebase(
        _runtime_str("lakebase_endpoint", "LAKEBASE_ENDPOINT", ""),
        _runtime_str("lakebase_database", "PGDATABASE", "databricks_postgres"),
    )
    pipeline_param = (dbutils.widgets.get("pipeline_id") or "").strip()
    job_id = (dbutils.widgets.get("self_job_id") or "").strip()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(f"SELECT key, value FROM {S}.discovery_config")
            settings = discovery_config_map(cur.fetchall())
            # The pipeline job passes its pipeline id; the bundle job is the Default pipeline.
            if pipeline_param:
                cur.execute(
                    f"SELECT id, job_id, settings FROM {S}.discovery_pipelines WHERE id = %s", (int(pipeline_param),)
                )
            else:
                cur.execute(f"SELECT id, job_id, settings FROM {S}.discovery_pipelines WHERE is_default")
            pipeline = cur.fetchone()
        if pipeline is None:
            raise ValueError(
                f"discovery pipeline {pipeline_param or 'Default'} not found; start the app once to create the "
                "Default pipeline"
            )
        if job_id.isdigit() and pipeline["job_id"] is not None and int(pipeline["job_id"]) != int(job_id):
            raise ValueError(f"discovery pipeline {pipeline['id']} runs on job {pipeline['job_id']}, not on {job_id}")
        params = scheduled_run_params(settings, snapshot=pipeline["settings"] or {})
        params["pipeline_id"] = str(pipeline["id"])
        job_run_id = (dbutils.widgets.get("job_run_id") or "").strip()
        # A retried attempt of the same job run (serverless retries a failed task) continues that run's record.
        earlier = None
        if job_run_id.isdigit():
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT run_id FROM {S}.pipeline_runs WHERE databricks_run_id = %s ORDER BY started_at LIMIT 1",
                    (int(job_run_id),),
                )
                earlier = cur.fetchone()
        if earlier:
            params["run_id"] = earlier[0]
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE {S}.pipeline_runs SET status = 'RUNNING', completed_at = NULL WHERE run_id = %s",
                    (params["run_id"],),
                )
            return params
        params["run_id"] = str(uuid.uuid4())[:12]
        _insert_with_generated_id(
            conn,
            f"{S}.pipeline_runs",
            f"INSERT INTO {S}.pipeline_runs "
            "(id, run_id, job_id, started_at, status, triggered_by, databricks_run_id, pipeline_id) "
            "VALUES (%s, %s, %s, NOW(), 'RUNNING', 'schedule', %s, %s)",
            (
                params["run_id"],
                int(job_id) if job_id.isdigit() else None,
                int(job_run_id) if job_run_id.isdigit() else None,
                int(pipeline["id"]),
            ),
        )
        _insert_with_generated_id(
            conn,
            f"{S}.activity_log",
            f"INSERT INTO {S}.activity_log (id, event_type, entity_type, message, user_email) "
            "VALUES (%s, 'PIPELINE_STARTED', 'pipeline', %s, 'schedule')",
            (f"Pattern discovery started by the schedule (run: {params['run_id']})",),
        )
    finally:
        conn.close()
    return params


if not (dbutils.widgets.get("run_id") or "").strip():
    _scheduled_params = _register_scheduled_run()
    logger.info("Scheduled discovery run %s registered from the stored settings", _scheduled_params["run_id"])
run_id = _widget("run_id")

analysis_start_date = (_widget("analysis_start_date") or "").strip()
analysis_end_date = (_widget("analysis_end_date") or "").strip()
min_duration_sec = float(_widget("min_duration_sec"))
min_frequency = int(_widget("min_frequency"))
min_complexity = float(_widget("min_complexity"))
min_daily_compute_waste_sec = float(_widget("min_daily_compute_waste_sec"))
fp_tree_min_support = int(_widget("fp_tree_min_support"))
top_patterns_limit_raw = (_widget("top_patterns_limit") or "").strip()
top_patterns_limit = int(top_patterns_limit_raw) if top_patterns_limit_raw else 0
top_patterns_limit = top_patterns_limit if top_patterns_limit > 0 else None
output_catalog = _validate_uc_ident(_widget("output_catalog"), "output_catalog")
output_schema = _validate_uc_ident(_widget("output_schema"), "output_schema")
lakebase_endpoint = _runtime_str(
    "lakebase_endpoint",
    "LAKEBASE_ENDPOINT",
    "",
)
if not lakebase_endpoint:
    raise ValueError("lakebase_endpoint is required. The app should pass it from the LAKEBASE_ENDPOINT env var.")
lakebase_database = _runtime_str(
    "lakebase_database",
    "PGDATABASE",
    "databricks_postgres",
)
arrow_max_records_per_batch = int(
    _runtime_str("arrow_max_records_per_batch", "DISCOVERY_ARROW_MAX_RECORDS_PER_BATCH", "16")
)
parse_repartition_count = int(_runtime_str("parse_repartition_count", "DISCOVERY_PARSE_REPARTITION_COUNT", "512"))
driver_chunk_bucket_count = max(
    1,
    int(_runtime_str("driver_chunk_bucket_count", "DISCOVERY_DRIVER_CHUNK_BUCKETS", "128")),
)
mining_parallel_workers = max(
    1,
    int(_runtime_str("mining_parallel_workers", "DISCOVERY_MINING_PARALLEL_WORKERS", "1")),
)
mining_parallel_workers = min(mining_parallel_workers, max(1, int(os.cpu_count() or 1)))
member_lookup_batch = max(
    100,
    int(_runtime_str("member_lookup_batch", "DISCOVERY_MEMBER_LOOKUP_BATCH", "5000")),
)
parse_sql_char_cap = max(
    1000,
    int(_runtime_str("max_parse_sql_chars", "DISCOVERY_MAX_PARSE_SQL_CHARS", "50000")),
)
feature_support_bootstrap_n = max(
    0,
    int(_runtime_str("feature_support_bootstrap_n", "DISCOVERY_FEATURE_SUPPORT_BOOTSTRAP_N", "0")),
)
feature_support_stability_weight = float(
    _runtime_str(
        "feature_support_stability_weight",
        "DISCOVERY_FEATURE_SUPPORT_STABILITY_WEIGHT",
        "0.15",
    )
)
_feature_support_adaptive_types_raw = _runtime_str(
    "feature_support_adaptive_types",
    "DISCOVERY_FEATURE_SUPPORT_ADAPTIVE_TYPES",
    "G,A",
)
feature_support_adaptive_types = tuple(
    sorted(
        {part.strip().upper() for part in _feature_support_adaptive_types_raw.split(",") if part.strip()} or {"G", "A"}
    )
)
_udf_gc_after = _runtime_str("udf_gc_after_batch", "DISCOVERY_UDF_GC_AFTER_BATCH", "0").strip().lower()
udf_gc_after_batch = _udf_gc_after in ("1", "true", "yes")
_materialize_parsed = (
    _runtime_str("materialize_parsed_delta", "DISCOVERY_MATERIALIZE_PARSED_DELTA", "0").strip().lower()
)
materialize_parsed_delta = _materialize_parsed in ("1", "true", "yes")

_staging_catalog = _validate_uc_ident(
    _runtime_str("staging_catalog", "STAGING_CATALOG", "main"),
    "staging_catalog",
)
_staging_schema = _validate_uc_ident(
    _runtime_str("staging_schema", "STAGING_SCHEMA", "automated_uc_metric_views_staging"),
    "staging_schema",
)
_staging_tbl_raw = _validate_uc_ident(
    _runtime_str("staging_table_raw", "STAGING_TABLE_RAW", "discovery_raw_history"),
    "staging_table_raw",
)
_staging_tbl_filtered = _validate_uc_ident(
    _runtime_str(
        "staging_table_filtered",
        "STAGING_TABLE_FILTERED",
        "discovery_filtered_candidates",
    ),
    "staging_table_filtered",
)
_staging_tbl_parsed = _validate_uc_ident(
    _runtime_str(
        "staging_table_parsed",
        "STAGING_TABLE_PARSED",
        "discovery_parsed_unique",
    ),
    "staging_table_parsed",
)
staging_raw_fqn = f"{_staging_catalog}.{_staging_schema}.{_staging_tbl_raw}"
staging_filtered_fqn = f"{_staging_catalog}.{_staging_schema}.{_staging_tbl_filtered}"
staging_parsed_fqn = f"{_staging_catalog}.{_staging_schema}.{_staging_tbl_parsed}"
staging_raw_bt = f"`{_staging_catalog}`.`{_staging_schema}`.`{_staging_tbl_raw}`"
staging_filtered_bt = f"`{_staging_catalog}`.`{_staging_schema}`.`{_staging_tbl_filtered}`"
staging_parsed_bt = f"`{_staging_catalog}`.`{_staging_schema}`.`{_staging_tbl_parsed}`"

_default_catalog = (_widget("default_catalog") or "").strip()
_default_schema = (_widget("default_schema") or "").strip()
_skip_catalog = (_widget("skip_catalog") or "").strip()
_skip_schema = (_widget("skip_schema") or "").strip()
_metadata_scope_mode = _runtime_str("metadata_scope_mode", "DISCOVERY_METADATA_SCOPE_MODE", "observed").strip().lower()
_metadata_observed_fallback_max = max(
    0,
    int(
        _runtime_str(
            "metadata_observed_fallback_max",
            "DISCOVERY_METADATA_OBSERVED_FALLBACK_MAX",
            "50000",
        )
    ),
)


def _append_skip_namespace_filter(sql_text: str) -> str:
    if _skip_catalog:
        _validate_uc_ident(_skip_catalog, "skip_catalog")
    if _skip_schema:
        _validate_uc_ident(_skip_schema, "skip_schema")
    if _skip_catalog and _skip_schema:
        return f"{sql_text} AND NOT (table_catalog = '{_skip_catalog}' AND table_schema = '{_skip_schema}')"
    if _skip_catalog:
        return f"{sql_text} AND table_catalog != '{_skip_catalog}'"
    if _skip_schema:
        return f"{sql_text} AND table_schema != '{_skip_schema}'"
    return sql_text


logger.info(
    "Discovery run %s starting (analysis_start_date=%s analysis_end_date=%s)",
    run_id,
    analysis_start_date,
    analysis_end_date,
)

# COMMAND ----------

_lb_conn = None


def _get_lb():
    global _lb_conn
    if _lb_conn is None or _lb_conn.closed:
        _lb_conn = _connect_lakebase(lakebase_endpoint, lakebase_database)
    return _lb_conn


def lb_exec(sql, params=None):
    with _get_lb().cursor() as cur:
        cur.execute(sql, params)


def lb_fetch(sql, params=None):
    with _get_lb().cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


_write_lock_conn = None
_write_lock_timings: dict = {}


def _acquire_write_lock(max_wait_sec=3 * 3600, poll_sec=10):
    """Take the candidate write lock (src/pipeline_lifecycle.py WRITE_LOCK) on a dedicated session.

    A session lock is released when the run ends, fails or loses that connection. The wait and hold times go to
    pipeline_runs.stats.
    """
    global _write_lock_conn
    from src.pipeline_lifecycle import TRY_LOCK_SQL, WRITE_LOCK

    started = time.time()
    conn = _connect_lakebase(lakebase_endpoint, lakebase_database)
    while True:
        with conn.cursor() as cur:
            cur.execute(TRY_LOCK_SQL, WRITE_LOCK)
            if cur.fetchone()[0]:
                break
        if time.time() - started > max_wait_sec:
            conn.close()
            raise TimeoutError("another discovery pipeline held the candidate write lock for too long")
        time.sleep(poll_sec)
    _write_lock_conn = conn
    _write_lock_timings.update(
        acquired_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        wait_sec=round(time.time() - started, 1),
        acquired_epoch=time.time(),
    )


def _write_lock_alive() -> bool:
    if _write_lock_conn is None:
        return False
    try:
        with _write_lock_conn.cursor() as cur:
            cur.execute("SELECT 1")
            return True
    except Exception:  # noqa: BLE001 - any failure means the lock session is gone
        return False


def _release_write_lock():
    global _write_lock_conn
    if _write_lock_conn is None:
        return
    from src.pipeline_lifecycle import UNLOCK_SQL, WRITE_LOCK

    try:
        with _write_lock_conn.cursor() as cur:
            cur.execute(UNLOCK_SQL, WRITE_LOCK)
    except Exception as unlock_err:  # noqa: BLE001 - closing the session releases the lock anyway
        logger.warning("Candidate write lock release failed (closing its session releases it): %s", unlock_err)
    finally:
        try:
            _write_lock_conn.close()
        except Exception:  # noqa: BLE001 - closing a session that is already gone
            pass
        _write_lock_conn = None
        if "acquired_epoch" in _write_lock_timings:
            _write_lock_timings["hold_sec"] = round(time.time() - _write_lock_timings.pop("acquired_epoch"), 1)
            _write_lock_timings["released_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def lb_exec_values(sql, rows, template=None, page_size=1000):
    if not rows:
        return
    with _get_lb().cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            sql,
            rows,
            template=template,
            page_size=page_size,
        )


def persist_schema_cache(
    schema_fqn_map: dict,
    schema_type_map: Optional[dict] = None,
    table_type_map: Optional[dict] = None,
) -> int:
    """Persist per-table UC column metadata to Lakebase for fast create-time reuse.

    Rows are written in primary-key order, one per table, so two pipeline runs upserting the same tables take the row
    locks in the same order and cannot deadlock.
    """
    by_key: dict = {}
    for fqn, cols in (schema_fqn_map or {}).items():
        parts = [p.strip().lower() for p in str(fqn).split(".")]
        if len(parts) != 3:
            continue
        catalog, schema, table = parts
        col_types = dict((schema_type_map or {}).get(fqn, {}) or {})
        table_type = str((table_type_map or {}).get(fqn, "") or "").strip().upper() or None
        by_key[(catalog, schema, table)] = (
            catalog,
            schema,
            table,
            json.dumps(sorted({str(c).strip().lower() for c in (cols or []) if str(c).strip()})),
            json.dumps(
                {str(k).strip().lower(): str(v).strip().lower() for k, v in col_types.items() if str(k).strip()}
            ),
            table_type,
            "discovery",
            run_id,
        )
    rows = [by_key[key] for key in sorted(by_key)]

    if not rows:
        return 0

    lb_exec_values(
        f"INSERT INTO {S}.uc_table_columns_cache "
        "(table_catalog, table_schema, table_name, column_names, column_types, table_type, source, run_id, refreshed_at) "
        "VALUES %s "
        "ON CONFLICT (table_catalog, table_schema, table_name) DO UPDATE SET "
        "column_names = EXCLUDED.column_names, "
        "column_types = EXCLUDED.column_types, "
        "table_type = EXCLUDED.table_type, "
        "source = EXCLUDED.source, "
        "run_id = EXCLUDED.run_id, "
        "refreshed_at = NOW()",
        rows,
        template="(%s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, NOW())",
    )
    return len(rows)


def _close_running_step(status: str, detail=None, metrics=None):
    """Complete the current RUNNING step with wall duration and optional JSON metrics."""
    parts = [
        "status=%s",
        "completed_at=NOW()",
        "duration_sec = EXTRACT(EPOCH FROM (NOW() - started_at))",
    ]
    params = [status]
    if detail is not None:
        parts.append("detail=%s")
        params.append(detail)
    if metrics is not None:
        parts.append("metrics=%s::jsonb")
        params.append(json.dumps(metrics))
    params.append(run_id)
    lb_exec(
        f"UPDATE {S}.pipeline_steps SET {', '.join(parts)} WHERE run_id=%s AND status='RUNNING'",
        tuple(params),
    )


def emit_step(step_key, label, detail="", metrics_for_previous_step=None):
    _close_running_step("COMPLETED", detail=None, metrics=metrics_for_previous_step)
    lb_exec(
        f"INSERT INTO {S}.pipeline_steps (run_id, step_key, label, status, detail) VALUES (%s, %s, %s, 'RUNNING', %s)",
        (run_id, step_key, label, detail),
    )
    logger.info("[%s] %s - %s", step_key, label, detail)


def complete_step(detail=None, metrics=None):
    _close_running_step("COMPLETED", detail=detail, metrics=metrics)


def fail_step(detail, metrics=None):
    _close_running_step("FAILED", detail=detail, metrics=metrics)


def fetch_step_timings_for_run():
    """Ordered step records with duration and metrics (for pipeline_runs.stats)."""
    rows = lb_fetch(
        f"SELECT step_key, duration_sec, metrics FROM {S}.pipeline_steps WHERE run_id=%s ORDER BY id ASC",
        (run_id,),
    )
    out = []
    for r in rows:
        m = r.get("metrics")
        if isinstance(m, str):
            try:
                m = json.loads(m)
            except (TypeError, ValueError):
                pass
        out.append(
            {
                "step_key": r.get("step_key"),
                "duration_sec": float(r["duration_sec"]) if r.get("duration_sec") is not None else None,
                "metrics": m,
            }
        )
    return out


def batched(items, batch_size):
    for idx in range(0, len(items), batch_size):
        yield items[idx : idx + batch_size]


def cleanup_temp_artifacts():
    try:
        _delete_staging_rows_for_run(spark, staging_raw_bt, run_id)
        _delete_staging_rows_for_run(spark, staging_filtered_bt, run_id)
        _delete_staging_rows_for_run(spark, staging_parsed_bt, run_id)
    except Exception as cleanup_err:  # noqa: BLE001 - cleanup is best effort; retention removes the rows later
        logger.warning("Staging cleanup failed for run_id=%s: %s", run_id, cleanup_err)


def _stage_delta(frame, table_fqn):
    """Delta fallback for a materialized frame: write this run's partition, then read it back."""
    (
        frame.withColumn("run_id", F.lit(run_id))
        .write.format("delta")
        .option("mergeSchema", "true")
        .mode("append")
        .partitionBy("run_id")
        .saveAsTable(table_fqn)
    )
    return spark.table(table_fqn).where(F.col("run_id") == run_id).drop("run_id")


# Every frame materialized in this run, released in the final finally block (cache mode only).
_materialized_frames: list = []


def _materialize(frame, **kwargs):
    from src.df_materialize import materialize

    out, mode = materialize(frame, **kwargs)
    _materialized_frames.append((out, mode))
    return out, mode


def release_materialized_frames():
    from src.df_materialize import release_frame

    for frame, mode in _materialized_frames:
        release_frame(frame, mode)
    _materialized_frames.clear()


def retain_staging_runs():
    """Backstop for runs that died before cleanup_temp_artifacts(): keep the newest STAGING_RUN_RETENTION runs
    (ranked by pipeline_runs.started_at, this run and the runs still in progress always included) and delete the
    partitions of the others from
    the staging Delta tables. Tables that do not exist (cache mode, or materialize_parsed_delta off) are skipped.
    Never fails the run; any error is logged as a warning."""
    try:
        from src.discovery_staging import (
            STAGING_RUN_RETENTION,
            build_retention_delete_sql,
            select_retained_run_ids,
        )

        stamp_rows = lb_fetch(f"SELECT run_id, started_at FROM {S}.pipeline_runs ORDER BY started_at DESC LIMIT 100")
        # Runs of other pipelines still in progress use their partitions, however many runs started since.
        running_rows = lb_fetch(
            f"SELECT run_id FROM {S}.pipeline_runs WHERE status = 'RUNNING' AND started_at > NOW() - INTERVAL '2 days'"
        )
        keep_ids = select_retained_run_ids(
            [(row["run_id"], row["started_at"]) for row in stamp_rows],
            current_run_id=run_id,
            keep_n=STAGING_RUN_RETENTION,
            running_run_ids=[row["run_id"] for row in running_rows],
        )
        for table_fqn, table_bt in (
            (staging_raw_fqn, staging_raw_bt),
            (staging_parsed_fqn, staging_parsed_bt),
            (staging_filtered_fqn, staging_filtered_bt),
        ):
            if not spark.catalog.tableExists(table_fqn):
                logger.info("Staging retention skipped for %s: table does not exist", table_fqn)
                continue
            delete_sql = build_retention_delete_sql(table_bt, keep_ids)
            try:
                deleted = spark.sql(delete_sql).collect()
                logger.info(
                    "Staging retention on %s kept %d run(s) (%s): %s",
                    table_fqn,
                    len(keep_ids),
                    ",".join(keep_ids),
                    deleted[0].asDict() if deleted else "no result",
                )
            except Exception as table_err:  # noqa: BLE001 - retention is best effort; the run's results are already written
                logger.warning("Staging retention failed for %s: %s", table_fqn, table_err)
    except Exception as retention_err:  # noqa: BLE001 - retention is best effort; the run's results are already written
        logger.warning("Staging retention failed (run %s is not affected): %s", run_id, retention_err)


class _NotebookExitRequested(Exception):
    def __init__(self, payload):
        self.payload = payload if isinstance(payload, str) else json.dumps(payload)
        super().__init__(self.payload)


# COMMAND ----------

try:
    t0 = time.time()

    # The pipeline this run belongs to: the job passes its id, a run without one is the Default pipeline's.
    _pipeline_param = (_widget("pipeline_id") or "").strip()
    _pipeline_rows = (
        lb_fetch(f"SELECT id, is_default FROM {S}.discovery_pipelines WHERE id = %s", (int(_pipeline_param),))
        if _pipeline_param
        else lb_fetch(f"SELECT id, is_default FROM {S}.discovery_pipelines WHERE is_default")
    )
    if not _pipeline_rows:
        raise ValueError(f"discovery pipeline {_pipeline_param or 'Default'} not found")
    discovery_pipeline_id = int(_pipeline_rows[0]["id"])
    discovery_pipeline_is_default = bool(_pipeline_rows[0]["is_default"])
    lb_exec(f"UPDATE {S}.pipeline_runs SET pipeline_id = %s WHERE run_id = %s", (discovery_pipeline_id, run_id))

    emit_step(
        "INITIALIZING",
        "Loading configuration",
        f"Range={analysis_start_date}..{analysis_end_date}, min_freq={min_frequency}, min_dur={min_duration_sec}s",
    )

    _ensure_staging_schema(spark, _staging_catalog, _staging_schema)

    _delete_staging_rows_for_run(spark, staging_raw_bt, run_id)
    _delete_staging_rows_for_run(spark, staging_filtered_bt, run_id)
    _delete_staging_rows_for_run(spark, staging_parsed_bt, run_id)

    from src.config import PipelineConfig
    from src.discovery_runtime import (
        default_analysis_date_range,
        discovery_config_map,
        resolve_analysis_time_range,
        resolve_feature_support_config,
    )
    from src.group_naming import NAMING_SOURCE_FALLBACK, NAMING_SOURCE_LLM, fallback_group_names, needs_naming

    if not analysis_start_date or not analysis_end_date:
        analysis_start_date, analysis_end_date = default_analysis_date_range(days=7)

    pipeline_cfg = PipelineConfig(
        min_duration_sec=min_duration_sec,
        min_frequency=min_frequency,
        min_complexity=min_complexity,
        min_daily_compute_waste_sec=min_daily_compute_waste_sec,
        min_support=fp_tree_min_support,
        output_catalog=output_catalog,
        output_schema=output_schema,
    )

    from src.discovery_filters import (
        APP_PRINCIPAL_IDS_CONFIG_KEY,
        DISCOVERY_JOB_IDS_CONFIG_KEY,
        discovery_excluded_principals,
        parse_job_ids,
    )

    # The feature support settings come with the run's parameters (the pipeline snapshot), not from here.
    _discovery_cfg_rows = lb_fetch(
        f"SELECT key, value FROM {S}.discovery_config "
        f"WHERE key IN ("
        f"'token_schema_version', "
        f"'{APP_PRINCIPAL_IDS_CONFIG_KEY}', "
        f"'{DISCOVERY_JOB_IDS_CONFIG_KEY}'"
        f")"
    )
    _discovery_cfg = discovery_config_map(_discovery_cfg_rows)
    # Every app principal that ever ran this app (written by the app when it triggers discovery). Their probes
    # are excluded below, not just the current deployment's principal.

    # Per-deployment key for consumer pseudonyms (consumption_profile.consumer_hash). Created once. It is not
    # an editable setting, so /config never returns it. ON CONFLICT keeps a concurrent first run consistent.
    from src.consumption_profile import new_consumer_hash_key

    lb_exec(
        f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
        "VALUES ('consumer_hash_key', %s, NOW(), 'job') ON CONFLICT (key) DO NOTHING",
        (new_consumer_hash_key(),),
    )
    _consumer_hash_key = lb_fetch(f"SELECT value FROM {S}.discovery_config WHERE key = 'consumer_hash_key'")[0]["value"]

    # Per-deployment key for measure tokens (measure_tokens.derived/composed digests). Created once, the same
    # way as the consumer key, and never editable or returned. Validation in the app loads the same row, so
    # mined and recomputed tokens agree. The key is installed before any mining runs.
    import secrets as _secrets

    from src.measure_tokens import set_measure_token_key

    lb_exec(
        f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
        "VALUES ('token_key', %s, NOW(), 'job') ON CONFLICT (key) DO NOTHING",
        (_secrets.token_hex(32),),
    )
    _token_key = lb_fetch(f"SELECT value FROM {S}.discovery_config WHERE key = 'token_key'")[0]["value"]
    set_measure_token_key(_token_key)

    try:
        from src.discovery_constants import EXPECTED_TOKEN_SCHEMA_VERSION

        _ts_val = _discovery_cfg.get("token_schema_version", "")
        if _ts_val != str(EXPECTED_TOKEN_SCHEMA_VERSION):
            logger.warning(
                "token_schema_version in Lakebase is %r; code expects %r - "
                "truncate discovery data (not settings) and re-run after updating config.",
                _ts_val,
                EXPECTED_TOKEN_SCHEMA_VERSION,
            )
    except Exception as _ts_err:  # noqa: BLE001 - an advisory check
        logger.debug("token_schema_version check skipped: %s", _ts_err)

    _feature_support_cfg = resolve_feature_support_config(
        _discovery_cfg,
        bootstrap_n=feature_support_bootstrap_n,
        stability_weight=feature_support_stability_weight,
        adaptive_types=feature_support_adaptive_types,
    )
    feature_support_bootstrap_n = _feature_support_cfg.bootstrap_n
    feature_support_stability_weight = _feature_support_cfg.stability_weight
    feature_support_adaptive_types = _feature_support_cfg.adaptive_types

    logger.info(
        "Resolved Lakebase runtime config: bootstrap_n=%s stability_weight=%s adaptive_types=%s",
        feature_support_bootstrap_n,
        feature_support_stability_weight,
        ",".join(feature_support_adaptive_types),
    )

    # ---- STEP 2: Fetch query history via Spark ----
    start_time_str, end_time_str = resolve_analysis_time_range(
        start_date=analysis_start_date,
        end_date=analysis_end_date,
    )

    emit_step(
        "FETCHING_QUERIES",
        "Fetching query history",
        f"Reading system.query.history ({analysis_start_date} .. {analysis_end_date})",
    )

    from src.adoption import is_service_principal_identity
    from src.discovery_filters import APP_PROBE_COMMENT, METRIC_VIEW_CALL_REGEX

    generated_ns = f"{output_catalog}.{output_schema}".lower()
    # Statements issued by any discovery job or by the adoption job (re-validation reads, EXPLAIN probes) never
    # become candidates. They are matched by job id. This job's identity is matched by name only when it is a service
    # principal, so a human deployer's own queries stay in the workload.
    _job_identity = str(spark.sql("SELECT current_user()").first()[0] or "").strip()
    _job_identity_lower = _job_identity.lower() if is_service_principal_identity(_job_identity) else ""
    # Every discovery job of the deployment (the bundle job and the pipeline jobs) and the adoption job.
    _excluded_job_ids = sorted(
        {
            j
            for j in (
                (_widget("self_job_id") or "").strip(),
                (_widget("adoption_job_id") or "").strip(),
                *parse_job_ids(_discovery_cfg.get(DISCOVERY_JOB_IDS_CONFIG_KEY)),
            )
            if j.isdigit()
        }
    )
    _identity_filter = (
        F.lower(F.coalesce(F.col("executed_by"), F.lit(""))) != F.lit(_job_identity_lower)
        if _job_identity_lower
        else F.lit(True)
    )
    _job_id_filter = (
        ~F.coalesce(F.col("query_source.job_info.job_id"), F.lit("")).isin(_excluded_job_ids)
        if _excluded_job_ids
        else F.lit(True)
    )
    # The app's own statements (compile probes, EXPLAIN checks) run as the app service principal and carry
    # APP_PROBE_COMMENT. Both are excluded on the raw statement_text, before truncation or masking.
    # Every stored app principal (earlier deployments) plus the current one from the widget.
    _app_principals_excluded = discovery_excluded_principals(
        _discovery_cfg.get(APP_PRINCIPAL_IDS_CONFIG_KEY),
        _widget("app_principal_id"),
    )
    _app_identity_filter = (
        ~F.lower(F.coalesce(F.col("executed_by"), F.lit(""))).isin(_app_principals_excluded)
        if _app_principals_excluded
        else F.lit(True)
    )
    _app_probe_filter = ~F.lower(F.col("statement_text")).contains(APP_PROBE_COMMENT)
    # MEASURE() and AGG() calls read a metric view, which is already served. Statements that read a metric view as a
    # source are dropped at the source gate below (metric views are not eligible sources).
    _metric_view_call_filter = ~F.lower(F.col("statement_text")).rlike(METRIC_VIEW_CALL_REGEX)

    base_history_df = (
        spark.read.table("system.query.history")
        .where(
            (F.col("statement_type").isin(list(pipeline_cfg.statement_types)))
            & (F.col("execution_status").isin(list(pipeline_cfg.execution_statuses)))
            & (F.col("compute.type").isin(list(pipeline_cfg.compute_types)))
            & (F.col("start_time").between(start_time_str, end_time_str))
            & (F.col("total_duration_ms") >= pipeline_cfg.min_duration_sec * 1000)
            & (F.length(F.col("statement_text")) > pipeline_cfg.min_query_length)
            & (~F.lower(F.col("statement_text")).contains(generated_ns))
            & _identity_filter
            & _job_id_filter
            & _app_identity_filter
            & _app_probe_filter
            & _metric_view_call_filter
        )
        .select(
            "statement_text",
            F.sha2(F.col("statement_text"), 256).alias("sql_hash"),
            "total_duration_ms",
            F.coalesce(F.col("execution_duration_ms"), F.lit(0)).alias("execution_duration_ms"),
            "end_time",
            "statement_id",
            "query_source",
            F.coalesce(F.col("executed_by"), F.lit("unknown")).alias("executed_by"),
        )
    )

    # system.query.history is read once on the mining path (see the materialization below). The masked-text probe
    # reads it again only when the window has no usable rows.
    query_text_scope_terms = []
    if _default_catalog:
        query_text_scope_terms.append(_default_catalog.strip().lower())
    if _default_schema:
        query_text_scope_terms.append(_default_schema.strip().lower())
    query_text_scope_terms = sorted({term for term in query_text_scope_terms if term})
    scope_cond = None
    if query_text_scope_terms:
        statement_text_lower = F.lower(F.col("statement_text"))
        for term in query_text_scope_terms:
            term_cond = statement_text_lower.contains(term)
            scope_cond = term_cond if scope_cond is None else (scope_cond | term_cond)

    # One read of system.query.history. Every base-filtered row is materialized once with an in_scope flag. A row
    # outside the scope keeps only the flag (no statement text, no ids), so it costs almost nothing in the snapshot
    # and exists only to count it. Both counts come from one aggregation over the snapshot, and the scoped rows are a
    # filter on it. Later steps read the snapshot, never the system table.
    _in_scope = scope_cond if scope_cond is not None else F.lit(True)

    def _scoped_only(column):
        return F.when(F.col("in_scope"), column)

    _history_all_df, history_materialization = _materialize(
        base_history_df.withColumn("in_scope", _in_scope).select(
            "in_scope",
            _scoped_only(F.col("sql_hash")).alias("sql_hash"),
            _scoped_only(F.length(F.col("statement_text")) > parse_sql_char_cap).alias("sql_truncated"),
            _scoped_only(F.substring(F.col("statement_text"), 1, parse_sql_char_cap)).alias("statement_text"),
            _scoped_only(F.col("total_duration_ms")).alias("total_duration_ms"),
            _scoped_only(F.col("execution_duration_ms")).alias("execution_duration_ms"),
            _scoped_only(F.col("end_time")).alias("end_time"),
            _scoped_only(F.col("statement_id")).alias("statement_id"),
            _scoped_only(F.col("query_source")).alias("query_source"),
            _scoped_only(F.col("executed_by")).alias("executed_by"),
        ),
        delta_fallback=lambda frame: _stage_delta(frame, staging_raw_fqn),
    )
    _history_counts = _history_all_df.agg(
        F.count(F.lit(1)).alias("raw_history_count_before_scope_filter"),
        F.sum(F.when(F.col("in_scope"), 1).otherwise(0)).alias("raw_history_count"),
    ).first()
    raw_history_count_before_scope_filter = int(_history_counts["raw_history_count_before_scope_filter"] or 0)
    raw_history_count = int(_history_counts["raw_history_count"] or 0)
    history_df = _history_all_df.where(F.col("in_scope")).drop("in_scope")

    if history_df.isEmpty():
        # Since Aug 2026, statement_text is masked as <REDACTED> unless the reader is an account admin
        # or a member of the account-level databricks_pii_access group. Fail fast with guidance instead
        # of mining an empty workload.
        # Same filters as the mining query (type, status, compute, window, duration), so a masked row
        # outside this workload cannot trigger the error. Text-length and scope filters are skipped: the
        # masked value has no usable length or scope.
        masked_rows = int(
            spark.read.table("system.query.history")
            .where(
                (F.col("statement_type").isin(list(pipeline_cfg.statement_types)))
                & (F.col("execution_status").isin(list(pipeline_cfg.execution_statuses)))
                & (F.col("compute.type").isin(list(pipeline_cfg.compute_types)))
                & (F.col("start_time").between(start_time_str, end_time_str))
                & (F.col("total_duration_ms") >= pipeline_cfg.min_duration_sec * 1000)
                & (F.col("statement_text") == "<REDACTED>")
            )
            .limit(1)
            .count()
        )
        if masked_rows:
            raise RuntimeError(
                "system.query.history.statement_text is masked (<REDACTED>) for the identity running this job, "
                "so there is no SQL to mine. Run the discovery job as an account admin or as a member of the "
                "account-level databricks_pii_access group."
            )
    # ---- STEP 3: Parse + Extract features in parallel via Pandas UDF ----
    emit_step(
        "PARSING_AND_EXTRACTING",
        "Parsing SQL & extracting features",
        f"Pandas UDF, repartition={max(32, parse_repartition_count)}, "
        f"materialize_parsed_delta={'on' if materialize_parsed_delta else 'off'}",
        metrics_for_previous_step={
            "raw_query_rows_before_scope_filter": raw_history_count_before_scope_filter,
            "raw_query_rows": raw_history_count,
            "query_text_scope_terms": query_text_scope_terms,
        },
    )

    def try_set_spark_conf(key: str, value: str):
        try:
            spark.conf.set(key, value)
        except Exception as conf_err:  # noqa: BLE001 - a Spark setting the compute refuses is skipped
            msg = str(conf_err)
            if "CONFIG_NOT_AVAILABLE" in msg:
                logger.debug(
                    "Spark conf %s not set on Connect/serverless (expected): %s",
                    key,
                    msg.split("\n", 1)[0][:300],
                )
            else:
                logger.warning("Spark conf %s unavailable on this runtime: %s", key, conf_err)

    try_set_spark_conf(
        "spark.sql.execution.arrow.maxRecordsPerBatch",
        str(max(2, arrow_max_records_per_batch)),
    )
    try_set_spark_conf("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")

    from src.discovery_metadata import resolve_schema_maps
    from src.mv_diagnostics import NON_BASE_SOURCE_OBJECT, UNKNOWN_SOURCE_OBJECT
    from src.source_object_metadata import (
        BASE_TABLE_ONLY,
        NO_SOURCE_OBJECTS,
        normalize_source_object_fqn,
    )

    unique_sql_df = (
        history_df.select("sql_hash", "sql_truncated", "statement_text")
        .dropDuplicates(["sql_hash"])
        .repartition(max(32, parse_repartition_count), "sql_hash")
    )

    _discover_tables_schema = StructType([StructField("tables_json", StringType(), True)])

    @F.pandas_udf(_discover_tables_schema, F.PandasUDFType.SCALAR)
    def discover_table_refs(sql_col):
        import json as _json

        import pandas as pd

        from src.discovery_metadata import extract_table_fqns_from_sql as _extract_table_fqns_from_sql

        rows = []
        for sql in sql_col:
            try:
                rows.append(
                    _json.dumps(
                        _extract_table_fqns_from_sql(
                            sql,
                            default_catalog=_default_catalog,
                            default_schema=_default_schema,
                        )
                    )
                )
            except Exception:  # noqa: BLE001 - a statement whose tables cannot be read is mined without them
                rows.append("[]")
        return pd.DataFrame({"tables_json": rows})

    _tables_array_schema = ArrayType(StringType())
    observed_fqns_df = (
        unique_sql_df.select(discover_table_refs(F.col("statement_text")).alias("discovered"))
        .select(
            F.explode_outer(F.from_json(F.col("discovered.tables_json"), _tables_array_schema)).alias("source_object")
        )
        .where(F.col("source_object").isNotNull() & (F.length(F.col("source_object")) > 0))
        .distinct()
    )
    observed_source_objects = sorted(
        {
            normalize_source_object_fqn(row["source_object"])
            for row in observed_fqns_df.collect()
            if normalize_source_object_fqn(row["source_object"])
        }
    )
    observed_source_object_count = len(observed_source_objects)
    logger.info(
        "Observed source objects in query subset: %d (metadata_scope_mode=%s)",
        observed_source_object_count,
        _metadata_scope_mode,
    )

    _schema_fqn_map: dict = {}
    _schema_fqn_types: dict = {}
    _schema_fqn_table_types: dict = {}
    schema_cache_table_count = 0
    # Spark Connect / serverless: no spark.sparkContext.broadcast - use a closure-captured dict
    # for the Pandas UDF (pickled with the function; large maps increase driver task payload size).
    _schema_map_for_udf: Optional[dict] = None
    _table_type_map_for_udf: Optional[dict] = None
    _metadata_mode_used = _metadata_scope_mode
    try:
        _schema_fqn_map, _schema_fqn_types, _schema_fqn_table_types, _metadata_mode_used = resolve_schema_maps(
            spark,
            observed_source_objects,
            metadata_scope_mode=_metadata_scope_mode,
            metadata_observed_fallback_max=_metadata_observed_fallback_max,
            default_catalog=_default_catalog,
            default_schema=_default_schema,
            skip_catalog=_skip_catalog,
            skip_schema=_skip_schema,
        )
    except Exception as _schema_err:  # noqa: BLE001 - parsing without the catalog still mines, at a lower lineage quality
        logger.warning(
            "Could not load UC metadata for discovery - parsing without schema: %s",
            _schema_err,
        )
        _schema_fqn_map = {}
        _schema_fqn_types = {}
        _schema_fqn_table_types = {}

    if raw_history_count > 0 and not _schema_fqn_map and not _schema_fqn_table_types:
        raise RuntimeError(
            "UC metadata resolution returned zero objects despite "
            f"{raw_history_count} scoped query-history rows "
            f"(metadata_scope_mode={_metadata_scope_mode}, "
            f"mode_used={_metadata_mode_used}, "
            f"default_catalog={_default_catalog or '(empty)'}, "
            f"default_schema={_default_schema or '(empty)'}, "
            f"observed_source_objects={observed_source_object_count})."
        )

    if _schema_fqn_map:
        try:
            schema_cache_table_count = persist_schema_cache(
                _schema_fqn_map,
                _schema_fqn_types,
                _schema_fqn_table_types,
            )
            logger.info(
                "Persisted %d table schema cache row(s) to Lakebase",
                schema_cache_table_count,
            )
        except Exception as _cache_err:  # noqa: BLE001 - the cache only speeds up create-time validation
            logger.warning("Could not persist schema cache to Lakebase: %s", _cache_err)

    if _schema_fqn_map:
        _schema_map_for_udf = {k: list(v) for k, v in _schema_fqn_map.items()}
    if _schema_fqn_table_types:
        _table_type_map_for_udf = dict(_schema_fqn_table_types)

    resolved_source_object_count = 0
    if observed_source_objects and _schema_fqn_table_types:
        resolved_source_object_count = sum(
            1 for source_object in observed_source_objects if source_object in _schema_fqn_table_types
        )
        logger.info(
            "Configured metadata scope resolved %d/%d observed objects (mode=%s)",
            resolved_source_object_count,
            observed_source_object_count,
            _metadata_mode_used,
        )

    # Arrow/Pandas UDF output is always nullable in practice; Spark 3.5+ asserts exact nullability.
    parse_result_schema = StructType(
        [
            StructField("fingerprint", StringType(), True),
            StructField("features_json", StringType(), True),
            StructField("complexity", FloatType(), True),
            StructField("parse_method", StringType(), True),
            StructField("tables_json", StringType(), True),
            StructField("example_sql", StringType(), True),
            StructField("derived_expressions_json", StringType(), True),
            StructField("resolution_quality", FloatType(), True),
            StructField("source_objects_json", StringType(), True),
            StructField("source_object_status", StringType(), True),
            StructField("metric_view_source_eligible", BooleanType(), True),
            StructField("invalid_source_objects_json", StringType(), True),
            StructField("skipped_source_objects_json", StringType(), True),
            StructField("skip_namespace_match", BooleanType(), True),
            StructField("metric_view_compatible", BooleanType(), True),
            StructField("unsupported_reason", StringType(), True),
        ]
    )

    _gc_batch = udf_gc_after_batch
    # Worker processes never inherit the driver's measure token key. The key is captured in the closure and
    # installed as the first statement of the UDF body (src/parse_worker.py does the parsing).
    _token_key_for_udf = _token_key

    @F.pandas_udf(parse_result_schema, F.PandasUDFType.SCALAR)
    def parse_and_extract(sql_col):
        from src.measure_tokens import set_measure_token_key

        set_measure_token_key(_token_key_for_udf)
        from src.parse_worker import parse_statement_batch

        return parse_statement_batch(
            sql_col,
            token_key=_token_key_for_udf,
            schema_map=_schema_map_for_udf,
            table_type_map=_table_type_map_for_udf,
            default_catalog=_default_catalog,
            default_schema=_default_schema,
            skip_catalog=_skip_catalog,
            skip_schema=_skip_schema,
            gc_batch=_gc_batch,
        )

    feature_array_schema = ArrayType(StringType())
    # Recency weight exp(-k * age_hours), k = ln(2) / half_life_hours (app/src/discovery_runtime.py).
    # recency_half_life_hours: auto (half the analysis window), a number of hours, or 0/off to disable.
    from src.discovery_runtime import analysis_window_hours, resolve_recency_decay_per_hour

    recency_decay = resolve_recency_decay_per_hour(
        _runtime_str("recency_half_life_hours", "DISCOVERY_RECENCY_HALF_LIFE_HOURS", "auto"),
        window_hours=analysis_window_hours(analysis_start_date, analysis_end_date),
    )
    logger.info(
        "recency decay k=%.6f per hour (half-life %s h)",
        recency_decay,
        (math.log(2) / recency_decay) if recency_decay > 0 else "off",
    )

    parsed_unique_df = unique_sql_df.select(
        F.col("sql_hash"),
        F.col("sql_truncated"),
        parse_and_extract(F.col("statement_text")).alias("parsed"),
    ).select(
        F.col("sql_hash"),
        F.col("sql_truncated"),
        F.col("parsed.fingerprint").alias("fingerprint"),
        F.col("parsed.features_json").alias("features_json"),
        F.col("parsed.complexity").alias("complexity"),
        F.col("parsed.parse_method").alias("parse_method"),
        F.col("parsed.tables_json").alias("tables_json"),
        F.col("parsed.example_sql").alias("example_sql"),
        F.col("parsed.derived_expressions_json").alias("derived_expressions_json"),
        F.col("parsed.resolution_quality").alias("resolution_quality"),
        F.col("parsed.source_objects_json").alias("source_objects_json"),
        F.col("parsed.source_object_status").alias("source_object_status"),
        F.col("parsed.metric_view_source_eligible").alias("metric_view_source_eligible"),
        F.col("parsed.invalid_source_objects_json").alias("invalid_source_objects_json"),
        F.col("parsed.skipped_source_objects_json").alias("skipped_source_objects_json"),
        F.col("parsed.skip_namespace_match").alias("skip_namespace_match"),
        F.col("parsed.metric_view_compatible").alias("metric_view_compatible"),
        F.col("parsed.unsupported_reason").alias("unsupported_reason"),
    )

    # The Pandas UDF runs once, when this frame is materialized. The gate stats, the filtered write and the profiles
    # all read the materialized result. materialize_parsed_delta=1 forces the Delta staging path.
    parsed_unique_df, parsed_materialization = _materialize(
        parsed_unique_df,
        delta_fallback=lambda frame: _stage_delta(frame, staging_parsed_fqn),
        force_delta=materialize_parsed_delta,
    )
    # One row per sql_hash, so this count is the unique statement count, read from the materialized frame.
    unique_sql_count = int(parsed_unique_df.count())
    logger.info("Unique SQL statements in date range: %d", unique_sql_count)

    # sql_truncated is carried by both sides (history rows and parsed unique statements): keep the parsed copy,
    # otherwise Spark Connect raises AMBIGUOUS_REFERENCE on the select below.
    parsed_df_all = (
        history_df.drop("sql_truncated")
        .join(parsed_unique_df, on="sql_hash", how="inner")
        .select(
            "fingerprint",
            "features_json",
            "complexity",
            "parse_method",
            "tables_json",
            "example_sql",
            "derived_expressions_json",
            "resolution_quality",
            "source_objects_json",
            "source_object_status",
            "metric_view_source_eligible",
            "invalid_source_objects_json",
            "skipped_source_objects_json",
            "skip_namespace_match",
            "metric_view_compatible",
            "unsupported_reason",
            "sql_truncated",
            "total_duration_ms",
            "execution_duration_ms",
            "executed_by",
            "end_time",
            "statement_id",
            "query_source",
            F.exp(
                -recency_decay * (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.col("end_time"))) / 3600
            ).alias("recency_weight"),
        )
    )
    parsed_df = parsed_df_all.where(
        F.coalesce(F.col("metric_view_source_eligible"), F.lit(False))
        & (~F.coalesce(F.col("skip_namespace_match"), F.lit(False)))
        & F.coalesce(F.col("metric_view_compatible"), F.lit(True))
    )

    from src.parse_worker import PARSE_ERROR_RATE_LIMIT, check_parse_error_rate, parse_error_rate

    source_gate_stats_row = parsed_df_all.agg(
        F.sum(F.when(F.col("source_object_status") == BASE_TABLE_ONLY, 1).otherwise(0)).alias(
            "base_table_only_query_count"
        ),
        F.sum(F.when(F.col("source_object_status") == NON_BASE_SOURCE_OBJECT, 1).otherwise(0)).alias(
            "non_base_source_query_count"
        ),
        F.sum(F.when(F.col("source_object_status") == UNKNOWN_SOURCE_OBJECT, 1).otherwise(0)).alias(
            "unknown_source_query_count"
        ),
        F.sum(F.when(F.col("source_object_status") == NO_SOURCE_OBJECTS, 1).otherwise(0)).alias(
            "no_source_query_count"
        ),
        F.sum(F.when(F.coalesce(F.col("metric_view_source_eligible"), F.lit(False)), 1).otherwise(0)).alias(
            "metric_view_source_eligible_query_count"
        ),
        F.sum(F.when(F.coalesce(F.col("skip_namespace_match"), F.lit(False)), 1).otherwise(0)).alias(
            "skip_namespace_query_count"
        ),
        F.sum(F.when(~F.coalesce(F.col("metric_view_compatible"), F.lit(True)), 1).otherwise(0)).alias(
            "unsupported_metric_view_query_count"
        ),
        # Parse failures over every executed statement (not after the complexity gate, which drops them).
        F.count("*").alias("parse_statement_count"),
        F.sum(F.when(F.col("parse_method") == "error", 1).otherwise(0)).alias("parse_error_statement_count"),
    ).first()
    base_table_only_query_count = int(source_gate_stats_row["base_table_only_query_count"] or 0)
    non_base_source_query_count = int(source_gate_stats_row["non_base_source_query_count"] or 0)
    unknown_source_query_count = int(source_gate_stats_row["unknown_source_query_count"] or 0)
    no_source_query_count = int(source_gate_stats_row["no_source_query_count"] or 0)
    metric_view_source_eligible_query_count = int(source_gate_stats_row["metric_view_source_eligible_query_count"] or 0)
    skip_namespace_query_count = int(source_gate_stats_row["skip_namespace_query_count"] or 0)
    unsupported_metric_view_query_count = int(source_gate_stats_row["unsupported_metric_view_query_count"] or 0)
    parse_statement_count = int(source_gate_stats_row["parse_statement_count"] or 0)
    parse_error_statement_count = int(source_gate_stats_row["parse_error_statement_count"] or 0)
    parse_error_share = parse_error_rate(parse_error_statement_count, parse_statement_count)
    if (
        unknown_source_query_count
        or no_source_query_count
        or skip_namespace_query_count
        or unsupported_metric_view_query_count
    ):
        logger.info(
            "Source-object/support gate excluded %d query row(s): %d unknown, %d with no source objects, %d in skipped namespace, %d UNION; %d non-base table-like row(s) remain eligible for metric-view mining",
            unknown_source_query_count
            + no_source_query_count
            + skip_namespace_query_count
            + unsupported_metric_view_query_count,
            unknown_source_query_count,
            no_source_query_count,
            skip_namespace_query_count,
            unsupported_metric_view_query_count,
            non_base_source_query_count,
        )

    # ---- STEP 4: Spark-native deduplication ----
    emit_step(
        "DEDUPLICATING",
        "Deduplicating & filtering patterns",
        "Grouping by structural fingerprint, applying impact thresholds",
        metrics_for_previous_step={
            "parse_repartition": max(32, parse_repartition_count),
            "unique_sql_count": unique_sql_count,
            "materialize_parsed_delta": bool(materialize_parsed_delta),
            "history_materialization_mode": history_materialization,
            "parsed_materialization_mode": parsed_materialization,
            "metadata_scope_mode": _metadata_scope_mode,
            "metadata_scope_mode_used": _metadata_mode_used,
            "metadata_observed_fallback_max": _metadata_observed_fallback_max,
            "schema_metadata_objects": len(_schema_fqn_map),
            "schema_metadata_base_tables": sum(1 for tt in _schema_fqn_table_types.values() if tt == "BASE TABLE"),
            "schema_cache_tables": schema_cache_table_count,
            "source_validation_observed_objects": observed_source_object_count,
            "source_validation_resolved_objects": resolved_source_object_count,
            "source_gate_base_table_only_queries": base_table_only_query_count,
            "source_gate_non_base_queries": non_base_source_query_count,
            "source_gate_unknown_queries": unknown_source_query_count,
            "source_gate_no_source_queries": no_source_query_count,
            "metric_view_source_eligible_queries": metric_view_source_eligible_query_count,
            "source_gate_unsupported_union_queries": unsupported_metric_view_query_count,
            "arrow_max_records_per_batch": arrow_max_records_per_batch,
            "max_parse_sql_chars": parse_sql_char_cap,
            "parse_statements": parse_statement_count,
            "parse_error_statements": parse_error_statement_count,
            "parse_error_rate": round(parse_error_share, 4),
            "parse_error_rate_limit": PARSE_ERROR_RATE_LIMIT,
        },
    )
    # Run-level guard: above the limit the parser or its configuration is broken, and the complexity gate would
    # silently drop whole families. The run fails here, after the rate is in the step metrics.
    check_parse_error_rate(parse_error_statement_count, parse_statement_count)

    FREQ_CAP = 500
    representative_row = F.struct(
        F.when(F.col("parse_method") == "sqlglot", F.lit(0))
        .when(F.col("parse_method") == "regex", F.lit(1))
        .otherwise(F.lit(2))
        .alias("parse_rank"),
        F.when(F.col("sql_truncated"), F.lit(1)).otherwise(F.lit(0)).alias("truncation_rank"),
        # Negate so F.min() prefers higher resolution_quality (1.0 → -100, 0.0 → 0)
        (F.lit(0) - F.coalesce(F.col("resolution_quality"), F.lit(0.0)) * 100).cast("int").alias("quality_rank"),
        F.length(F.coalesce(F.col("example_sql"), F.lit(""))).alias("sql_length"),
        F.coalesce(F.col("example_sql"), F.lit("")).alias("example_sql"),
        F.coalesce(F.col("features_json"), F.lit("[]")).alias("features_json"),
        F.coalesce(F.col("tables_json"), F.lit("[]")).alias("tables_json"),
        F.coalesce(F.col("source_objects_json"), F.lit("[]")).alias("source_objects_json"),
        F.coalesce(F.col("source_object_status"), F.lit("UNKNOWN_SOURCE_OBJECT")).alias("source_object_status"),
        F.coalesce(F.col("metric_view_source_eligible"), F.lit(False)).alias("metric_view_source_eligible"),
        F.coalesce(F.col("parse_method"), F.lit("error")).alias("parse_method"),
        F.coalesce(F.col("derived_expressions_json"), F.lit("{}")).alias("derived_expressions_json"),
        F.coalesce(F.col("resolution_quality"), F.lit(0.0)).alias("resolution_quality"),
    )

    deduped_df = (
        parsed_df.groupBy("fingerprint")
        .agg(
            F.count("*").alias("frequency"),
            (F.sum(F.col("total_duration_ms") * F.col("recency_weight")) / F.sum(F.col("recency_weight"))).alias(
                "avg_duration_ms"
            ),
            F.sum("total_duration_ms").alias("total_duration_ms"),
            (F.sum(F.col("execution_duration_ms") * F.col("recency_weight")) / F.sum(F.col("recency_weight"))).alias(
                "avg_execution_ms"
            ),
            F.countDistinct("executed_by").alias("distinct_users"),
            F.max("complexity").alias("complexity"),
            F.min(representative_row).alias("representative"),
            F.max(F.when(F.col("sql_truncated"), F.lit(1)).otherwise(F.lit(0))).alias("sql_truncated_flag"),
        )
        .withColumn("features_json", F.col("representative.features_json"))
        .withColumn("tables_json", F.col("representative.tables_json"))
        .withColumn("source_objects_json", F.col("representative.source_objects_json"))
        .withColumn("source_object_status", F.col("representative.source_object_status"))
        .withColumn("metric_view_source_eligible", F.col("representative.metric_view_source_eligible"))
        .withColumn("example_sql", F.col("representative.example_sql"))
        .withColumn("parse_method", F.col("representative.parse_method"))
        .withColumn("derived_expressions_json", F.col("representative.derived_expressions_json"))
        .withColumn("resolution_quality", F.col("representative.resolution_quality"))
        .withColumn("effective_freq", F.pow(F.least(F.col("frequency"), F.lit(FREQ_CAP)), 0.7))
        .withColumn("user_diversity", F.log2(F.col("distinct_users") + 1))
        .withColumn("sql_truncated", F.col("sql_truncated_flag") == 1)
        .drop("representative", "sql_truncated_flag")
    )

    filtered_df = deduped_df.where(
        (F.col("frequency") >= min_frequency)
        & (F.col("complexity") >= min_complexity)
        & ((F.col("effective_freq") * F.col("avg_duration_ms") / 1000.0) >= min_daily_compute_waste_sec)
    )

    (
        filtered_df.withColumn("features_array", F.from_json(F.col("features_json"), feature_array_schema))
        .withColumn("tables_array", F.from_json(F.col("tables_json"), feature_array_schema))
        .withColumn("source_objects_array", F.from_json(F.col("source_objects_json"), feature_array_schema))
        .withColumn("chunk_id", F.pmod(F.xxhash64("fingerprint"), F.lit(driver_chunk_bucket_count)))
        .withColumn("run_id", F.lit(run_id))
        .write.format("delta")
        .option("mergeSchema", "true")
        .mode("append")
        .partitionBy("run_id", "chunk_id")
        .saveAsTable(staging_filtered_fqn)
    )
    filtered_candidates_df = spark.table(staging_filtered_fqn).where(F.col("run_id") == run_id).drop("run_id")

    filtered_stats_row = filtered_candidates_df.agg(
        F.count("*").alias("filtered_count"),
        F.sum("frequency").alias("query_count"),
        F.sum(F.when(F.col("parse_method") == "sqlglot", 1).otherwise(0)).alias("sqlglot_count"),
        F.sum(F.when(F.col("parse_method") == "regex", 1).otherwise(0)).alias("regex_count"),
        F.sum(F.when(F.col("parse_method") == "error", 1).otherwise(0)).alias("error_count"),
        F.sum(F.when(F.col("sql_truncated"), 1).otherwise(0)).alias("truncated_sql_count"),
    ).first()

    filtered_count = int(filtered_stats_row["filtered_count"] or 0)
    query_count = int(filtered_stats_row["query_count"] or 0)
    sqlglot_count = int(filtered_stats_row["sqlglot_count"] or 0)
    regex_count = int(filtered_stats_row["regex_count"] or 0)
    error_count = int(filtered_stats_row["error_count"] or 0)
    truncated_sql_count = int(filtered_stats_row["truncated_sql_count"] or 0)

    logger.info(
        "Materialized %d filtered fingerprints to %s (%d queries, %d truncated SQL texts)",
        filtered_count,
        staging_filtered_fqn,
        query_count,
        truncated_sql_count,
    )

    if filtered_count == 0:
        emit_step(
            "COMPLETE",
            "No patterns found",
            "No patterns pass the configured thresholds",
            metrics_for_previous_step={
                "filtered_fingerprints": 0,
                "dedup_query_rows": query_count,
                "sqlglot_count": sqlglot_count,
                "regex_count": regex_count,
                "error_count": error_count,
                "truncated_sql_count": truncated_sql_count,
            },
        )
        complete_step(metrics={"reason": "no_patterns_after_thresholds"})
        _empty_stats = {
            "empty_run": True,
            "step_timings": fetch_step_timings_for_run(),
        }
        lb_exec(
            f"UPDATE {S}.pipeline_runs SET completed_at=NOW(), status='COMPLETED', "
            f"queries_analyzed=0, patterns_found=0, elapsed_sec=%s, stats=%s WHERE run_id=%s",
            (round(time.time() - t0, 1), json.dumps(_empty_stats), run_id),
        )
        cleanup_temp_artifacts()
        retain_staging_runs()
        raise _NotebookExitRequested({"status": "empty", "queries": 0})

    # ---- STEP 5: Load finalized coverage for suppression ----
    suppressed_pattern_ids = set()
    suppressed_pattern_map = {}
    finalized_coverage = []
    try:
        finalized_mv_rows = lb_fetch(
            f"SELECT id, linked_pattern_ids, coverage_source_tables, "
            f"coverage_join_features, coverage_dimensions, coverage_measures, "
            f"validation_status "
            f"FROM {S}.mv_status WHERE status = 'FINALIZED'"
        )
        for fmv in finalized_mv_rows:
            lp = fmv.get("linked_pattern_ids") or []
            if isinstance(lp, str):
                lp = json.loads(lp)
            for pid in lp:
                if pid:
                    suppressed_pattern_ids.add(str(pid))
                    suppressed_pattern_map[str(pid)] = fmv["id"]

            cov_tables = fmv.get("coverage_source_tables") or []
            if isinstance(cov_tables, str):
                cov_tables = json.loads(cov_tables)
            cov_joins = fmv.get("coverage_join_features") or []
            if isinstance(cov_joins, str):
                cov_joins = json.loads(cov_joins)
            cov_dims = fmv.get("coverage_dimensions") or []
            if isinstance(cov_dims, str):
                cov_dims = json.loads(cov_dims)
            cov_measures = fmv.get("coverage_measures") or []
            if isinstance(cov_measures, str):
                cov_measures = json.loads(cov_measures)

            if cov_tables:
                finalized_coverage.append(
                    {
                        "mv_status_id": fmv["id"],
                        "source_tables": cov_tables,
                        "join_features": cov_joins,
                        "dimensions": cov_dims,
                        "measures": cov_measures,
                        "rewrite_probe_status": fmv.get("rewrite_probe_status"),
                        "rewrite_hit_rate": float(fmv.get("rewrite_hit_rate") or 0.0),
                    }
                )

        logger.info(
            "Suppression: %d exact pattern IDs, %d finalized coverage snapshots",
            len(suppressed_pattern_ids),
            len(finalized_coverage),
        )
    except Exception as e:  # noqa: BLE001 - the run mines without suppression; the warning says so
        logger.warning("Could not load finalized MVs for suppression: %s", e)

    emit_step(
        "RANKING_FEATURES",
        "Ranking features & building FP-Tree",
        f"{filtered_count} patterns ({query_count} queries, "
        f"{len(suppressed_pattern_ids)} suppressed, {len(finalized_coverage)} coverage snapshots, "
        f"{truncated_sql_count} truncated SQL texts)",
        metrics_for_previous_step={
            "filtered_fingerprints": filtered_count,
            "dedup_query_rows": query_count,
            "sqlglot_count": sqlglot_count,
            "regex_count": regex_count,
            "error_count": error_count,
            "truncated_sql_count": truncated_sql_count,
        },
    )

    from src.ast_parser import ParsedQuery
    from src.feature_ranker import build_feature_rank, reorder_feature_vector
    from src.feature_support import (
        build_bootstrap_feature_stability,
        build_feature_support_payload,
        build_weighted_feature_support,
        feature_sort_key,
        feature_type,
        select_weighted_items,
        support_weight,
    )
    from src.parallel_mining import RankedTrieRecord, build_parallel_trie_from_shards
    from src.spjg_extractor import SPJGFeature, SPJGProfile

    _feature_stage_started = time.perf_counter()
    feature_frequency_rows = (
        filtered_candidates_df.select(
            F.array_distinct(F.coalesce(F.col("features_array"), F.from_json(F.lit("[]"), feature_array_schema))).alias(
                "unique_features"
            ),
            F.col("frequency"),
        )
        .withColumn("feature_vector_size", F.size(F.col("unique_features")))
        .select(
            F.explode(F.col("unique_features")).alias("feature"),
            (F.col("frequency") * F.col("feature_vector_size")).cast("long").alias("rank_weight"),
        )
        .groupBy("feature")
        .agg(F.sum("rank_weight").cast("long").alias("weighted_frequency"))
        .collect()
    )
    feature_frequencies = {
        row["feature"]: int(row["weighted_frequency"] or 0) for row in feature_frequency_rows if row["feature"]
    }
    frequent_features, feature_rank = build_feature_rank(
        feature_frequencies,
        min_support=fp_tree_min_support,
    )
    _record_driver_stage(
        "feature_frequency",
        _feature_stage_started,
        feature_universe=len(feature_frequencies),
        frequent_features=len(frequent_features),
        filtered_fingerprints=filtered_count,
        query_count=query_count,
    )

    emit_step(
        "BUILDING_TRIE",
        "Building Pattern Trie",
        f"{len(frequent_features)} frequent features, "
        f"{len(feature_frequencies) - len(frequent_features)} pruned, "
        f"{driver_chunk_bucket_count} chunk buckets",
        metrics_for_previous_step={
            "frequent_features": len(frequent_features),
            "feature_universe": len(feature_frequencies),
            "fp_tree_min_support": fp_tree_min_support,
        },
    )

    from src.pattern_trie import PatternTrie

    chunk_stats_rows = filtered_candidates_df.groupBy("chunk_id").count().collect()
    non_empty_chunks = len(chunk_stats_rows)
    max_chunk_size = max((int(row["count"] or 0) for row in chunk_stats_rows), default=0)
    logger.info(
        "Chunk distribution: %d/%d non-empty buckets, max bucket size %d",
        non_empty_chunks,
        driver_chunk_bucket_count,
        max_chunk_size,
    )

    _trie_build_started = time.perf_counter()
    trie = PatternTrie()
    inserted_candidates = 0
    empty_ranked_vectors = 0
    total_ranked_weight = 0
    trie_build_mode = "sequential"
    shard_counts = {}
    shard_records = {} if mining_parallel_workers > 1 else None

    for row in (
        filtered_candidates_df.select(
            "fingerprint",
            "features_array",
            "complexity",
            "avg_duration_ms",
            "frequency",
        )
        .orderBy("chunk_id")
        .toLocalIterator()
    ):
        ranked_vector = reorder_feature_vector(list(row.features_array or []), feature_rank)
        if not ranked_vector:
            empty_ranked_vectors += 1
            continue
        weight = max(1, int(row.frequency or 1))
        inserted_candidates += 1
        total_ranked_weight += weight
        if shard_records is not None:
            record = RankedTrieRecord(
                feature_vector=tuple(ranked_vector),
                query_id=row.fingerprint,
                duration_ms=float(row.avg_duration_ms or 0.0),
                complexity=float(row.complexity or 1.0),
                weight=weight,
            )
            shard_records.setdefault(record.shard_key, []).append(record)
            shard_counts[record.shard_key] = shard_counts.get(record.shard_key, 0) + 1
        else:
            trie.insert(
                feature_vector=ranked_vector,
                query_id=row.fingerprint,
                duration_ms=float(row.avg_duration_ms or 0.0),
                complexity=float(row.complexity or 1.0),
                weight=weight,
            )

    parallel_trie_stats = None
    if shard_records:
        trie_build_mode = "parallel"
        trie, parallel_trie_stats = build_parallel_trie_from_shards(
            shard_records,
            max_workers=mining_parallel_workers,
        )

    logger.info(
        "Trie build complete: %d fingerprints inserted, %d skipped after rank filtering",
        inserted_candidates,
        empty_ranked_vectors,
    )
    _record_driver_stage(
        "trie_build",
        _trie_build_started,
        mode=trie_build_mode,
        configured_workers=mining_parallel_workers,
        workers_used=(parallel_trie_stats or {}).get("workers_used"),
        shard_count=len(shard_counts),
        max_shard_size=max(shard_counts.values(), default=0),
        inserted_candidates=inserted_candidates,
        total_weight=total_ranked_weight,
        empty_ranked_vectors=empty_ranked_vectors,
    )

    _top_patterns_started = time.perf_counter()
    trie.prune(min_support=fp_tree_min_support)
    summary = trie.summary()

    emit_step(
        "EXTRACTING_PATTERNS",
        "Extracting top patterns",
        f"Trie: {summary['total_nodes']} nodes, {summary['leaf_count']} leaves, max depth {summary['max_depth']}",
        metrics_for_previous_step={
            "non_empty_chunks": non_empty_chunks,
            "max_chunk_size": max_chunk_size,
            "driver_chunk_buckets": driver_chunk_bucket_count,
            "trie_fingerprints_inserted": inserted_candidates,
            "empty_ranked_vectors": empty_ranked_vectors,
        },
    )

    top_patterns = trie.top_patterns(k=top_patterns_limit, min_depth=3)

    member_fingerprint_ids = sorted({fid for p in top_patterns for fid in p.get("member_query_ids", []) if fid})
    _record_driver_stage(
        "top_patterns",
        _top_patterns_started,
        trie_nodes=summary.get("total_nodes"),
        trie_leaves=summary.get("leaf_count"),
        trie_max_depth=summary.get("max_depth"),
        trie_root_children=summary.get("root_children"),
        trie_member_query_id_refs=summary.get("member_query_id_refs"),
        top_patterns_count=len(top_patterns),
        member_fingerprint_ids=len(member_fingerprint_ids),
    )

    emit_step(
        "ENRICHING_PATTERNS",
        "Enriching top pattern members",
        f"Loading {len(member_fingerprint_ids)} member fingerprints in batches of {member_lookup_batch}",
        metrics_for_previous_step={
            "trie_nodes": summary.get("total_nodes"),
            "trie_leaves": summary.get("leaf_count"),
            "trie_max_depth": summary.get("max_depth"),
            "top_patterns_count": len(top_patterns),
        },
    )

    def build_entry_from_row(row):
        feature_strings = list(row.features_array or [])
        features = []
        for fs in feature_strings:
            ftype = fs.split(":")[0] if ":" in fs else "?"
            features.append(SPJGFeature(feature_type=ftype, canonical=fs))

        dummy_parsed = ParsedQuery(
            original_sql=row.example_sql or "",
            normalized_sql="",
            fingerprint=row.fingerprint,
            ast=None,
            parse_method="reconstructed",
            tables=list(row.tables_array or []),
        )
        profile = SPJGProfile(
            parsed_query=dummy_parsed,
            features=features,
            complexity_score=float(row.complexity or 0.0),
        )

        import json as _json_entry

        _de_raw = getattr(row, "derived_expressions_json", None) or "{}"
        try:
            _de = _json_entry.loads(_de_raw)
        except (TypeError, ValueError):
            _de = {}

        return {
            "profile": profile,
            "fingerprint": row.fingerprint,
            "frequency": int(row.frequency or 0),
            "effective_freq": float(row.effective_freq or 0.0),
            "distinct_users": int(row.distinct_users or 0),
            "user_diversity": float(row.user_diversity or 0.0),
            "users_set": [],
            "total_duration_ms": float(row.total_duration_ms or 0.0),
            "avg_duration_ms": float(row.avg_duration_ms or 0.0),
            "avg_execution_ms": float(row.avg_execution_ms or 0.0),
            "example_sql": row.example_sql or "",
            "source_object_status": getattr(row, "source_object_status", "") or "",
            "source_objects": list(getattr(row, "source_objects_array", None) or []),
            "metric_view_source_eligible": bool(getattr(row, "metric_view_source_eligible", False)),
            "is_suppressed": False,
            "derived_expressions": _de,
            "lineage_resolution_quality": float(getattr(row, "resolution_quality", None) or 0.0),
        }

    def ranked_member_examples(selected_features, member_entries):
        """Member queries ranked by fit to the pattern's consensus features (see src/example_selection.py)."""
        from src.example_selection import rank_member_examples

        candidates = [
            {
                "fingerprint": str(entry.get("fingerprint") or ""),
                "features": list(getattr(entry.get("profile"), "feature_vector", None) or []),
                "example_sql": entry.get("example_sql") or "",
                "resolution_quality": entry.get("lineage_resolution_quality") or 0.0,
                "entry": entry,
            }
            for entry in member_entries or []
        ]
        return rank_member_examples(selected_features or [], candidates)

    entries_by_fingerprint = {}
    enrichment_batches = list(batched(member_fingerprint_ids, member_lookup_batch))
    _enrichment_started = time.perf_counter()
    for batch_num, fingerprint_batch in enumerate(enrichment_batches, start=1):
        batch_df = filtered_candidates_df.where(F.col("fingerprint").isin(fingerprint_batch)).select(
            "fingerprint",
            "features_array",
            "tables_array",
            "source_objects_array",
            "source_object_status",
            "metric_view_source_eligible",
            "complexity",
            "frequency",
            "effective_freq",
            "distinct_users",
            "user_diversity",
            "total_duration_ms",
            "avg_duration_ms",
            "avg_execution_ms",
            "example_sql",
            "derived_expressions_json",
            "resolution_quality",
        )
        batch_loaded = 0
        for row in batch_df.toLocalIterator():
            entries_by_fingerprint[row.fingerprint] = build_entry_from_row(row)
            batch_loaded += 1
        logger.info(
            "Enrichment batch %d/%d loaded %d fingerprints",
            batch_num,
            len(enrichment_batches),
            batch_loaded,
        )
    _record_driver_stage(
        "pattern_enrichment",
        _enrichment_started,
        enrichment_batches=len(enrichment_batches),
        enriched_fingerprints=len(entries_by_fingerprint),
        member_lookup_batch=member_lookup_batch,
    )

    # Apply anti-bias at the extracted pattern level so persisted ranking reflects
    # both broad user adoption and frequency diminishing returns.
    _consensus_started = time.perf_counter()
    for p in top_patterns:
        member_entries = [
            entries_by_fingerprint[fid] for fid in p.get("member_query_ids", []) if fid in entries_by_fingerprint
        ]

        if not member_entries:
            p["distinct_users"] = 0
            p["effective_frequency"] = 0.0
            p["anti_bias_factor"] = 1.0
            p["full_features"] = sorted(set(p.get("path", [])))
            p["feature_support"] = {}
            continue

        total_raw_freq = float(sum(float(e.get("frequency", 0.0)) for e in member_entries))
        total_eff_freq = float(sum(float(e.get("effective_freq", 0.0)) for e in member_entries))
        eff_freq_factor = (total_eff_freq / max(total_raw_freq, 1.0)) if total_eff_freq > 0 else 1.0

        distinct_users = sum(int(e.get("distinct_users", 0)) for e in member_entries)
        diversity_factor = math.log2(distinct_users + 1) if distinct_users > 0 else 1.0

        anti_bias_factor = max(diversity_factor * eff_freq_factor, 0.1)
        p["distinct_users"] = distinct_users
        p["effective_frequency"] = total_eff_freq
        p["anti_bias_factor"] = anti_bias_factor
        p["compute_waste_sec"] = float(p.get("compute_waste_sec", 0.0)) * anti_bias_factor
        p["impact_score"] = float(p.get("impact_score", 0.0)) * anti_bias_factor

    top_patterns.sort(key=lambda x: float(x.get("impact_score", 0.0)), reverse=True)

    import hashlib as _hl

    def _stable_bootstrap_seed(*parts) -> int:
        raw = "::".join(str(part or "") for part in parts)
        return int(_hl.sha256(raw.encode()).hexdigest()[:16], 16)

    for p in top_patterns:
        p["pattern_id"] = _hl.sha256("|".join(sorted(p.get("path", []))).encode()).hexdigest()[:16]

        member_entries = [
            entries_by_fingerprint[fid] for fid in p.get("member_query_ids", []) if fid in entries_by_fingerprint
        ]

        _weighted_feature_vectors = []
        for e in member_entries:
            fv = e["profile"].feature_vector if hasattr(e.get("profile"), "feature_vector") else []
            _weighted_feature_vectors.append(
                (
                    fv,
                    support_weight(e.get("effective_freq"), e.get("frequency")),
                )
            )

        _feature_weights, _support_total = build_weighted_feature_support(_weighted_feature_vectors)
        _feature_stability = {}
        if feature_support_bootstrap_n > 0:
            for _adaptive_kind in feature_support_adaptive_types:
                _kind_vectors = [
                    (
                        [feature for feature in (features or []) if feature_type(feature) == _adaptive_kind],
                        weight,
                    )
                    for features, weight in _weighted_feature_vectors
                ]
                _feature_stability.update(
                    build_bootstrap_feature_stability(
                        _kind_vectors,
                        _adaptive_kind,
                        bootstrap_n=feature_support_bootstrap_n,
                        seed=_stable_bootstrap_seed(p["pattern_id"], _adaptive_kind),
                        adaptive_types=feature_support_adaptive_types,
                    )
                )
        _consensus = []
        from src.discovery_constants import CONSENSUS_FEATURE_KINDS

        for _feature_kind in CONSENSUS_FEATURE_KINDS:
            _weights_for_kind = {
                feat: weight for feat, weight in _feature_weights.items() if feature_type(feat) == _feature_kind
            }
            _consensus.extend(
                select_weighted_items(
                    _weights_for_kind,
                    _feature_kind,
                    _support_total,
                    stability_by_item=_feature_stability or None,
                    stability_weight=feature_support_stability_weight,
                    adaptive_types=feature_support_adaptive_types,
                )
            )

        _consensus = sorted(set(_consensus), key=feature_sort_key)
        _all_union = sorted(_feature_weights, key=feature_sort_key)
        p["full_features"] = _consensus if _consensus else sorted(set(p.get("path", [])))
        p["all_member_features"] = _all_union if _all_union else []
        p["feature_support"] = build_feature_support_payload(
            _feature_weights,
            _support_total,
            p["full_features"],
            stability_by_item=_feature_stability or None,
            stability_weight=feature_support_stability_weight,
            adaptive_types=feature_support_adaptive_types,
        )
        _source_statuses = sorted(
            {
                str(e.get("source_object_status") or "").strip()
                for e in member_entries
                if str(e.get("source_object_status") or "").strip()
            }
        )
        _source_objects = sorted(
            {
                str(src or "").strip()
                for e in member_entries
                for src in (e.get("source_objects") or [])
                if str(src or "").strip()
            }
        )
        _mv_source_safe = bool(_source_statuses) and all(status == BASE_TABLE_ONLY for status in _source_statuses)
        p["feature_support"]["source_safety"] = {
            "metric_view_source_eligible": all(bool(e.get("metric_view_source_eligible")) for e in member_entries),
            "materialized_view_source_eligible": _mv_source_safe,
            "source_object_statuses": _source_statuses,
            "source_objects": _source_objects[:100],
            "source_object_count": len(_source_objects),
        }

        from src.example_selection import alternative_example_sqls

        ranked_members = ranked_member_examples(p["full_features"], member_entries)
        p["alternative_example_sqls"] = alternative_example_sqls(ranked_members)
        representative = ranked_members[0]["entry"] if ranked_members else None
        if representative is not None:
            sql = str(representative.get("example_sql") or "").strip()
            if sql:
                p["example_sql"] = sql
            rep_de = representative.get("derived_expressions") or {}
            if rep_de:
                p["derived_expressions"] = rep_de
            p["lineage_resolution_quality"] = float(
                representative.get("lineage_resolution_quality") or p.get("lineage_resolution_quality") or 0.0
            )
        else:
            p.setdefault("derived_expressions", {})
            p.setdefault("lineage_resolution_quality", 0.0)
    _record_driver_stage(
        "pattern_consensus",
        _consensus_started,
        top_patterns_count=len(top_patterns),
        enriched_patterns=sum(1 for p in top_patterns if p.get("full_features")),
    )

    merge_input_patterns = [p for p in top_patterns if p.get("pattern_id") not in suppressed_pattern_ids]

    # NOTE: lineage enrichment (derived_expressions, resolution_quality) is computed
    # in the parse UDF and propagated via entries_by_fingerprint; no re-parse is needed.

    # ---- STEP: Cross-pattern merge ----
    emit_step(
        "MERGING_PATTERNS",
        "Merging cross-patterns",
        f"Grouping {len(merge_input_patterns)} unsolved patterns by semantic surface",
        metrics_for_previous_step={
            "member_fingerprints_targeted": len(member_fingerprint_ids),
            "member_lookup_batch": member_lookup_batch,
        },
    )

    from src.pattern_merger import is_covered_by, merge_patterns

    _merge_started = time.perf_counter()
    merged_groups = merge_patterns(
        merge_input_patterns,
        catalog_columns=_schema_fqn_map or None,
        catalog_column_types=_schema_fqn_types or None,
        catalog_table_types=_schema_fqn_table_types or None,
        allowed_catalog=_default_catalog or None,
        allowed_schema=_default_schema or None,
        feature_support_bootstrap_n=feature_support_bootstrap_n,
        feature_support_stability_weight=feature_support_stability_weight,
        feature_support_adaptive_types=feature_support_adaptive_types,
    )
    _record_driver_stage(
        "merge_patterns",
        _merge_started,
        merge_input_patterns=len(merge_input_patterns),
        merged_groups=len(merged_groups),
    )

    # ---- STEP: Coverage suppression at group level ----
    suppressed_groups = 0
    downranked_groups = 0
    for mg in merged_groups:
        mg.setdefault("group_state", "ACTIVE")
        mg.setdefault("covered_by_mv_status_id", None)
        mg.setdefault("suppression_reason", None)
        if mg["group_state"] == "INVALID":
            continue

        for cov in finalized_coverage:
            if is_covered_by(
                mg["source_tables"],
                mg["dimensions"],
                mg["measures"],
                cov["source_tables"],
                cov["dimensions"],
                cov["measures"],
                mg.get("join_features"),
                cov.get("join_features"),
            ):
                # A partially validated view covers only its proven fields (its coverage snapshot), so it passes the gate.
                if cov.get("validation_status") in ("VALIDATED", "PARTIALLY_VALIDATED"):
                    mg["group_state"] = "COVERED"
                    mg["covered_by_mv_status_id"] = cov["mv_status_id"]
                    mg["suppression_reason"] = f"subset of finalized MV #{cov['mv_status_id']} with validated rewrite"
                    suppressed_groups += 1
                else:
                    mg["group_state"] = "ACTIVE"
                    mg["suppression_reason"] = (
                        f"semantic subset of finalized MV #{cov['mv_status_id']} but validation not passed"
                    )
                    mg["total_impact"] = float(mg.get("total_impact", 0.0)) * 0.5
                    mg["total_compute_waste"] = float(mg.get("total_compute_waste", 0.0)) * 0.5
                    downranked_groups += 1
                break

    if suppressed_groups or downranked_groups:
        logger.info(
            "Coverage suppression: %d/%d groups COVERED, %d downranked pending rewrite proof",
            suppressed_groups,
            len(merged_groups),
            downranked_groups,
        )

    merged_groups.sort(key=lambda x: float(x.get("total_impact", 0.0)), reverse=True)

    # ---- STEP: Group names (deterministic; the app names groups in the background) ----
    # Discovery never calls an LLM. A group keeps its stored name unless that name is a fallback
    # (naming_source 'fallback'). Every other group gets the deterministic name from
    # app/src/group_naming.py and is marked 'fallback', so GET /metric-views in the app names it.
    _naming_reused = 0
    _naming_fallback = 0
    _naming_started = time.perf_counter()
    try:
        existing_names = {}
        try:
            name_rows = lb_fetch(
                f"SELECT group_id, display_name, description, naming_source "
                f"FROM {S}.metric_view_candidates "
                f"WHERE display_name IS NOT NULL AND display_name != ''"
            )
            existing_names = {r["group_id"]: r for r in name_rows if r.get("group_id")}
        except Exception as name_fetch_err:  # noqa: BLE001 - without stored names the run names the groups again
            logger.warning("Could not fetch existing group names: %s", name_fetch_err)

        emit_step(
            "NAMING_GROUPS",
            "Assigning group names",
            f"{len(merged_groups)} groups: stored names kept where already named, fallback names elsewhere",
            metrics_for_previous_step={
                "merged_groups": len(merged_groups),
                "patterns_in_merge": len(merge_input_patterns),
                "suppressed_groups": suppressed_groups,
                "downranked_groups": downranked_groups,
            },
        )
        for mg in merged_groups:
            cached = existing_names.get(mg["group_id"])
            if cached and not needs_naming(cached):
                mg["display_name"] = cached["display_name"]
                if cached.get("description"):
                    mg["description"] = cached["description"]
                mg["naming_source"] = NAMING_SOURCE_LLM
                _naming_reused += 1
            else:
                mg["display_name"], mg["description"] = fallback_group_names(mg)
                mg["naming_source"] = NAMING_SOURCE_FALLBACK
                _naming_fallback += 1

        complete_step(
            f"{_naming_fallback} groups with fallback names (named by the app), {_naming_reused} kept stored names",
            metrics={
                "naming_fallback": _naming_fallback,
                "naming_reused": _naming_reused,
            },
        )
    except Exception as naming_err:  # noqa: BLE001 - the merge-time names are kept
        logger.warning("Group naming step failed, using merge-time names: %s", naming_err)

    logger.info(
        "Group naming: %d fallback (app names them), %d kept",
        _naming_fallback,
        _naming_reused,
    )
    _record_driver_stage(
        "group_naming",
        _naming_started,
        naming_fallback=_naming_fallback,
        naming_reused=_naming_reused,
        merged_groups=len(merged_groups),
    )

    # ---- STEP: Save results with lifecycle ----
    seen_pattern_ids = set()
    active_count = sum(1 for mg in merged_groups if mg["group_state"] == "ACTIVE")
    emit_step(
        "SAVING_RESULTS",
        "Saving to Lakebase & Delta",
        f"Persisting {len(top_patterns)} patterns + {len(merged_groups)} groups ({active_count} active, {suppressed_groups} covered, {downranked_groups} downranked)",
        metrics_for_previous_step={
            "merged_groups": len(merged_groups),
            "active_groups": active_count,
            "top_patterns": len(top_patterns),
            "naming_fallback": _naming_fallback,
            "naming_reused": _naming_reused,
        },
    )

    # ---- Consumption profile per mined pattern (app/src/consumption_profile.py) ----
    # One profile per member fingerprint is built on the executors; only those rows come back to the
    # driver, which rolls them up per pattern and per group. Pure logic lives in app/src/.
    from pyspark.sql.window import Window

    from src.consumption_profile import build_consumption_profile, rollup_consumption_profiles

    _profile_window_days = float(
        max(1, (datetime.fromisoformat(end_time_str[:10]) - datetime.fromisoformat(start_time_str[:10])).days + 1)
    )
    _profile_event_cap = 2000
    _profile_schema = StructType(
        [
            StructField("fingerprint", StringType(), True),
            StructField("profile_json", StringType(), True),
        ]
    )

    def _profile_one_fingerprint(key, pdf):
        import pandas as _pd

        profile = build_consumption_profile(
            pdf.to_dict("records"),
            window_days=_profile_window_days,
            consumer_key=_consumer_hash_key,
        )
        return _pd.DataFrame([{"fingerprint": key[0], "profile_json": json.dumps(profile, default=str)}])

    _recent_first = Window.partitionBy("fingerprint").orderBy(F.col("end_time").desc())
    fingerprint_profile_rows = (
        parsed_df_all.where(F.col("fingerprint").isin(list(member_fingerprint_ids)))
        .select("fingerprint", "end_time", "executed_by", "query_source")
        .withColumn("_rn", F.row_number().over(_recent_first))
        .where(F.col("_rn") <= _profile_event_cap)
        .drop("_rn")
        .groupBy("fingerprint")
        .applyInPandas(_profile_one_fingerprint, schema=_profile_schema)
        .collect()
    )
    fingerprint_profiles = {r["fingerprint"]: json.loads(r["profile_json"]) for r in fingerprint_profile_rows}
    pattern_profiles = {}
    for p in top_patterns:
        _pid = p.get("pattern_id") or _hl.sha256("|".join(sorted(p.get("path", []))).encode()).hexdigest()[:16]
        _members = [fingerprint_profiles[f] for f in p.get("member_query_ids", []) if f in fingerprint_profiles]
        if _members:
            pattern_profiles[_pid] = rollup_consumption_profiles(_members, _profile_window_days)

    from src.source_object_metadata import drop_system_source_groups

    _include_system = _runtime_str("include_system_sources", "DISCOVERY_INCLUDE_SYSTEM_SOURCES", "false")
    merged_groups = drop_system_source_groups(merged_groups, _include_system.strip().lower() in ("1", "true", "yes"))
    # ---- Join key attributions (mining time), computed before the candidate write lock ----
    # Alias-level attribution of every join key (app/src/join_key_attribution.py). Per-predicate rows go to a
    # Delta staging table; a per-group rollup is stored in metric_view_candidates.join_attributions so
    # the generator can use it. Ambiguous/unresolved keys are never guessed: the generator refuses them.
    from src.join_key_attribution import attribute_join_keys, rollup_join_attributions

    _attr_table = f"{_staging_catalog}.{_staging_schema}.discovery_join_attributions"
    _attr_cols = [
        "run_id",
        "sql_hash",
        "group_id",
        "join_ordinal",
        "join_type",
        "left_table",
        "left_alias",
        "left_column",
        "right_table",
        "right_alias",
        "right_column",
        "resolution",
        "occurrences",
    ]
    _attr_tuples = []
    _group_join_attributions = {}
    _group_consumption_profiles = {}
    # The column is created by the app's schema bootstrap (owner identity). The job identity only writes it.
    for mg in merged_groups:
        per_query = []
        for _sql in (mg.get("example_sqls") or [])[:20]:
            if str(_sql or "").strip():
                per_query.extend(attribute_join_keys(_sql, _schema_fqn_map or {}))
        # Only joins between the group's own tables. A row naming a table outside the group is not part of it;
        # unattributed rows (ambiguous keys) stay, so the generator still refuses them.
        _group_tables = set(mg.get("source_tables") or [])
        per_query = [
            r for r in per_query if all(t in _group_tables for t in (r.get("left_table"), r.get("right_table")) if t)
        ]
        _group_join_attributions[mg["group_id"]] = rollup_join_attributions(per_query)
        _group_profiles = [
            pattern_profiles[pid] for pid in (mg.get("member_pattern_ids") or []) if pid in pattern_profiles
        ]
        if _group_profiles:
            _group_consumption_profiles[mg["group_id"]] = rollup_consumption_profiles(
                _group_profiles, _profile_window_days
            )
        for row in per_query:
            _attr_tuples.append(
                (
                    run_id,
                    row["sql_hash"],
                    mg["group_id"],
                    int(row["join_ordinal"]),
                    row["join_type"],
                    row["left_table"],
                    row["left_alias"],
                    row["left_column"],
                    row["right_table"],
                    row["right_alias"],
                    row["right_column"],
                    row["resolution"],
                    1,
                )
            )
    # ---- Candidate writes and lifecycle: one pipeline at a time (src/pipeline_lifecycle.py WRITE_LOCK) ----
    from src import pipeline_lifecycle as lifecycle

    _acquire_write_lock()
    if not lb_fetch(f"SELECT 1 FROM {S}.discovery_pipelines WHERE id = %s", (discovery_pipeline_id,)):
        raise ValueError(f"discovery pipeline {discovery_pipeline_id} was deleted during this run")
    _pattern_memberships = []
    for p in top_patterns:
        stable_id = p.get("pattern_id") or _hl.sha256("|".join(sorted(p.get("path", []))).encode()).hexdigest()[:16]
        seen_pattern_ids.add(stable_id)
        _pattern_memberships.append(
            (
                discovery_pipeline_id,
                lifecycle.PATTERN,
                stable_id,
                run_id,
                float(p.get("impact_score", 0) or 0),
                float(p.get("frequency", 0) or 0),
            )
        )

        cand_state = "ACTIVE"
        cov_mv = suppressed_pattern_map.get(stable_id)
        sup_reason = None
        if stable_id in suppressed_pattern_ids:
            cand_state = "COVERED"
            sup_reason = "exact linked_pattern_id match"
        lb_exec(
            f"INSERT INTO {S}.mv_candidates "
            "(pattern_id, feature_path, frequency, avg_duration_sec, compute_waste_sec, "
            "impact_score, complexity, example_sql, distinct_users, first_seen_run_id, "
            "last_seen_run_id, full_features, all_member_features, feature_support, candidate_state, last_seen_at, missed_run_count, "
            "covered_by_mv_status_id, suppression_reason, alternative_example_sqls) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, NOW(), 0, %s, %s, %s::jsonb) "
            "ON CONFLICT (pattern_id) DO UPDATE SET "
            "prev_impact_score = automated_uc_metric_views.mv_candidates.impact_score, "
            "frequency = EXCLUDED.frequency, "
            "avg_duration_sec = EXCLUDED.avg_duration_sec, "
            "compute_waste_sec = EXCLUDED.compute_waste_sec, "
            "impact_score = EXCLUDED.impact_score, "
            "complexity = EXCLUDED.complexity, "
            "example_sql = EXCLUDED.example_sql, "
            "distinct_users = EXCLUDED.distinct_users, "
            "last_seen_run_id = EXCLUDED.last_seen_run_id, "
            "full_features = EXCLUDED.full_features, "
            "all_member_features = EXCLUDED.all_member_features, "
            "feature_support = EXCLUDED.feature_support, "
            "candidate_state = EXCLUDED.candidate_state, "
            "last_seen_at = NOW(), "
            "missed_run_count = 0, "
            "stale_since = NULL, "
            "covered_by_mv_status_id = EXCLUDED.covered_by_mv_status_id, "
            "suppression_reason = EXCLUDED.suppression_reason, "
            "alternative_example_sqls = EXCLUDED.alternative_example_sqls",
            (
                stable_id,
                json.dumps(p.get("path", [])),
                p.get("frequency", 0),
                p.get("avg_duration_sec", 0),
                p.get("compute_waste_sec", 0),
                p.get("impact_score", 0),
                p.get("avg_complexity", p.get("complexity", 0)),
                p.get("example_sql", ""),
                p.get("distinct_users", 0),
                run_id,
                run_id,
                json.dumps(p.get("full_features", [])),
                json.dumps(p.get("all_member_features", [])),
                json.dumps(p.get("feature_support") or {}),
                cand_state,
                cov_mv,
                sup_reason,
                json.dumps(p.get("alternative_example_sqls") or []),
            ),
        )
        if stable_id in pattern_profiles:
            lb_exec(
                f"UPDATE {S}.mv_candidates SET consumption_profile = %s::jsonb WHERE pattern_id = %s",
                (json.dumps(pattern_profiles[stable_id], default=str), stable_id),
            )

    lb_exec_values(
        lifecycle.UPSERT_MEMBERSHIPS,
        lifecycle.unique_memberships(_pattern_memberships),
        template=lifecycle.MEMBERSHIP_TEMPLATE,
    )

    seen_group_ids = set()
    for mg in merged_groups:
        seen_group_ids.add(mg["group_id"])
        lb_exec(
            f"INSERT INTO {S}.metric_view_candidates "
            "(run_id, group_id, group_signature, source_tables, join_features, dimensions, measures, "
            "member_pattern_ids, num_patterns_merged, total_frequency, total_impact, "
            "total_compute_waste, example_sql, display_name, description, naming_source, composed_components, "
            "predicates, windows, window_measures, derived_expressions, dimension_support, measure_support, lineage_resolution_quality, "
            "group_state, last_seen_at, missed_run_count, covered_by_mv_status_id, suppression_reason) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s, "
            "%s, NOW(), 0, %s, %s) "
            "ON CONFLICT (group_id) DO UPDATE SET "
            "run_id = EXCLUDED.run_id, "
            "group_signature = EXCLUDED.group_signature, "
            "source_tables = EXCLUDED.source_tables, "
            "join_features = EXCLUDED.join_features, "
            "dimensions = EXCLUDED.dimensions, "
            "measures = EXCLUDED.measures, "
            "member_pattern_ids = EXCLUDED.member_pattern_ids, "
            "num_patterns_merged = EXCLUDED.num_patterns_merged, "
            "total_frequency = EXCLUDED.total_frequency, "
            "total_impact = EXCLUDED.total_impact, "
            "total_compute_waste = EXCLUDED.total_compute_waste, "
            "example_sql = EXCLUDED.example_sql, "
            "display_name = CASE WHEN (metric_view_candidates.naming_source IS DISTINCT FROM 'fallback' AND COALESCE(metric_view_candidates.display_name, '') <> '') THEN metric_view_candidates.display_name ELSE EXCLUDED.display_name END, "
            "description = CASE WHEN (metric_view_candidates.naming_source IS DISTINCT FROM 'fallback' AND COALESCE(metric_view_candidates.display_name, '') <> '') THEN COALESCE(NULLIF(metric_view_candidates.description, ''), EXCLUDED.description) ELSE EXCLUDED.description END, "
            "naming_source = CASE WHEN (metric_view_candidates.naming_source IS DISTINCT FROM 'fallback' AND COALESCE(metric_view_candidates.display_name, '') <> '') THEN 'llm' ELSE EXCLUDED.naming_source END, "
            "composed_components = EXCLUDED.composed_components, "
            "predicates = EXCLUDED.predicates, "
            "windows = EXCLUDED.windows, "
            "window_measures = EXCLUDED.window_measures, "
            "derived_expressions = EXCLUDED.derived_expressions, "
            "dimension_support = EXCLUDED.dimension_support, "
            "measure_support = EXCLUDED.measure_support, "
            "lineage_resolution_quality = EXCLUDED.lineage_resolution_quality, "
            "status = 'SUGGESTED', "
            "metric_view_yaml = NULL, "
            "group_state = EXCLUDED.group_state, "
            "last_seen_at = NOW(), "
            "missed_run_count = 0, "
            "stale_since = NULL, "
            "covered_by_mv_status_id = EXCLUDED.covered_by_mv_status_id, "
            "suppression_reason = EXCLUDED.suppression_reason",
            (
                run_id,
                mg["group_id"],
                mg.get("group_signature", ""),
                json.dumps(mg["source_tables"]),
                json.dumps(mg["join_features"]),
                json.dumps(mg["dimensions"]),
                json.dumps(mg["measures"]),
                json.dumps(mg["member_pattern_ids"]),
                mg["num_patterns_merged"],
                mg["total_frequency"],
                mg["total_impact"],
                mg["total_compute_waste"],
                mg["example_sqls"][0] if mg["example_sqls"] else "",
                mg.get("display_name", ""),
                mg.get("description", ""),
                mg.get("naming_source") or NAMING_SOURCE_FALLBACK,
                json.dumps(mg.get("composed_components") or {}),
                json.dumps(mg.get("predicates", [])),
                json.dumps(mg.get("windows", [])),
                json.dumps(mg.get("window_measures", [])),
                json.dumps(mg.get("derived_expressions") or {}),
                json.dumps(mg.get("dimension_support") or {}),
                json.dumps(mg.get("measure_support") or {}),
                float(mg.get("lineage_resolution_quality", 0.0)),
                mg["group_state"],
                mg["covered_by_mv_status_id"],
                mg["suppression_reason"],
            ),
        )

    for _gid, _attributions in _group_join_attributions.items():
        lb_exec(
            f"UPDATE {S}.metric_view_candidates SET join_attributions = %s::jsonb WHERE group_id = %s",
            (json.dumps(_attributions, default=str), _gid),
        )
    for _gid, _profile in _group_consumption_profiles.items():
        lb_exec(
            f"UPDATE {S}.metric_view_candidates SET consumption_profile = %s::jsonb WHERE group_id = %s",
            (json.dumps(_profile, default=str), _gid),
        )
    lb_exec_values(
        lifecycle.UPSERT_MEMBERSHIPS,
        lifecycle.unique_memberships(
            [
                (
                    discovery_pipeline_id,
                    lifecycle.GROUP,
                    mg["group_id"],
                    run_id,
                    float(mg.get("total_impact", 0) or 0),
                    float(mg.get("total_frequency", 0) or 0),
                )
                for mg in merged_groups
            ]
        ),
        template=lifecycle.MEMBERSHIP_TEMPLATE,
    )

    # ---- STEP: Lifecycle of this pipeline's unseen candidates ----
    # Only this pipeline's memberships age; the global state is then the best state across pipelines.
    if _write_lock_alive():
        try:
            lb_exec(lifecycle.SWEEP_MEMBERSHIPS, (discovery_pipeline_id, run_id))
            for _kind in (lifecycle.PATTERN, lifecycle.GROUP):
                lb_exec(lifecycle.recompute_sql(_kind), (discovery_pipeline_id,))
            logger.info("Lifecycle: stale/archive sweep completed for pipeline %s", discovery_pipeline_id)
        except Exception as e:  # noqa: BLE001 - states are left for the next run; the warning is in the run log
            logger.warning("Lifecycle sweep failed: %s", e)
    else:
        logger.warning("Lifecycle sweep skipped: the candidate write lock was lost")
    _release_write_lock()

    # Per-predicate join attribution rows (Delta staging), after the lock: Spark work never holds it.
    if _attr_tuples:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {_attr_table} ("
            "run_id STRING, sql_hash STRING, group_id STRING, join_ordinal INT, join_type STRING, "
            "left_table STRING, left_alias STRING, left_column STRING, right_table STRING, "
            "right_alias STRING, right_column STRING, resolution STRING, occurrences INT, "
            "created_at TIMESTAMP) USING DELTA"
        )
        _attr_df = spark.createDataFrame(
            _attr_tuples,
            schema=(
                "run_id STRING, sql_hash STRING, group_id STRING, join_ordinal INT, join_type STRING, "
                "left_table STRING, left_alias STRING, left_column STRING, right_table STRING, "
                "right_alias STRING, right_column STRING, resolution STRING, occurrences INT"
            ),
        )
        _attr_df.withColumn("created_at", F.current_timestamp()).select(*_attr_cols, "created_at").write.mode(
            "append"
        ).saveAsTable(_attr_table)
        logger.info("join attributions staged: %s rows -> %s", len(_attr_tuples), _attr_table)

    # Finalized MV usage state (ACTIVE, AT_RISK_UNUSED, UNUSED, REGRESSED, ...) is written by the
    # adoption job from real metric view reads. It runs at the end of this notebook when configured.

    # ---- STEP: Materialization cost sync from system.billing.usage (optional) ----
    from src.adoption import parse_pipeline_id, validated_fqn

    _cost_step_opened = False
    _cost_sync_branch_ran = False
    try:
        # Once per Default run: the view costs do not depend on which pipeline ran.
        finalized_for_cost = (
            lb_fetch(f"SELECT id, mv_name FROM {S}.mv_status WHERE status = 'FINALIZED' AND mv_name IS NOT NULL")
            if discovery_pipeline_is_default
            else []
        )
        if finalized_for_cost:
            _cost_sync_branch_ran = True
            emit_step(
                "COST_SYNC",
                "Syncing materialization costs",
                f"Checking billing for {len(finalized_for_cost)} finalized MVs",
            )
            _cost_step_opened = True
            cost_synced = 0

            def _fetch_billing_for_mv(fmv):
                """Billing rows for one MV's materialization pipeline. Returns (fmv, cost_rows) or (fmv, None)."""
                mv_name = fmv.get("mv_name", "")
                mv_status_id = fmv.get("id")
                if not mv_name or not mv_status_id:
                    return fmv, None
                try:
                    validated_fqn(mv_name)
                except ValueError:
                    logger.warning("Skipping cost sync for invalid mv_name: %s", mv_name)
                    return fmv, None
                try:
                    pipeline_id = parse_pipeline_id(
                        [tuple(r) for r in spark.sql(f"DESCRIBE EXTENDED {mv_name}").collect()]
                    )
                    if not pipeline_id:
                        return fmv, None
                    rows = spark.sql(f"""
                        SELECT
                            DATE(u.usage_date) as snapshot_date,
                            COUNT(*) as refresh_count,
                            SUM(u.usage_quantity) as total_dbus,
                            SUM(u.usage_quantity * COALESCE(p.pricing.default, 0)) as total_cost_usd,
                            AVG(u.usage_quantity) as avg_dbu_per_refresh,
                            u.sku_name as compute_type
                        FROM system.billing.usage u
                        LEFT JOIN system.billing.list_prices p
                            ON u.sku_name = p.sku_name
                            AND p.price_start_time <= u.usage_date
                            AND (p.price_end_time IS NULL OR p.price_end_time > u.usage_date)
                        WHERE u.usage_metadata.dlt_pipeline_id = '{pipeline_id}'
                        AND u.usage_date >= DATE_SUB(CURRENT_DATE(), 30)
                        GROUP BY DATE(u.usage_date), u.sku_name
                    """).collect()
                    return fmv, rows
                except Exception as cost_err:  # noqa: BLE001 - one view's cost sync failure must not stop the others
                    logger.debug("Cost sync skipped for %s: %s", mv_name, cost_err)
                    return fmv, None

            # Fetch billing data in parallel (4 workers)
            billing_results = []
            with ThreadPoolExecutor(max_workers=4) as _cost_pool:
                _cost_futures = {_cost_pool.submit(_fetch_billing_for_mv, fmv): fmv for fmv in finalized_for_cost}
                for fut in _as_completed(_cost_futures):
                    billing_results.append(fut.result())

            # Write results sequentially (Lakebase writes are not thread-safe)
            for fmv, cost_rows in billing_results:
                if not cost_rows:
                    continue
                mv_name = fmv.get("mv_name", "")
                mv_status_id = fmv.get("id")
                for row in cost_rows:
                    lb_exec(
                        f"INSERT INTO {S}.mv_cost_snapshots "
                        f"(mv_status_id, mv_name, snapshot_date, refresh_count, total_dbus, "
                        f"total_cost_usd, avg_refresh_duration_sec, compute_type) "
                        f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                        f"ON CONFLICT (mv_status_id, snapshot_date, compute_type) "
                        f"DO UPDATE SET refresh_count = EXCLUDED.refresh_count, "
                        f"total_dbus = EXCLUDED.total_dbus, total_cost_usd = EXCLUDED.total_cost_usd",
                        (
                            mv_status_id,
                            mv_name,
                            str(row["snapshot_date"]),
                            int(row["refresh_count"] or 0),
                            float(row["total_dbus"] or 0),
                            float(row["total_cost_usd"] or 0),
                            float(row["avg_dbu_per_refresh"] or 0),
                            str(row["compute_type"] or "UNKNOWN"),
                        ),
                    )
                cost_synced += 1
            complete_step(f"Cost synced for {cost_synced}/{len(finalized_for_cost)} MVs")
            _cost_step_opened = False
            logger.info("Cost sync: %d/%d MVs had billing data", cost_synced, len(finalized_for_cost))
    except Exception as e:  # noqa: BLE001 - cost sync is optional enrichment
        logger.warning("Cost sync step failed: %s", e)
    finally:
        if _cost_step_opened:
            try:
                complete_step("Cost sync completed with errors")
            except Exception:  # noqa: BLE001 - closing the step record is best effort
                pass

    # ---- Write COMPLETED status after all steps (including optional enrichment) ----
    elapsed = round(time.time() - t0, 1)
    trie_dict = trie.to_json() if hasattr(trie, "to_json") else {}

    # Terminal COMPLETE step: after cost sync there is no RUNNING row until we insert one (emit_step always
    # inserts RUNNING). Without this, complete_step would no-op. When cost sync was skipped, this closes
    # SAVING_RESULTS and records optional metrics for that phase.
    _complete_prev_metrics = None
    if not _cost_sync_branch_ran:
        _complete_prev_metrics = {
            "patterns_persisted": len(top_patterns),
            "groups_persisted": len(merged_groups),
        }
    emit_step(
        "COMPLETE",
        "Discovery finished",
        f"Summary: {len(top_patterns)} patterns, {len(merged_groups)} groups",
        metrics_for_previous_step=_complete_prev_metrics,
    )
    complete_step(
        f"Done! {active_count} active + {suppressed_groups} covered + {downranked_groups} downranked groups "
        f"from {len(top_patterns)} patterns ({query_count} queries) in {elapsed}s"
    )

    stats = {
        "total_queries": query_count,
        "unique_patterns": filtered_count,
        "patterns_after_filter": filtered_count,
        "frequent_features": len(feature_rank),
        "trie_nodes": summary["total_nodes"],
        "top_patterns_count": len(top_patterns),
        "metric_view_groups": len(merged_groups),
        "active_groups": active_count,
        "covered_groups": suppressed_groups,
        "downranked_groups": downranked_groups,
        "sqlglot_patterns": sqlglot_count,
        "regex_patterns": regex_count,
        "error_patterns": error_count,
        "truncated_sql_patterns": truncated_sql_count,
        "driver_chunk_buckets": driver_chunk_bucket_count,
        "mining_parallel_workers": mining_parallel_workers,
        "member_lookup_batch": member_lookup_batch,
        "top_patterns_limit": top_patterns_limit,
        "materialized_filtered_candidates_table": staging_filtered_fqn,
        "schema_cache_tables": schema_cache_table_count,
        "unsupported_union_queries": unsupported_metric_view_query_count,
        "elapsed_seconds": elapsed,
        "driver_stage_metrics": _driver_stage_metrics,
        "step_timings": fetch_step_timings_for_run(),
        "pipeline_id": discovery_pipeline_id,
        "write_lock": dict(_write_lock_timings),
    }

    lb_exec(
        f"UPDATE {S}.pipeline_runs SET "
        "completed_at=NOW(), status='COMPLETED', "
        "queries_analyzed=%s, patterns_found=%s, "
        "trie_nodes=%s, elapsed_sec=%s, trie_json=%s, stats=%s "
        "WHERE run_id=%s",
        (
            query_count,
            len(top_patterns),
            summary.get("total_nodes", 0),
            elapsed,
            json.dumps(trie_dict),
            json.dumps(stats),
            run_id,
        ),
    )

    lb_exec(
        f"INSERT INTO {S}.activity_log (event_type, entity_type, message, user_email) "
        "VALUES ('PIPELINE_COMPLETED', 'pipeline', %s, 'job') "
        "ON CONFLICT DO NOTHING",
        (
            f"Discovery: {active_count} active + {suppressed_groups} covered + {downranked_groups} downranked groups from {len(top_patterns)} patterns ({query_count} queries) in {elapsed}s",
        ),
    )

    # ---- Hand-off: adoption job (separate job, app/src/adoption.py) when configured ----
    # The app passes adoption_job_id from ADOPTION_JOB_ID. The adoption job excludes this job by id
    # (discovery_job_id) and the app's service principal by name. This job's identity is passed only when it is a
    # service principal, so a human deployer's reads still count.
    # The Default pipeline's runs hand off; the adoption job also runs on its own schedule.
    _adoption_job_id = (_widget("adoption_job_id") or "").strip()
    if _adoption_job_id.isdigit() and discovery_pipeline_is_default:
        try:
            _discovery_identity = str(spark.sql("SELECT current_user()").first()[0] or "").strip()
            _excluded = ",".join(
                p
                for p in [
                    (_widget("app_principal_id") or "").strip(),
                    _discovery_identity if is_service_principal_identity(_discovery_identity) else "",
                ]
                if p
            )
            _self_job_id = (_widget("self_job_id") or "").strip()
            _job_ids = {"discovery_job_id": _self_job_id} if _self_job_id.isdigit() else {}
            WorkspaceClient().jobs.run_now(
                job_id=int(_adoption_job_id),
                notebook_params={
                    "run_tag": run_id,
                    "triggered_by": "discovery",
                    "lakebase_endpoint": lakebase_endpoint,
                    "lakebase_database": lakebase_database,
                    "window_days": "30",
                    "excluded_principals": _excluded,
                    **_job_ids,
                },
            )
            logger.info("Triggered adoption job %s after discovery run %s", _adoption_job_id, run_id)
        except Exception as adoption_err:  # noqa: BLE001 - the adoption job also runs on its own schedule
            logger.warning("Could not trigger adoption job %s: %s", _adoption_job_id, adoption_err)

    cleanup_temp_artifacts()
    retain_staging_runs()
    logger.info(
        "Pipeline run %s completed: %d active + %d covered + %d downranked groups from %d patterns (%d queries) in %.1fs",
        run_id,
        active_count,
        suppressed_groups,
        downranked_groups,
        len(top_patterns),
        query_count,
        elapsed,
    )
    raise _NotebookExitRequested(
        {
            "status": "completed",
            "queries": query_count,
            "patterns": len(top_patterns),
            "metric_view_groups": len(merged_groups),
            "active_groups": active_count,
            "covered_groups": suppressed_groups,
            "downranked_groups": downranked_groups,
            "elapsed_sec": elapsed,
        }
    )

except _NotebookExitRequested as exit_req:
    dbutils.notebook.exit(exit_req.payload)
except Exception as e:
    # Lakebase rows are read by the app, so they get a generic reason plus an error_id. The full
    # traceback goes to this job's log under the same id (warehouse text can echo literal values).
    try:
        from src.failure_reasons import failure_reason

        _stored_reason = failure_reason("pipeline failed", e, context=f"discovery run {run_id}")
    except Exception:  # noqa: BLE001 - the failure handler must not fail
        _stored_reason = "pipeline failed (error_id unavailable)"
    logger.error("Pipeline run %s failed: %s", run_id, _stored_reason, exc_info=e)
    try:
        fail_step(_stored_reason)
        lb_exec(
            f"UPDATE {S}.pipeline_runs SET completed_at=NOW(), status='FAILED', stats=%s WHERE run_id=%s",
            (json.dumps({"error": _stored_reason}), run_id),
        )
        cleanup_temp_artifacts()
    except Exception:
        logger.exception("Failed to write error to Lakebase")
    raise
finally:
    # Cached snapshots are released on every path (success, empty run, failure). Delta-mode frames are no-ops.
    release_materialized_frames()
    # A failure inside the candidate writes leaves the lock taken; release it on every path.
    _release_write_lock()
