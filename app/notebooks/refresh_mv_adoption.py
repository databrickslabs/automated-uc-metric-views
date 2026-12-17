# Databricks notebook source
# MAGIC %md
# MAGIC # Automated UC Metric Views - Adoption refresh
# MAGIC Daily job (also run at the end of discovery). Reads what consumers actually did with each
# MAGIC finalized metric view (system.access.table_lineage joined to system.query.history), writes
# MAGIC the daily rollups to `mv_usage_daily`, and the latest snapshot (usage, migration,
# MAGIC materialization health, schedule recommendation) to `mv_status.adoption_summary`. The top legacy statements
# MAGIC are checked against their rewrites (same equivalence test as Validate); results are cached in `mv_snippet_verifications`.
# MAGIC Finalize sets `mv_status.usage_state` to NEW; from then on this job owns every later transition. Logic
# MAGIC lives in `app/src/adoption.py`.
# MAGIC
# MAGIC Privileges for the job identity (docs/INSTALL.md, step 5): USE CATALOG on system, USE SCHEMA on
# MAGIC system.access and system.query, SELECT on system.access.table_lineage and system.query.history;
# MAGIC USE CATALOG, USE SCHEMA and SELECT on each source schema, and BROWSE on each source catalog
# MAGIC (scripts/grant_identities.py --source-schema, for re-validation and metadata reads); USE SCHEMA and SELECT on the output schema (prod target), which cover DESCRIBE and
# MAGIC EXPLAIN on the metric views. Lakebase: CONNECT, USAGE, SELECT, INSERT and UPDATE on the state tables.
# MAGIC
# MAGIC Consumer exclusion rule: statements that the job with id `self_job_id` (this job) or `discovery_job_id` (the
# MAGIC discovery job) issued are dropped by `query_source.job_info.job_id`. The app's service principal is excluded
# MAGIC by name. This job's identity is excluded by name only when it is a service principal (a UUID, or a value with
# MAGIC no `@`); a human deployer's own reads are real consumer reads and count.

# COMMAND ----------

# MAGIC %pip install psycopg2-binary==2.9.10 sqlglot==30.23.0 "requests>=2.31.0" "databricks-sdk>=0.81.0" "protobuf>=4.25.8"
# MAGIC # sqlglot is pinned to app/requirements.txt (a test enforces it). The other specs match its lower bounds.
# MAGIC # Dependencies live in the notebook bootstrap so the same notebook runs on serverless job tasks.

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
import logging
import os
import sys
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from databricks.sdk import WorkspaceClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("adoption")

_app_root = os.getenv("APP_ROOT", "")
if not _app_root:
    try:
        _nb_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        _nb_path = str(_nb_ctx.notebookPath().get())
        if "/notebooks/" in _nb_path:
            _derived = _nb_path.rsplit("/notebooks/", 1)[0]
            if not _derived.startswith("/Workspace"):
                _derived = "/Workspace" + _derived
            _app_root = _derived
    except Exception as _ctx_err:  # noqa: BLE001 - outside a notebook context the default app root is used
        logger.warning("Could not derive APP_ROOT from notebook context: %s", _ctx_err)
if _app_root and _app_root not in sys.path:
    sys.path.insert(0, _app_root)

from src.version import register_user_agent  # needs APP_ROOT on sys.path first

register_user_agent()

# COMMAND ----------

dbutils.widgets.text("run_tag", "")
dbutils.widgets.text("triggered_by", "manual")
dbutils.widgets.text("lakebase_endpoint", "")
dbutils.widgets.text("lakebase_database", "databricks_postgres")
dbutils.widgets.text("window_days", "30")
dbutils.widgets.text("excluded_principals", "")
dbutils.widgets.text("app_name", "")
dbutils.widgets.text("self_job_id", "")
dbutils.widgets.text("discovery_job_id", "")

from src.adoption import (  # needs APP_ROOT on sys.path first
    ADOPTION_LAST_COMPLETED_KEY,
    CACHE_RUNNING_STATUS,
    EVIDENCE_FALLBACK,
    EVIDENCE_LINEAGE,
    IMPACT_CACHE_KEY,
    IMPACT_PERIOD_DAYS,
    SNIPPET_VERIFICATIONS_TABLE,
    SparkStatementAdapter,
    build_legacy_reads_sql,
    build_mv_reads_fallback_sql,
    build_mv_reads_sql,
    build_statement_text_sql,
    classify_legacy_statements,
    daily_rollups,
    expected_plan_names,
    first_read_p10_hour,
    fleet_distinct_users,
    health_from_describe,
    is_masked,
    is_service_principal_identity,
    is_single_read_query,
    mark_impact_cache_stale_sql,
    merge_into_summary,
    migration_summary,
    normalize_read_rows,
    reads_only_sources,
    revalidation_due,
    revalidation_record,
    revalidation_result,
    schedule_drift,
    served_share,
    snippet_verifications_ddl,
    statements_by_mv,
    summarize_reads,
    usage_state_for,
    validated_fqn,
    verify_top_snippets,
)
from src.discovery_metadata import load_schema_maps_for_observed
from src.failure_reasons import failure_reason
from src.mv_query_rewriter import REWRITTEN, rewrite_example
from src.validation_engine import run_equivalence

run_tag = (dbutils.widgets.get("run_tag") or "").strip()
triggered_by = (dbutils.widgets.get("triggered_by") or "manual").strip()
lakebase_endpoint = (dbutils.widgets.get("lakebase_endpoint") or "").strip()
lakebase_database = (dbutils.widgets.get("lakebase_database") or "databricks_postgres").strip()
window_days = max(1, int(dbutils.widgets.get("window_days") or 30))
excluded_principals = [p.strip() for p in (dbutils.widgets.get("excluded_principals") or "").split(",") if p.strip()]
if not lakebase_endpoint:
    raise ValueError("lakebase_endpoint is required. The app passes it from LAKEBASE_ENDPOINT.")


def _app_principal_id(app_name):
    """Client ID of the app's service principal, resolved at run time. Empty when it cannot be read."""
    if not app_name:
        return ""
    try:
        return str(WorkspaceClient().apps.get(name=app_name).service_principal_client_id or "").strip()
    except Exception as app_err:  # noqa: BLE001 - the run goes on; the app's own reads are then counted
        logger.warning("Could not resolve the service principal of app %s; it is not excluded: %s", app_name, app_err)
        return ""


app_name = (dbutils.widgets.get("app_name") or "").strip()
# Consumer exclusions (rule in the notebook header). The app's service principal is excluded by name. This job's
# identity is excluded by name only when it is a service principal: a human deployer's reads are consumer reads.
# The statements this job and the discovery job issued (probes, DESCRIBE, re-validation) are excluded by job id.
_job_identity = str(spark.sql("SELECT current_user()").first()[0] or "").strip()
_job_identity_sp = _job_identity if is_service_principal_identity(_job_identity) else ""
_app_principal = _app_principal_id(app_name)
excluded_principals = sorted(set(excluded_principals + [p for p in (_app_principal, _job_identity_sp) if p]))
excluded_job_ids = [
    j
    for j in (
        (dbutils.widgets.get("self_job_id") or "").strip(),
        (dbutils.widgets.get("discovery_job_id") or "").strip(),
    )
    if j
]

S = "automated_uc_metric_views"
NOW = datetime.now(timezone.utc)

# COMMAND ----------

# Lakebase connection: same pattern as run_discovery.py (autocommit, SDK-generated token).
_lb_conn = None


def _get_lb():
    global _lb_conn
    if _lb_conn is None or _lb_conn.closed:
        w = WorkspaceClient()
        ep = w.postgres.get_endpoint(name=lakebase_endpoint)
        host = ep.status.hosts.host
        cred = w.postgres.generate_database_credential(endpoint=lakebase_endpoint)
        user = w.current_user.me().user_name
        _lb_conn = psycopg2.connect(
            host=host,
            dbname=lakebase_database,
            user=user,
            password=cred.token,
            port=5432,
            sslmode="require",
        )
        _lb_conn.autocommit = True
    return _lb_conn


def lb_exec(sql, params=None):
    with _get_lb().cursor() as cur:
        cur.execute(sql, params)


def lb_fetch(sql, params=None):
    with _get_lb().cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def _stored_discovery_job_ids():
    """Every discovery job of the deployment (the bundle job and the pipeline jobs), as the app stored them."""
    from src.discovery_filters import DISCOVERY_JOB_IDS_CONFIG_KEY, parse_job_ids

    rows = lb_fetch(f"SELECT value FROM {S}.discovery_config WHERE key = %s", (DISCOVERY_JOB_IDS_CONFIG_KEY,))
    return parse_job_ids(rows[0]["value"] if rows else "")


# Statements of any discovery job are excluded, not only the job that started this run.
excluded_job_ids = sorted({*excluded_job_ids, *_stored_discovery_job_ids()})


def _naive_utc(ts):
    if ts is None:
        return None
    return ts.astimezone(timezone.utc).replace(tzinfo=None)


def _json_obj(value):
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            loaded = json.loads(value)
            return loaded if isinstance(loaded, dict) else {}
        except ValueError:
            return {}
    return {}


def _rows_as_dicts(df):
    return [r.asDict(recursive=False) for r in df.collect()]


def _as_map(value):
    """jsonb arrives as a dict; a JSON string is decoded; anything else is an empty mapping."""
    if isinstance(value, dict):
        return value
    return _json_obj(value)


def _valid_fqns(values):
    out = []
    for value in values or []:
        try:
            out.append(validated_fqn(str(value)))
        except ValueError:
            logger.warning("Skipping unsupported table name in coverage snapshot: %s", value)
    return out


# COMMAND ----------

# Measure tokens are keyed with the per-deployment token key that the discovery job creates. Load it before
# any SPJG extraction, so the tokens recomputed here match the ones discovery mined. Fail loudly without it.
from src.measure_tokens import set_measure_token_key

_token_key_rows = lb_fetch(f"SELECT value FROM {S}.discovery_config WHERE key = 'token_key'")
if not _token_key_rows:
    raise RuntimeError("discovery_config.token_key is missing: run the discovery job before the adoption job")
set_measure_token_key(_token_key_rows[0]["value"])

# STEP 1: finalized views, their coverage snapshot, field map, plan and previous snapshot
finalized = lb_fetch(
    f"SELECT ms.id, ms.mv_name, ms.finalized_at, ms.usage_state, ms.group_id, ms.candidate_id, "
    f"ms.field_map, ms.materialization_plan, ms.adoption_summary, "
    f"ms.coverage_source_tables, ms.coverage_join_features, ms.coverage_dimensions, ms.coverage_measures, "
    f"ms.view_scope, ms.ddl AS view_ddl, "
    f"mc.example_sql AS pattern_example_sql, gc.example_sql AS group_example_sql "
    f"FROM {S}.mv_status ms "
    f"LEFT JOIN {S}.mv_candidates mc ON ms.candidate_id = mc.id "
    f"LEFT JOIN {S}.metric_view_candidates gc ON gc.group_id = ms.group_id "
    f"WHERE ms.status = 'FINALIZED' AND ms.mv_name IS NOT NULL"
)
views = {}  # key: lower-case three-part name; the row keeps the display name in mv_name
for row in finalized:
    try:
        validated_fqn(row["mv_name"])
    except ValueError:
        logger.warning("Skipping adoption for invalid view name: %s", row.get("mv_name"))
        continue
    views[row["mv_name"].lower()] = row
logger.info("Adoption refresh: %d finalized views", len(views))

excluded_statement_ids = [
    r["statement_id"]
    for r in lb_fetch(f"SELECT DISTINCT statement_id FROM {S}.mv_statement_events WHERE statement_id <> ''")
]
# The ids go to a temp view and the reads anti-join it (NOT EXISTS). An inline NOT IN list grows with
# every statement the app ever issued and can exceed what one SQL text can carry.
EXCLUDED_STATEMENTS_VIEW = "aumv_excluded_statement_ids"
spark.createDataFrame(
    [(sid,) for sid in excluded_statement_ids],
    "statement_id string",
).createOrReplaceTempView(EXCLUDED_STATEMENTS_VIEW)

# COMMAND ----------

# STEP 2: reads of each view (lineage first, query history fallback per view)
reads = []
evidence_by_mv = {}
try:
    lineage_rows = _rows_as_dicts(
        spark.sql(
            build_mv_reads_sql(
                [row["mv_name"] for row in views.values()],
                window_days=window_days,
                excluded_principals=excluded_principals,
                excluded_job_ids=excluded_job_ids,
                excluded_statement_view=EXCLUDED_STATEMENTS_VIEW,
            )
        )
    )
    reads = normalize_read_rows(lineage_rows)
    evidence_by_mv = {name: EVIDENCE_LINEAGE for name in views}
except Exception as lineage_err:  # noqa: BLE001 - lineage not readable: fall back per view
    logger.warning("system.access.table_lineage not readable, using query history: %s", lineage_err)
    for name, row in views.items():
        try:
            fallback_rows = _rows_as_dicts(
                spark.sql(
                    build_mv_reads_fallback_sql(
                        row["mv_name"],
                        window_days=window_days,
                        excluded_principals=excluded_principals,
                        excluded_job_ids=excluded_job_ids,
                        excluded_statement_view=EXCLUDED_STATEMENTS_VIEW,
                    )
                )
            )
            reads.extend(normalize_read_rows(fallback_rows))
            evidence_by_mv[name] = EVIDENCE_FALLBACK
        except Exception as fb_err:  # noqa: BLE001
            logger.warning("Query history fallback failed for %s: %s", name, fb_err)

summaries = summarize_reads(reads, now=NOW, window_days=window_days)
# Reader identities are not stored: only the count of distinct readers across the fleet.
fleet_readers_30d = fleet_distinct_users(reads, now=NOW, window_days=window_days)
rollups = daily_rollups(reads)
logger.info("Reads: %d events across %d views", len(reads), len(summaries))

# COMMAND ----------

# STEP 3: daily rollups into mv_usage_daily (upsert per view and day)
upsert_rows = []
for (mv_name, day), agg in rollups.items():
    view = views.get(mv_name)
    if view is None:
        continue
    upsert_rows.append(
        (
            view["id"],
            mv_name,
            day,
            agg["queries"],
            agg["distinct_users"],
            json.dumps(agg["consumers"]),
            agg["p50_ms"],
            agg["p95_ms"],
            evidence_by_mv.get(mv_name),
            _naive_utc(NOW),
        )
    )
if upsert_rows:
    with _get_lb().cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            f"INSERT INTO {S}.mv_usage_daily "
            "(mv_status_id, mv_name, usage_date, queries, distinct_users, consumers, p50_ms, p95_ms, "
            "evidence_source, refreshed_at) VALUES %s "
            "ON CONFLICT (mv_status_id, usage_date) DO UPDATE SET "
            "mv_name = EXCLUDED.mv_name, queries = EXCLUDED.queries, "
            "distinct_users = EXCLUDED.distinct_users, consumers = EXCLUDED.consumers, "
            "p50_ms = EXCLUDED.p50_ms, p95_ms = EXCLUDED.p95_ms, "
            "evidence_source = EXCLUDED.evidence_source, refreshed_at = EXCLUDED.refreshed_at",
            upsert_rows,
            template="(%s, %s, %s::date, %s, %s, %s::jsonb, %s, %s, %s, %s)",
            page_size=500,
        )
logger.info("mv_usage_daily upserted: %d rows", len(upsert_rows))

# COMMAND ----------

# STEP 4: migration. Legacy direct reads of each view's source tables, classified against its snapshot.
tables_by_mv = {name: _valid_fqns(row.get("coverage_source_tables") or []) for name, row in views.items()}
all_source_tables = sorted({t for tables in tables_by_mv.values() for t in tables if t})
# Catalog columns let the rewriter resolve unqualified columns the same way mining and Validate do.
catalog_columns = None
if all_source_tables:
    try:
        catalog_columns = load_schema_maps_for_observed(spark, all_source_tables)[0] or None
    except Exception as schema_err:  # noqa: BLE001 - rewriting without catalog columns stays safe (NOT_COVERED)
        logger.warning("Catalog columns unavailable for adoption rewrites: %s", schema_err)
legacy_by_mv = {name: [] for name in views}
legacy_overflow = set()
if all_source_tables:
    try:
        legacy_rows = _rows_as_dicts(
            spark.sql(
                build_legacy_reads_sql(
                    all_source_tables,
                    window_days=window_days,
                    excluded_principals=excluded_principals,
                    excluded_job_ids=excluded_job_ids,
                    excluded_statement_view=EXCLUDED_STATEMENTS_VIEW,
                )
            )
        )
        # Texts are counted over the whole window; a view with more distinct texts than the cap is "partial".
        legacy_by_mv, legacy_overflow = statements_by_mv(legacy_rows, tables_by_mv)
    except Exception as legacy_err:  # noqa: BLE001
        logger.warning("Legacy statement text not readable; migration left unknown: %s", legacy_err)
        legacy_by_mv = {name: [{"statement_text": None}] for name in views}

# Snippet verification (top legacy statements): the cache is read once; checks run per view below.
# The cache table is also created here, best effort, so the job works before the app has bootstrapped.
spark_adapter = SparkStatementAdapter(spark)
try:
    lb_exec(snippet_verifications_ddl(S))
except Exception as ddl_err:  # noqa: BLE001 - the app creates the table at bootstrap; without it every check reruns
    logger.warning("Could not ensure %s: %s", SNIPPET_VERIFICATIONS_TABLE, ddl_err)
snippet_cache_by_mv = {}
if views:
    try:
        for cache_row in lb_fetch(
            f"SELECT mv_status_id, sql_hash, ddl_hash, outcome, reason, verified_at "
            f"FROM {S}.{SNIPPET_VERIFICATIONS_TABLE} WHERE mv_status_id = ANY(%s)",
            ([row["id"] for row in views.values()],),
        ):
            snippet_cache_by_mv.setdefault(cache_row["mv_status_id"], {})[
                (cache_row["sql_hash"], cache_row["ddl_hash"])
            ] = cache_row
    except Exception as cache_err:  # noqa: BLE001 - every top snippet is then checked again (capped per view)
        logger.warning("Snippet verification cache not readable: %s", cache_err)
snippet_rows_to_cache = []

migration_by_mv = {}
for name, row in views.items():
    snapshot_cov = {
        "source_tables": tables_by_mv.get(name) or [],
        "join_features": row.get("coverage_join_features") or [],
        "dimensions": row.get("coverage_dimensions") or [],
        "measures": row.get("coverage_measures") or [],
    }
    field_map = _as_map(row.get("field_map"))
    try:
        classified = classify_legacy_statements(
            legacy_by_mv.get(name, []),
            mv_name=row["mv_name"],
            field_map=field_map,
            coverage=snapshot_cov,
            catalog_columns=catalog_columns,
            view_scope=_as_map(row.get("view_scope")) or None,
        )
        classified["truncated"] = name in legacy_overflow
        # Unmasked legacy text and the view's DDL go to the check only. Guards decide what may run, and
        # only outcomes and reasons come back (no row values).
        try:
            verifications, new_rows = verify_top_snippets(
                classified.get("by_fingerprint") or {},
                mv_name=row["mv_name"],
                source_tables=tables_by_mv.get(name) or [],
                view_ddl=row.get("view_ddl"),
                cached=snippet_cache_by_mv.get(row["id"]) or {},
                check=lambda original_sql, rewritten_sql: run_equivalence(spark_adapter, original_sql, rewritten_sql),
                verified_at=_naive_utc(NOW).isoformat(),
            )
        except Exception as verify_err:  # noqa: BLE001 - the migration numbers still ship without verification
            logger.warning("Snippet verification failed for %s: %s", name, verify_err)
            verifications, new_rows = {}, []
        snippet_rows_to_cache.extend((row["id"], new_row) for new_row in new_rows)
        migration_by_mv[name] = migration_summary(
            int((summaries.get(name) or {}).get("reads_30d") or 0),
            classified,
            verifications,
        )
    except Exception as mig_err:  # noqa: BLE001 - one view must not stop the others
        logger.warning("Migration classification failed for %s: %s", name, mig_err)
        migration_by_mv[name] = migration_summary(
            int((summaries.get(name) or {}).get("reads_30d") or 0),
            {"coverable": 0, "unknown": 1, "by_fingerprint": {}},
        )

# Cache only the checks that ran (rows keyed by view, legacy text hash and DDL hash). A failed write means
# the same snippet is checked again next run; the snapshot above already shows this run's outcomes.
if snippet_rows_to_cache:
    try:
        with _get_lb().cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                f"INSERT INTO {S}.{SNIPPET_VERIFICATIONS_TABLE} "
                "(mv_status_id, sql_hash, ddl_hash, outcome, reason, verified_at) VALUES %s "
                "ON CONFLICT (mv_status_id, sql_hash, ddl_hash) DO UPDATE SET "
                "outcome = EXCLUDED.outcome, reason = EXCLUDED.reason, verified_at = EXCLUDED.verified_at",
                [
                    (mv_id, r["sql_hash"], r["ddl_hash"], r["outcome"], r["reason"], r["verified_at"])
                    for mv_id, r in snippet_rows_to_cache
                ],
                template="(%s, %s, %s, %s, %s, %s::timestamp)",
                page_size=500,
            )
        logger.info("Snippet checks run and cached: %d", len(snippet_rows_to_cache))
    except Exception as write_err:  # noqa: BLE001
        logger.warning("Snippet verification rows not cached: %s", write_err)

# COMMAND ----------


# STEP 5: materialization health (refresh state, served share, schedule recommendation)
def _describe_rows(mv_fqn):
    return [tuple(r) for r in spark.sql(f"DESCRIBE EXTENDED {mv_fqn}").collect()]


def _served_share_for(name, statement_ids, expected_names):
    if not statement_ids:
        return {"sampled": 0, "served_pct": None}
    texts = {
        r["statement_id"]: r["statement_text"]
        for r in _rows_as_dicts(spark.sql(build_statement_text_sql(statement_ids)))
    }
    # The view itself and its source tables are the only relations a mined read may name. EXPLAIN runs
    # the text, and analysis can read files or call services, so anything else is skipped.
    explain_allowed = list(tables_by_mv.get(name) or []) + [views[name]["mv_name"]]
    plans = []
    for sid in statement_ids:
        text = texts.get(sid)
        if is_masked(text):
            continue
        try:
            # EXPLAIN only single SELECT/WITH queries over allowed relations; mined text that is anything else is skipped.
            if not is_single_read_query(text) or not reads_only_sources(text, explain_allowed):
                continue
            plans.append("\n".join(str(r[0]) for r in spark.sql(f"EXPLAIN EXTENDED {text}").collect()))
        except Exception as plan_err:  # noqa: BLE001 - a sample that cannot be explained is skipped
            logger.debug("EXPLAIN skipped for %s: %s", sid, plan_err)
    return served_share(plans, expected_names)


health_by_mv = {}
for name, row in views.items():
    plan = _as_map(row.get("materialization_plan"))
    freshness = plan.get("freshness") or {}
    usage = summaries.get(name) or {}
    try:
        health = health_from_describe(_describe_rows(row["mv_name"]))
    except Exception as desc_err:  # noqa: BLE001
        logger.warning("DESCRIBE EXTENDED failed for %s: %s", row["mv_name"], desc_err)
        health = {"status": None, "time": None, "schedule": None, "pipeline_id": None}
    configured = health.get("schedule") or plan.get("schedule")
    drift = schedule_drift(
        configured,
        hour_histogram=usage.get("hour_histogram") or [0] * 24,
        freshness=freshness,
        first_read_p10_hour=first_read_p10_hour(reads, name),
    )
    try:
        served = _served_share_for(name, usage.get("sample_statement_ids") or [], expected_plan_names(plan))
    except Exception as served_err:  # noqa: BLE001
        logger.warning("Served-by sampling failed for %s: %s", name, served_err)
        served = {"sampled": 0, "served_pct": None}
    health_by_mv[name] = {
        "pipeline_id": health.get("pipeline_id"),
        "refresh_status": health.get("status"),
        "refresh_time": health.get("time"),
        "configured_schedule": configured,
        "schedule": drift,
        "served_pct": served["served_pct"],
        "sampled": served["sampled"],
    }

# COMMAND ----------

# STEP 6: weekly re-validation of one example query per view. A MISMATCH sets REGRESSED.
revalidation_by_mv = {}
for name, row in views.items():
    previous = _json_obj(row.get("adoption_summary")).get("revalidation") or {}
    if not revalidation_due(previous.get("checked_at"), NOW):
        revalidation_by_mv[name] = previous or None
        continue
    checked_at = _naive_utc(NOW).isoformat()
    example = row.get("pattern_example_sql") or row.get("group_example_sql")
    field_map = _as_map(row.get("field_map"))
    # A re-check that cannot run keeps the previous mismatch_at, so REGRESSED can age out (usage_state_for).
    if not example or not field_map:
        revalidation_by_mv[name] = revalidation_record(
            checked_at=checked_at,
            outcome=None,
            reason="no example query or field map to re-check",
            previous=previous,
        )
        continue
    # Re-validation runs the mined SELECT as the job: only a single read query over the view's own
    # source tables may run (anything else could reach tables the view does not read).
    if not is_single_read_query(example) or not reads_only_sources(example, tables_by_mv.get(name) or []):
        revalidation_by_mv[name] = revalidation_record(
            checked_at=checked_at,
            outcome=None,
            reason="example query reads tables outside this view; not re-checked",
            previous=previous,
        )
        continue
    rewrite = rewrite_example(
        example,
        row["mv_name"],
        field_map,
        catalog_columns,
        view_scope=_as_map(row.get("view_scope")) or None,
    )
    if rewrite.get("outcome") != REWRITTEN:
        revalidation_by_mv[name] = revalidation_record(
            checked_at=checked_at,
            outcome=None,
            reason=rewrite.get("reason"),
            previous=previous,
        )
        continue
    # The rewrite is what runs as the job: it may read only the view itself, never another relation.
    if not is_single_read_query(rewrite["sql"]) or not reads_only_sources(rewrite["sql"], [row["mv_name"]]):
        revalidation_by_mv[name] = revalidation_record(
            checked_at=checked_at,
            outcome=None,
            reason="rewritten query reads outside this view; not re-checked",
            previous=previous,
        )
        continue
    try:
        result = run_equivalence(spark_adapter, example, rewrite["sql"])
        revalidation_by_mv[name] = revalidation_record(
            checked_at=checked_at,
            outcome=result.get("outcome"),
            reason=result.get("reason"),
            previous=previous,
        )
    except Exception as reval_err:  # noqa: BLE001
        # Generic reason stored with an error_id; the full text is in this job's log under that id.
        revalidation_by_mv[name] = revalidation_record(
            checked_at=checked_at,
            outcome=None,
            reason=failure_reason("re-check failed", reval_err, context=f"adoption re-validation {name}"),
            previous=previous,
        )

# COMMAND ----------

# STEP 7: single writer of usage_state, latest snapshot, last_observed_query_at
refreshed_at = _naive_utc(NOW).isoformat()
transitions = {}
for name, row in views.items():
    usage = summaries.get(name) or {
        "reads_7d": 0,
        "reads_30d": 0,
        "distinct_users_30d": 0,
        "consumers": {},
        "hour_histogram": [0] * 24,
        "mv_p50_ms": None,
        "mv_p95_ms": None,
        "last_read_at": None,
        "sample_statement_ids": [],
    }
    usage_public = {k: v for k, v in usage.items() if k not in ("sample_statement_ids", "user_keys")}
    usage_public["fleet_distinct_users_30d"] = fleet_readers_30d
    reval = revalidation_by_mv.get(name) or None
    regressed = revalidation_result(reval.get("outcome")) if reval else None
    new_state = usage_state_for(
        current=row.get("usage_state"),
        finalized_at=row.get("finalized_at"),
        now=NOW,
        reads_7d=int(usage.get("reads_7d") or 0),
        reads_30d=int(usage.get("reads_30d") or 0),
        regressed=regressed,
        evidence_source=evidence_by_mv.get(name),
        mismatch_at=(reval or {}).get("mismatch_at"),
    )
    snapshot = merge_into_summary(
        usage=usage_public,
        migration=migration_by_mv.get(name) or {},
        materialization=health_by_mv.get(name) or {},
        evidence_source=evidence_by_mv.get(name),
        refreshed_at=refreshed_at,
        revalidation=reval,
    )
    last_read = usage.get("last_read_at")
    last_read_ts = (
        datetime.fromisoformat(last_read).astimezone(timezone.utc).replace(tzinfo=None) if last_read else None
    )
    lb_exec(
        f"UPDATE {S}.mv_status SET usage_state = %s, adoption_summary = %s::jsonb, "
        f"last_observed_query_at = COALESCE(%s, last_observed_query_at) WHERE id = %s",
        (new_state, json.dumps(snapshot, default=str), last_read_ts, row["id"]),
    )
    transitions[name] = (row.get("usage_state"), new_state)
    if row.get("usage_state") != new_state:
        logger.info(
            "Usage state: %s %s -> %s (7d=%s 30d=%s)",
            row["mv_name"],
            row.get("usage_state"),
            new_state,
            usage.get("reads_7d"),
            usage.get("reads_30d"),
        )

# COMMAND ----------

# STEP 8: activity log and exit payload
changed = sum(1 for old, new in transitions.values() if old != new)
message = (
    f"Adoption refresh: {len(views)} views, {len(reads)} reads in {window_days} days, "
    f"{changed} usage state changes (trigger: {triggered_by}, run: {run_tag or 'n/a'})"
)
lb_exec(
    f"INSERT INTO {S}.activity_log (event_type, entity_type, message, user_email) "
    "VALUES ('ADOPTION_REFRESHED', 'adoption', %s, 'job') ON CONFLICT DO NOTHING",
    (message,),
)
# The Impact page serves a cached document. Mark it stale so its next read rebuilds it with this run's
# data (the app does the same after a manual refresh). Only reached after a successful run.
lb_exec(
    mark_impact_cache_stale_sql(S),
    (IMPACT_CACHE_KEY, IMPACT_PERIOD_DAYS, CACHE_RUNNING_STATUS),
)
# Completion stamp for the status endpoint. Written on every successful run, so a run that found zero reads
# (which leaves mv_usage_daily.refreshed_at unchanged) still shows when it last completed.
lb_exec(
    f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
    "VALUES (%s, %s, NOW(), 'job') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
    "updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by",
    (ADOPTION_LAST_COMPLETED_KEY, datetime.now(timezone.utc).isoformat(timespec="seconds")),
)
logger.info(message)
dbutils.notebook.exit(
    json.dumps(
        {
            "status": "completed",
            "views": len(views),
            "reads": len(reads),
            "usage_state_changes": changed,
            "evidence": sorted(set(evidence_by_mv.values())),
            "refreshed_at": refreshed_at,
        }
    )
)
