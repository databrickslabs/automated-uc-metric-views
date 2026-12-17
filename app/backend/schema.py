"""Lakebase schema bootstrap.

On every start the app's service principal creates the schema, the tables and their indexes when they are missing,
and seeds the default settings. It owns every object it creates, so it is also the one that grants the job role
access to them (grant_job_roles). Every statement is idempotent.
"""

from __future__ import annotations

import logging
import re
from typing import Dict, Iterable, List

from src.adoption import snippet_verifications_ddl

from .db import execute, fetch_val, validate_lakebase_config
from .discovery_job_params import all_seed_defaults

logger = logging.getLogger(__name__)

S = "automated_uc_metric_views"

_SP_APPLICATION_ID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def ensure_schema() -> None:
    validate_lakebase_config()
    execute(f"CREATE SCHEMA IF NOT EXISTS {S}")

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.discovery_config (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TIMESTAMP,
            updated_by TEXT
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.pipeline_runs (
            id SERIAL PRIMARY KEY,
            run_id VARCHAR(20) UNIQUE NOT NULL,
            job_id BIGINT,
            started_at TIMESTAMP NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMP,
            status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',
            queries_analyzed INTEGER,
            patterns_found INTEGER,
            trie_nodes INTEGER,
            elapsed_sec DOUBLE PRECISION,
            triggered_by TEXT,
            trie_json JSONB,
            stats JSONB,
            databricks_run_id BIGINT,
            pipeline_id INTEGER
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.pipeline_steps (
            id SERIAL PRIMARY KEY,
            run_id VARCHAR(20) NOT NULL,
            step_key VARCHAR(50) NOT NULL,
            label VARCHAR(100) NOT NULL,
            status VARCHAR(20) NOT NULL,
            detail TEXT,
            started_at TIMESTAMP NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMP,
            duration_sec DOUBLE PRECISION,
            metrics JSONB
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.mv_candidates (
            id SERIAL PRIMARY KEY,
            pattern_id VARCHAR(64),
            feature_path JSONB,
            full_features JSONB,
            feature_support JSONB,
            frequency INTEGER NOT NULL DEFAULT 0,
            avg_duration_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
            compute_waste_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
            impact_score DOUBLE PRECISION NOT NULL DEFAULT 0,
            complexity DOUBLE PRECISION NOT NULL DEFAULT 0,
            example_sql TEXT,
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            distinct_users INTEGER NOT NULL DEFAULT 0,
            first_seen_run_id VARCHAR(20),
            last_seen_run_id VARCHAR(20),
            prev_impact_score DOUBLE PRECISION,
            candidate_state VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
            last_seen_at TIMESTAMP DEFAULT NOW(),
            missed_run_count INTEGER NOT NULL DEFAULT 0,
            stale_since TIMESTAMP,
            archived_at TIMESTAMP,
            covered_by_mv_status_id INTEGER,
            suppression_reason TEXT,
            all_member_features JSONB,
            consumption_profile JSONB,
            -- Top example queries by consensus fit (src/example_selection.py); validation reads them with example_sql.
            alternative_example_sqls JSONB
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.mv_statement_events (
            id SERIAL PRIMARY KEY,
            mv_status_id INTEGER,
            mv_name TEXT,
            phase VARCHAR(40) NOT NULL,
            statement_id TEXT NOT NULL DEFAULT '',
            statement_kind VARCHAR(60),
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            UNIQUE (mv_status_id, phase, statement_id)
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.metric_view_candidates (
            id SERIAL PRIMARY KEY,
            run_id VARCHAR(20),
            group_id VARCHAR(64) NOT NULL,
            group_signature VARCHAR(128),
            source_tables JSONB,
            join_features JSONB,
            dimensions JSONB,
            measures JSONB,
            member_pattern_ids JSONB,
            num_patterns_merged INTEGER NOT NULL DEFAULT 0,
            total_frequency INTEGER NOT NULL DEFAULT 0,
            total_impact DOUBLE PRECISION NOT NULL DEFAULT 0,
            total_compute_waste DOUBLE PRECISION NOT NULL DEFAULT 0,
            example_sql TEXT,
            metric_view_yaml TEXT,
            status VARCHAR(20) NOT NULL DEFAULT 'SUGGESTED',
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            display_name TEXT,
            description TEXT,
            dimension_support JSONB,
            measure_support JSONB,
            group_state VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
            last_seen_at TIMESTAMP DEFAULT NOW(),
            missed_run_count INTEGER NOT NULL DEFAULT 0,
            stale_since TIMESTAMP,
            archived_at TIMESTAMP,
            covered_by_mv_status_id INTEGER,
            current_mv_status_id INTEGER,
            suppression_reason TEXT,
            -- Mining-time join key attributions (per-group rollup, see app/src/join_key_attribution.py).
            join_attributions JSONB,
            predicates JSONB,
            windows JSONB,
            window_measures JSONB,
            derived_expressions JSONB,
            lineage_resolution_quality DOUBLE PRECISION,
            consumption_profile JSONB,
            -- Group naming moved to the app: 'fallback' = deterministic name, the app still has to name
            -- the group; 'llm' or NULL = named. naming_claimed_at is the app's claim lease.
            naming_source VARCHAR(20),
            naming_claimed_at TIMESTAMP,
            -- Composed (ratio) measures: COMPOSE,compose#hash keys resolve to their component measures.
            composed_components JSONB
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.mv_status (
            id SERIAL PRIMARY KEY,
            candidate_id INTEGER,
            group_id VARCHAR(64),
            linked_pattern_ids JSONB DEFAULT '[]'::jsonb,
            mv_name TEXT NOT NULL,
            status VARCHAR(20) NOT NULL,
            ddl TEXT NOT NULL,
            generation_type VARCHAR(30) NOT NULL DEFAULT 'METRIC_VIEW',
            error_message TEXT,
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            refreshed_at TIMESTAMP,
            validated_at TIMESTAMP,
            finalized_at TIMESTAMP,
            deprecated_at TIMESTAMP,
            created_by TEXT,
            uc_tags JSONB DEFAULT '{{}}'::jsonb,
            mv_description TEXT,
            coverage_source_tables JSONB,
            coverage_join_features JSONB,
            coverage_dimensions JSONB,
            coverage_measures JSONB,
            group_candidate_id INTEGER,
            usage_state VARCHAR(20) NOT NULL DEFAULT 'UNKNOWN',
            last_observed_query_at TIMESTAMP,
            rewrite_probe_status VARCHAR(20),
            rewrite_probe_count INTEGER DEFAULT 0,
            rewrite_probe_hits INTEGER DEFAULT 0,
            rewrite_hit_rate DOUBLE PRECISION,
            rewrite_last_checked_at TIMESTAMP,
            compile_probe_sql TEXT,
            -- Field map (mined token -> metric view field), materialization plan (grains,
            -- schedule, rationale, freshness), consumption profile on candidates.
            field_map JSONB,
            materialization_plan JSONB,
            -- Tables and join keys the view reads (src/field_map.build_view_scope); the rewriter checks examples against it.
            view_scope JSONB,
            -- When the row last entered CREATING. A create claims the row with it; a CREATING row older than the
            -- claim window is an abandoned create and may be claimed again (workflow._claim_mv_for_create).
            status_changed_at TIMESTAMP,
            -- Validation outcome persisted on the MV (survives FINALIZED) and per-query rows.
            validation_status VARCHAR(30),
            validation_summary JSONB,
            -- Adoption: latest per-view snapshot (usage, migration, materialization health, validation).
            adoption_summary JSONB,
            -- Last structure approved by a generation or an admin edit. Owners may only change metadata
            -- relative to it; creating a view that differs structurally from it needs an admin.
            approved_ddl TEXT
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.validation_results (
            id SERIAL PRIMARY KEY,
            mv_status_id INTEGER NOT NULL,
            run_at TIMESTAMP NOT NULL DEFAULT NOW(),
            row_count_baseline INTEGER,
            row_count_mv INTEGER,
            row_count_match BOOLEAN,
            hash_match BOOLEAN,
            agg_match BOOLEAN,
            overall_pass BOOLEAN NOT NULL DEFAULT FALSE,
            sample_diff JSONB,
            details JSONB,
            duration_sec DOUBLE PRECISION,
            original_sql TEXT,
            rewritten_sql TEXT,
            outcome VARCHAR(40),
            reason TEXT,
            served_by TEXT,
            source_versions JSONB
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.mv_cost_snapshots (
            id SERIAL PRIMARY KEY,
            mv_status_id INTEGER NOT NULL,
            mv_name TEXT NOT NULL,
            snapshot_date DATE NOT NULL,
            refresh_count INTEGER DEFAULT 0,
            total_dbus DOUBLE PRECISION DEFAULT 0,
            total_cost_usd DOUBLE PRECISION DEFAULT 0,
            avg_refresh_duration_sec DOUBLE PRECISION,
            compute_type VARCHAR(50),
            source TEXT DEFAULT 'system.billing.usage',
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            UNIQUE (mv_status_id, snapshot_date, compute_type)
        )
    """)

    # Adoption (refresh_mv_adoption job): one row per finalized view and day with metric view reads.
    # Keyed by (mv_status_id, usage_date) so the job can upsert without a sequence.
    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.mv_usage_daily (
            mv_status_id INTEGER NOT NULL,
            mv_name TEXT,
            usage_date DATE NOT NULL,
            queries INTEGER NOT NULL DEFAULT 0,
            distinct_users INTEGER NOT NULL DEFAULT 0,
            consumers JSONB,
            p50_ms DOUBLE PRECISION,
            p95_ms DOUBLE PRECISION,
            evidence_source VARCHAR(60),
            refreshed_at TIMESTAMP NOT NULL DEFAULT NOW(),
            PRIMARY KEY (mv_status_id, usage_date)
        )
    """)

    # Snippet verification cache (adoption job): one row per view, legacy SQL hash and view DDL hash.
    # The DDL lives in src.adoption so the job's own guard creates the identical table.
    execute(snippet_verifications_ddl(S))

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.cost_overview_cache (
            id SERIAL PRIMARY KEY,
            cache_key VARCHAR(40) NOT NULL DEFAULT 'cost_overview',
            period_days INTEGER NOT NULL,
            payload JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            refreshed_at TIMESTAMP NOT NULL DEFAULT NOW(),
            refresh_status VARCHAR(20) NOT NULL DEFAULT 'IDLE',
            refresh_started_at TIMESTAMP,
            refresh_finished_at TIMESTAMP,
            refresh_error TEXT,
            UNIQUE (cache_key, period_days)
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.activity_log (
            id SERIAL PRIMARY KEY,
            event_type VARCHAR(50) NOT NULL,
            entity_type VARCHAR(50) NOT NULL,
            entity_id INTEGER,
            message TEXT NOT NULL,
            user_email TEXT,
            created_at TIMESTAMP NOT NULL DEFAULT NOW()
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.mv_generation_diagnostics (
            id SERIAL PRIMARY KEY,
            group_id VARCHAR(64),
            mv_status_id INTEGER,
            candidate_id INTEGER,
            attempt_at TIMESTAMP NOT NULL DEFAULT NOW(),
            stage VARCHAR(30) NOT NULL,
            failure_code VARCHAR(64) NOT NULL,
            user_summary TEXT,
            hints JSONB DEFAULT '[]'::jsonb,
            technical JSONB DEFAULT '{{}}'::jsonb,
            example_sql_snapshot TEXT,
            created_by TEXT
        )
    """)

    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.uc_table_columns_cache (
            table_catalog TEXT NOT NULL,
            table_schema TEXT NOT NULL,
            table_name TEXT NOT NULL,
            column_names JSONB NOT NULL DEFAULT '[]'::jsonb,
            column_types JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            table_type TEXT,
            source VARCHAR(30) NOT NULL DEFAULT 'discovery',
            run_id VARCHAR(20),
            refreshed_at TIMESTAMP NOT NULL DEFAULT NOW(),
            PRIMARY KEY (table_catalog, table_schema, table_name)
        )
    """)

    # Discovery pipelines: the bundle job is the Default pipeline; every other pipeline has its own job (a copy the
    # app makes of the bundle job). settings is the pipeline's snapshot of the discovery settings.
    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.discovery_pipelines (
            id SERIAL PRIMARY KEY,
            name TEXT UNIQUE NOT NULL,
            job_id BIGINT UNIQUE,
            is_default BOOLEAN NOT NULL DEFAULT FALSE,
            status VARCHAR(20) NOT NULL DEFAULT 'READY',
            error TEXT,
            settings JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            schedule_cron TEXT NOT NULL DEFAULT '0 0 3 * * ?',
            paused BOOLEAN NOT NULL DEFAULT TRUE,
            template_fingerprint TEXT,
            created_by TEXT,
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            updated_by TEXT,
            updated_at TIMESTAMP
        )
    """)

    # Each pipeline's view of a candidate (src/pipeline_lifecycle.py): its own seen and missed counts and metrics.
    execute(f"""
        CREATE TABLE IF NOT EXISTS {S}.pipeline_candidates (
            pipeline_id INTEGER NOT NULL,
            kind VARCHAR(10) NOT NULL,
            candidate_key VARCHAR(64) NOT NULL,
            last_seen_run_id VARCHAR(20) NOT NULL DEFAULT '',
            missed_run_count INTEGER NOT NULL DEFAULT 0,
            stale_since TIMESTAMP,
            state VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
            last_seen_at TIMESTAMP,
            total_impact DOUBLE PRECISION,
            total_frequency DOUBLE PRECISION,
            PRIMARY KEY (pipeline_id, kind, candidate_key)
        )
    """)

    _best_effort_execute(f"CREATE UNIQUE INDEX IF NOT EXISTS idx_mvc_pattern_id ON {S}.mv_candidates(pattern_id)")
    _best_effort_execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS idx_mvg_group_id_uniq ON {S}.metric_view_candidates(group_id)"
    )
    _best_effort_execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS idx_pipelines_one_default ON {S}.discovery_pipelines(is_default) "
        "WHERE is_default"
    )
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_pipeline_candidates_key ON {S}.pipeline_candidates(kind, candidate_key)"
    )
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_pipeline_runs_pipeline ON {S}.pipeline_runs(pipeline_id)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_pipeline_steps_run ON {S}.pipeline_steps(run_id)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_pipeline_runs_run ON {S}.pipeline_runs(run_id)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mv_status_state ON {S}.mv_status(status)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mv_status_group ON {S}.mv_status(group_id)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mvc_cand_state ON {S}.mv_candidates(candidate_state)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mvg_group_state ON {S}.metric_view_candidates(group_state)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mv_usage_state ON {S}.mv_status(usage_state)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mv_usage_daily_day ON {S}.mv_usage_daily(usage_date DESC)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mvg_group_sig ON {S}.metric_view_candidates(group_signature)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_cost_mv ON {S}.mv_cost_snapshots(mv_status_id)")
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_cost_date ON {S}.mv_cost_snapshots(snapshot_date)")
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_cost_overview_cache_refreshed ON {S}.cost_overview_cache(refreshed_at DESC)"
    )
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_cost_overview_cache_status "
        f"ON {S}.cost_overview_cache(refresh_status, refresh_started_at DESC)"
    )
    _best_effort_execute(f"CREATE INDEX IF NOT EXISTS idx_mv_statement_mv ON {S}.mv_statement_events(mv_status_id)")
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_mv_statement_created ON {S}.mv_statement_events(created_at DESC)"
    )
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_uc_table_columns_cache_run ON {S}.uc_table_columns_cache(run_id)"
    )
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_uc_table_columns_cache_refreshed "
        f"ON {S}.uc_table_columns_cache(refreshed_at DESC)"
    )
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_mv_diag_group_attempt "
        f"ON {S}.mv_generation_diagnostics(group_id, attempt_at DESC)"
    )
    _best_effort_execute(
        f"CREATE INDEX IF NOT EXISTS idx_mv_diag_status ON {S}.mv_generation_diagnostics(mv_status_id)"
    )

    _seed_defaults_if_empty()
    logger.info("Schema bootstrap completed.")


def job_role_grants(role: str) -> List[str]:
    """What a job identity's Postgres role needs on the app schema: read and write rows, and take ids from sequences.

    The jobs never create, drop or delete in Lakebase. ``role`` is a service principal's application ID, checked
    because it is quoted into the statements.
    """
    if not _SP_APPLICATION_ID.match(role or ""):
        raise ValueError(f"job role must be a service principal application ID: {role!r}")
    return [
        f'GRANT USAGE ON SCHEMA {S} TO "{role}"',
        f'GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA {S} TO "{role}"',
        f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {S} TO "{role}"',
    ]


def grant_job_roles(roles: Iterable[str]) -> List[str]:
    """Give each job identity's Postgres role access to the app's tables and sequences. Returns the roles granted.

    The app service principal owns the schema and every object in it, so only it can grant on them. It does so on
    every start, which also covers the tables a new version adds. A role that Postgres does not know (no Lakebase
    role for that identity) is skipped with a warning.
    """
    granted: List[str] = []
    for role in dict.fromkeys(r for r in roles if r):
        if not fetch_val("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)):
            logger.warning("No Postgres role %s: the jobs that run as it cannot write the app state", role)
            continue
        for statement in job_role_grants(role):
            execute(statement)
        granted.append(role)
    return granted


def _best_effort_execute(sql: str) -> None:
    try:
        execute(sql)
    except Exception as e:  # noqa: BLE001 - an index the data does not allow must not stop the start; the warning names it
        logger.warning("Schema maintenance skipped: %s", e)


def _seed_defaults_if_empty() -> None:
    defaults: Dict[str, str] = all_seed_defaults()
    for key, value in defaults.items():
        execute(
            f"INSERT INTO {S}.discovery_config (key, value, updated_at, updated_by) "
            f"VALUES (%s, %s, NOW(), %s) "
            f"ON CONFLICT (key) DO NOTHING",
            (key, value, "bootstrap"),
        )
    logger.info("Ensured default discovery_config keys (%d keys)", len(defaults))
