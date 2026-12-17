"""Defaults for discovery notebook widgets (excluding run_id).

Single source of truth for:
- jobs.run_now(notebook_params=...) when triggering from the app API
- Lakebase seed rows for the same keys (see schema._seed_defaults_if_empty)

Values must match dbutils.widgets.text(..., default) in app/notebooks/run_discovery.py.
"""

from __future__ import annotations

import json
import os
from typing import Iterable, Mapping

from src.discovery_filters import (
    APP_PRINCIPAL_IDS_CONFIG_KEY,
    DISCOVERY_JOB_IDS_CONFIG_KEY,
    encode_app_principal_ids,
    merge_app_principal_ids,
    merge_job_ids,
    parse_app_principal_ids,
    parse_job_ids,
)
from src.discovery_runtime import default_analysis_date_range, is_pipeline_setting

_DEFAULT_START_DATE, _DEFAULT_END_DATE = default_analysis_date_range(days=7)

NOTEBOOK_PARAM_DEFAULTS: dict[str, str] = {
    "analysis_start_date": _DEFAULT_START_DATE,
    "analysis_end_date": _DEFAULT_END_DATE,
    # "false" (default): candidate groups that read any system.* table are not mined.
    "include_system_sources": "false",
    # Recency weight half-life in hours: auto (half the analysis window), a number, or 0/off to disable.
    "recency_half_life_hours": "auto",
    "min_duration_sec": "10",
    "min_frequency": "3",
    "min_complexity": "2.0",
    "min_daily_compute_waste_sec": "100",
    "fp_tree_min_support": "2",
    "top_patterns_limit": "0",
    "output_catalog": "main",
    "output_schema": "metric_views",
    "arrow_max_records_per_batch": "16",
    "parse_repartition_count": "512",
    "driver_chunk_bucket_count": "128",
    "mining_parallel_workers": "1",
    "member_lookup_batch": "5000",
    "max_parse_sql_chars": "50000",
    "feature_support_bootstrap_n": "0",
    "feature_support_stability_weight": "0.15",
    "feature_support_adaptive_types": "G,A",
    "udf_gc_after_batch": "0",
    "materialize_parsed_delta": "0",
    "staging_catalog": "main",
    "staging_schema": "automated_uc_metric_views_staging",
    "staging_table_raw": "discovery_raw_history",
    "staging_table_filtered": "discovery_filtered_candidates",
    "staging_table_parsed": "discovery_parsed_unique",
    # Empty = system.information_schema; non-empty = that catalog’s information_schema (see README)
    "default_catalog": "",
    "default_schema": "",
    # Optional namespace to exclude from discovery mining after query parsing/source resolution.
    "skip_catalog": "",
    "skip_schema": "",
    # observed = load information_schema only for tables/views found in the filtered query subset.
    # broad = load the whole default/system information_schema scope.
    "metadata_scope_mode": "observed",
    "metadata_observed_fallback_max": "50000",
}

# Seeded in discovery_config but not sent as notebook widgets.
CONFIG_ONLY_DEFAULTS: dict[str, str] = {
    # Join cardinality guard before DDL (app/src/join_cardinality.py): strict | warn | off.
    "join_cardinality_check": "strict",
    "llm_temperature": "0.1",
    "llm_max_tokens": "4096",
    # HTTP timeout (seconds) for LLM requests (serving invocations or AI Gateway chat completions)
    "llm_timeout_sec": "300",
    "token_schema_version": "4",
    # Discovery job compute (Jobs API update + run_now); not notebook widgets
    "discovery_compute_mode": "serverless",
    "discovery_cluster_node_type_id": "",
    "discovery_existing_cluster_id": "",
    "discovery_num_workers": "8",
    # Materialization planner (app/src/materialization_planner.py): read volume floor, grain cap,
    # share of pattern weight to cover, and refreshes-per-day cap.
    "min_reads_per_day_for_materialization": "5",
    "max_materializations": "3",
    "materialization_coverage_target": "0.9",
    "max_refreshes_per_day": "6",
    # Adoption job (app/notebooks/refresh_mv_adoption.py): daily Quartz cron, UTC. Managed through
    # /api/config/adoption-schedule (not the generic config editor, see editable_config_keys).
    "adoption_schedule_cron": "0 0 6 * * ?",
    # Extra principals (comma-separated users or groups) granted SELECT on each created view.
    "consumer_principals": "",
}


# The run parameters a discovery pipeline keeps in its snapshot: every notebook parameter except the output and
# staging locations, which stay deployment-wide.
PIPELINE_SETTING_KEYS: tuple[str, ...] = tuple(key for key in NOTEBOOK_PARAM_DEFAULTS if is_pipeline_setting(key))


def pipeline_settings(values: Mapping[str, object]) -> dict[str, str]:
    """A complete pipeline snapshot: every pipeline setting key, with the given value or the notebook default."""
    out: dict[str, str] = {}
    for key in PIPELINE_SETTING_KEYS:
        raw = values.get(key)
        text = "" if raw is None else str(raw).strip()
        out[key] = text if text else NOTEBOOK_PARAM_DEFAULTS[key]
    return out


def pipeline_settings_diff(current: Mapping[str, object], snapshot: Mapping[str, object]) -> list[str]:
    """Pipeline setting keys whose value differs between the current settings and a pipeline snapshot.

    Both sides are completed with the notebook defaults first, so a key left empty on one side and set to its default
    on the other is not a difference.
    """
    left, right = pipeline_settings(current), pipeline_settings(snapshot)
    return [key for key in PIPELINE_SETTING_KEYS if left[key] != right[key]]


def editable_config_keys() -> set[str]:
    merged = dict(NOTEBOOK_PARAM_DEFAULTS)
    merged.update(CONFIG_ONLY_DEFAULTS)
    merged.pop("adoption_schedule_cron", None)
    return set(merged)


def adoption_notebook_params(*, run_tag: str, triggered_by: str, excluded_principals: str = "") -> dict[str, str]:
    """notebook_params for the adoption job (app trigger or discovery hand-off).

    The Lakebase endpoint and database come from the same env as discovery. The app's own
    service principal is always excluded from consumer counts; excluded_principals adds the
    identities of the jobs that read metric views for their own purposes (service principals only).
    discovery_job_id (DISCOVERY_JOB_ID) lets the adoption job exclude the discovery job's statements by job id.
    """
    lakebase_endpoint = (os.getenv("LAKEBASE_ENDPOINT") or "").strip()
    if not lakebase_endpoint:
        raise RuntimeError("LAKEBASE_ENDPOINT env var must be set from the Databricks Apps postgres resource.")
    app_principal = (os.getenv("DATABRICKS_CLIENT_ID") or "").strip()
    principals = [p.strip() for p in [app_principal, excluded_principals] if p and p.strip()]
    params = {
        "run_tag": run_tag,
        "triggered_by": triggered_by,
        "lakebase_endpoint": lakebase_endpoint,
        "lakebase_database": (os.getenv("PGDATABASE") or "databricks_postgres").strip(),
        "window_days": "30",
        "excluded_principals": ",".join(principals),
    }
    # Omitted when unbound, so the job's own base parameter (the bundle reference) still applies.
    discovery_job_id = (os.getenv("DISCOVERY_JOB_ID") or "").strip()
    if discovery_job_id.isdigit():
        params["discovery_job_id"] = discovery_job_id
    return params


def app_principal_ids_to_persist(cfg: dict[str, str]) -> tuple[str, str] | None:
    """(key, JSON value) to store in discovery_config when this app's principal is not on the list yet.

    Called when the app triggers discovery. Every principal the app has run under stays on the list, so
    discovery keeps excluding the probes of earlier deployments. None when nothing needs writing.
    """
    principal = (os.getenv("DATABRICKS_CLIENT_ID") or "").strip()
    stored = parse_app_principal_ids(cfg.get(APP_PRINCIPAL_IDS_CONFIG_KEY))
    if not principal or principal.lower() in {p.lower() for p in stored}:
        return None
    merged = merge_app_principal_ids(cfg.get(APP_PRINCIPAL_IDS_CONFIG_KEY), principal)
    return APP_PRINCIPAL_IDS_CONFIG_KEY, encode_app_principal_ids(merged)


# Adoption job id for runs the discovery job schedule starts (the app passes it to the runs it starts). Internal key:
# never editable, never returned by GET /config.
ADOPTION_JOB_ID_CONFIG_KEY = "adoption_job_id"


def deployment_config_rows(cfg: Mapping[str, str], job_ids: Iterable[object] = ()) -> list[tuple[str, str]]:
    """(key, value) rows to store so a scheduled discovery run has the wiring the app passes to the runs it starts.

    The adoption job id (statements of that job are not mined, and the run hands off to it), the app principals (their
    probes are not mined), and every discovery job id (the bundle job plus ``job_ids``, the pipeline jobs; statements
    of any of them are not mined or counted as consumer reads). Rows already stored with the same value are left out.
    """
    rows: list[tuple[str, str]] = []
    principal_row = app_principal_ids_to_persist(dict(cfg))
    if principal_row:
        rows.append(principal_row)
    adoption_job_id = (os.getenv("ADOPTION_JOB_ID") or "").strip()
    if adoption_job_id.isdigit() and cfg.get(ADOPTION_JOB_ID_CONFIG_KEY) != adoption_job_id:
        rows.append((ADOPTION_JOB_ID_CONFIG_KEY, adoption_job_id))
    stored = cfg.get(DISCOVERY_JOB_IDS_CONFIG_KEY)
    merged = merge_job_ids(stored, [os.getenv("DISCOVERY_JOB_ID") or "", *job_ids])
    if merged and merged != parse_job_ids(stored):
        rows.append((DISCOVERY_JOB_IDS_CONFIG_KEY, json.dumps(merged)))
    return rows


def notebook_params_from_config(
    cfg: Mapping[str, str],
    run_id: str,
    *,
    snapshot: Mapping[str, object] | None = None,
    pipeline_id: int | None = None,
) -> dict[str, str]:
    """Build notebook_params for jobs.run_now: the stored settings, the pipeline's snapshot over its own keys, run_id."""
    params: dict[str, str] = {"run_id": run_id}
    values: dict[str, object] = dict(cfg)
    if snapshot is not None:
        values.update(pipeline_settings(snapshot))
    for key, default in NOTEBOOK_PARAM_DEFAULTS.items():
        raw = values.get(key)
        if raw is None or str(raw).strip() == "":
            params[key] = default
        else:
            params[key] = str(raw).strip()
    lakebase_endpoint = (os.getenv("LAKEBASE_ENDPOINT") or "").strip()
    if not lakebase_endpoint:
        raise RuntimeError("LAKEBASE_ENDPOINT env var must be set from the Databricks Apps postgres resource.")
    params["lakebase_endpoint"] = lakebase_endpoint
    params["lakebase_database"] = (os.getenv("PGDATABASE") or "databricks_postgres").strip()
    # Optional: the adoption job runs at the end of discovery when this id is bound (ADOPTION_JOB_ID).
    params["adoption_job_id"] = (os.getenv("ADOPTION_JOB_ID") or "").strip()
    params["app_principal_id"] = (os.getenv("DATABRICKS_CLIENT_ID") or "").strip()
    if pipeline_id is not None:
        params["pipeline_id"] = str(pipeline_id)
    return params


def all_seed_defaults() -> dict[str, str]:
    """Merge notebook widget defaults and config-only keys for _seed_defaults_if_empty."""
    merged = dict(NOTEBOOK_PARAM_DEFAULTS)
    merged.update(CONFIG_ONLY_DEFAULTS)
    return merged
