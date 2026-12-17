"""Pydantic models for all API request/response types."""

from datetime import datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field

# --- Dashboard ---


class KpiData(BaseModel):
    total_mvs_active: int = 0
    total_candidates: int = 0
    active_candidates: int = 0
    covered_candidates: int = 0
    stale_candidates: int = 0
    estimated_monthly_savings_sec: float = 0.0
    discovery_pipeline_runs: int = 0
    avg_query_speedup: Optional[float] = None
    validation_pass_rate: Optional[float] = None
    total_patterns_found: int = 0
    last_run_at: Optional[datetime] = None
    unused_mvs: int = 0
    at_risk_mvs: int = 0


class TrendPoint(BaseModel):
    label: str
    value: float


class DashboardResponse(BaseModel):
    kpis: KpiData
    activity: List[Dict[str, Any]] = []
    candidates_per_run: List[TrendPoint] = []
    mv_status_breakdown: Dict[str, int] = {}


# --- Patterns ---


class PatternItem(BaseModel):
    id: int
    pattern_id: str
    feature_path: Any
    full_features: Any = None
    frequency: int
    avg_duration_sec: float
    compute_waste_sec: float
    impact_score: float
    complexity: float
    example_sql: Optional[str] = None
    created_at: Optional[datetime] = None
    candidate_state: str = "ACTIVE"
    last_seen_at: Optional[datetime] = None
    missed_run_count: int = 0
    covered_by_mv_status_id: Optional[int] = None
    suppression_reason: Optional[str] = None


class PatternsResponse(BaseModel):
    patterns: List[PatternItem]
    trie_json: Optional[Dict[str, Any]] = None
    total: int = 0


# --- MV Workflow ---


class MVStatusItem(BaseModel):
    id: int
    candidate_id: Optional[int] = None
    group_id: Optional[str] = None
    mv_name: str
    status: str
    ddl: str
    generation_type: str = "MV"
    error_message: Optional[str] = None
    created_at: Optional[datetime] = None
    refreshed_at: Optional[datetime] = None
    validated_at: Optional[datetime] = None
    finalized_at: Optional[datetime] = None
    deprecated_at: Optional[datetime] = None
    created_by: Optional[str] = None
    # True when the caller generated this view. Non-admins see created_by as null (identity hidden).
    is_owner: Optional[bool] = None
    usage_state: str = "UNKNOWN"
    rewrite_probe_status: Optional[str] = None
    rewrite_hit_rate: Optional[float] = None
    last_observed_query_at: Optional[datetime] = None


class MVListResponse(BaseModel):
    items: List[MVStatusItem]
    total: int = 0


# --- Settings ---


class ConfigItem(BaseModel):
    key: str
    value: str
    updated_at: Optional[datetime] = None
    updated_by: Optional[str] = None


class ConfigUpdateRequest(BaseModel):
    items: List[ConfigItem]


class ConfigResponse(BaseModel):
    items: List[ConfigItem]
    # Saved-but-allowed concerns (for example a broad consumer group). Empty on reads; never blocks a save.
    warnings: List[str] = []


# --- Pipeline ---


class PipelineRunRequest(BaseModel):
    """Optional overrides for compute. Omit fields to use Lakebase discovery_config."""

    compute_mode: Optional[str] = None
    """`serverless`, `new_cluster`, or `existing_cluster`. When omitted, `cluster_type` is used."""

    cluster_type: Optional[str] = None
    """`serverless` or a `node_type_id` for new_cluster."""

    existing_cluster_id: Optional[str] = None
    """Interactive cluster id when `compute_mode` is `existing_cluster`."""

    num_workers: Optional[int] = Field(default=None, ge=1, le=256)
    """Worker count for new_cluster (1–256)."""

    pipeline_id: Optional[int] = None
    """Discovery pipeline to run. When omitted, the Default pipeline."""
