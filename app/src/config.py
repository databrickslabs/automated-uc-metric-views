from dataclasses import dataclass
from typing import Optional


@dataclass
class DatabricksConfig:
    workspace_url: str
    token: str
    text_gen_endpoint: str = "databricks-claude-opus-5-5"
    llm_primary_mode: str = "gateway"
    # MLflow chat completions URL (AI Gateway). Empty/unset => fall back to serving.
    llm_gateway_url: Optional[str] = None
    llm_gateway_model: Optional[str] = None
    llm_gateway_workspace_id: Optional[str] = None
    warehouse_id: Optional[str] = None
    max_retries: int = 3
    retry_delay: float = 2.0
    timeout: int = 300
    temperature: float = 0.1
    max_tokens: int = 4096


@dataclass
class PipelineConfig:
    # Query extraction
    min_duration_sec: float = 10.0
    min_query_length: int = 100
    statement_types: tuple = ("SELECT",)
    execution_statuses: tuple = ("FINISHED",)
    compute_types: tuple = ("WAREHOUSE",)

    # Pattern filtering
    min_frequency: int = 3
    min_complexity: float = 2.0
    min_daily_compute_waste_sec: float = 100.0

    # FP-Tree construction
    min_support: int = 2

    # Output
    output_catalog: str = "main"
    output_schema: str = "metric_views"
