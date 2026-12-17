from src.config import PipelineConfig
from tests.unit.pipeline_harness import QueryRecord, run_pipeline_local


def test_run_pipeline_local_skips_union_queries_during_mining():
    supported_sql = """
    SELECT region, SUM(amount) AS total
    FROM cat.sch.orders
    GROUP BY region
    """
    unsupported_union_sql = """
    SELECT region, SUM(amount) AS total
    FROM (
        SELECT region, amount FROM cat.sch.orders
        UNION ALL
        SELECT region, amount FROM cat.sch.returns
    ) combined
    GROUP BY region
    """
    queries = [
        QueryRecord(statement_text=supported_sql, total_duration_ms=60000, execution_duration_ms=60000),
        QueryRecord(statement_text=supported_sql, total_duration_ms=60000, execution_duration_ms=60000),
        QueryRecord(statement_text=unsupported_union_sql, total_duration_ms=60000, execution_duration_ms=60000),
    ]
    config = PipelineConfig(
        min_frequency=1,
        min_complexity=0.0,
        min_daily_compute_waste_sec=0.0,
        min_support=1,
    )

    result = run_pipeline_local(queries, config)

    assert result.stats["total_queries"] == 3
    assert result.stats["supported_queries"] == 2
    assert result.stats["unsupported_union_queries"] == 1
    assert result.stats["unique_patterns"] == 1
    assert result.top_patterns
    assert all("cat.sch.returns" not in feat for pattern in result.top_patterns for feat in pattern["path"])
