"""The migration rate counts every legacy statement in the window, a capped view is
partial, one statement is one read per view, and pipeline refreshes are not reads."""

from datetime import datetime, timedelta, timezone

import pytest

from src.adoption import (
    build_legacy_reads_sql,
    build_mv_reads_sql,
    classify_legacy_statements,
    migration_summary,
    normalize_read_rows,
    statements_by_mv,
    summarize_reads,
)

NOW = datetime(2026, 10, 23, 12, 0, tzinfo=timezone.utc)
MV = "main.metric_views.sales_mv"
SOURCES = ["main.sales.orders"]
FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
}
TEXT_A = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region"
TEXT_B = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region ORDER BY region"
TEXT_C = "SELECT SUM(amount) AS total FROM main.sales.orders"


def _coverage():
    return {
        "source_tables": SOURCES,
        "join_features": [],
        "dimensions": ["region"],
        "measures": ["SUM,amount"],
    }


def _legacy_row(text, count, *, table="main.sales.orders", distinct=1, entity_type=None):
    return {
        "source_table": table,
        "statement_text": text,
        "statement_count": count,
        "finished_count": count,
        "median_finished_ms": 100.0,
        "p95_finished_ms": 200.0,
        "entity_type": entity_type,
        "entity_metadata_json": None,
        "query_source_json": None,
        "distinct_texts": distinct,
    }


# --- rate over the full window -----------------------------------------------------------


def test_sixty_thousand_statements_over_three_texts_give_the_exact_rate():
    rows = [
        _legacy_row(TEXT_A, 20000, distinct=3),
        _legacy_row(TEXT_B, 20000, distinct=3),
        _legacy_row(TEXT_C, 20000, distinct=3),
    ]
    grouped, overflowed = statements_by_mv(rows, {MV: SOURCES})
    assert overflowed == set()
    classified = classify_legacy_statements(grouped[MV], mv_name=MV, field_map=FIELD_MAP, coverage=_coverage())
    assert classified["coverable"] == 60000
    # 60,000 legacy statements and 20,000 view reads: 20,000 / 80,000 = 0.25 migrated.
    summary = migration_summary(20000, {**classified, "truncated": False})
    assert summary["status"] == "measured"
    assert summary["migration_rate"] == pytest.approx(0.25)
    assert summary["legacy_remaining_30d"] == 60000


def test_more_distinct_texts_than_the_cap_is_partial_with_no_rate():
    rows = [_legacy_row(TEXT_A, 500, distinct=5001), _legacy_row(TEXT_B, 3, distinct=5001)]
    grouped, overflowed = statements_by_mv(rows, {MV: SOURCES}, per_mv_limit=5000)
    assert overflowed == {MV}
    classified = classify_legacy_statements(grouped[MV], mv_name=MV, field_map=FIELD_MAP, coverage=_coverage())
    classified["truncated"] = MV in overflowed
    summary = migration_summary(10, classified)
    assert summary["status"] == "partial"
    assert summary["migration_rate"] is None


def test_partial_is_reported_when_the_sql_cap_already_truncated_the_table():
    # The SQL keeps at most the cap per table; distinct_texts above it still marks the view.
    rows = [_legacy_row(TEXT_A, 9, distinct=5001)]
    _, overflowed = statements_by_mv(rows, {MV: SOURCES}, per_mv_limit=5000)
    assert overflowed == {MV}


def test_a_text_counted_per_view_uses_the_larger_count_of_its_tables():
    other = "main.sales.customers"
    rows = [
        _legacy_row(TEXT_A, 7, table="main.sales.orders"),
        _legacy_row(TEXT_A, 7, table=other),
    ]
    grouped, _ = statements_by_mv(rows, {MV: ["main.sales.orders", other]})
    assert [(e["statement_text"], e["statement_count"]) for e in grouped[MV]] == [(TEXT_A, 7)]


def test_weighted_latency_is_a_percentile_over_weighted_medians():
    rows = [_legacy_row(TEXT_A, 3), _legacy_row(TEXT_C, 1)]
    rows[0]["median_finished_ms"] = 100.0
    rows[1]["median_finished_ms"] = 500.0
    grouped, _ = statements_by_mv(rows, {MV: SOURCES})
    classified = classify_legacy_statements(grouped[MV], mv_name=MV, field_map=FIELD_MAP, coverage=_coverage())
    # Expanded list [100, 100, 100, 500]: the median interpolates between the 2nd and 3rd values.
    assert classified["legacy_p50_ms"] == pytest.approx(100.0)
    assert classified["legacy_p95_ms"] == pytest.approx(100.0 + (500.0 - 100.0) * 0.85)


# --- one read per (view, statement) -------------------------------------------------------


def test_lineage_rows_of_one_statement_count_as_one_read():
    rows = [
        {
            "mv_name": MV,
            "statement_id": "s-1",
            "read_time": (NOW - timedelta(hours=1)).isoformat(),
            "executed_by": "alice@example.com",
            "total_duration_ms": 10,
            "execution_status": "FINISHED",
        },
        {
            "mv_name": MV,
            "statement_id": "s-1",
            "read_time": (NOW - timedelta(hours=1)).isoformat(),
            "executed_by": "alice@example.com",
            "total_duration_ms": 10,
            "execution_status": "FINISHED",
        },
        {
            "mv_name": MV,
            "statement_id": "s-2",
            "read_time": (NOW - timedelta(hours=2)).isoformat(),
            "executed_by": "bob@example.com",
            "total_duration_ms": 10,
            "execution_status": "FINISHED",
        },
    ]
    out = summarize_reads(normalize_read_rows(rows), now=NOW)[MV.lower()]
    assert out["reads_30d"] == 2


# --- pipeline refreshes are not consumer or legacy reads ----------------------------------


def test_pipeline_lineage_reads_are_dropped_from_consumer_reads():
    rows = [
        {
            "mv_name": MV,
            "statement_id": "s-pipe",
            "read_time": (NOW - timedelta(hours=1)).isoformat(),
            "entity_type": "PIPELINE",
            "executed_by": "sp",
            "total_duration_ms": 10,
            "execution_status": "FINISHED",
        },
        {
            "mv_name": MV,
            "statement_id": "s-job",
            "read_time": (NOW - timedelta(hours=1)).isoformat(),
            "entity_type": "JOB",
            "executed_by": "sp",
            "total_duration_ms": 10,
            "execution_status": "FINISHED",
        },
    ]
    out = summarize_reads(normalize_read_rows(rows), now=NOW)[MV.lower()]
    assert out["reads_30d"] == 1


def test_lineage_sql_filters_pipeline_entities_for_views_and_legacy_reads():
    assert "NOT LIKE '%PIPELINE%'" in build_mv_reads_sql([MV])
    assert "NOT LIKE '%PIPELINE%'" in build_legacy_reads_sql(SOURCES)


# --- the re-validation rewrite may read only the view itself ------------------------------


def test_revalidation_gates_the_rewrite_before_running_it():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[2] / "app" / "notebooks" / "refresh_mv_adoption.py").read_text()
    assert 'reads_only_sources(rewrite["sql"], [row["mv_name"]])' in source
    assert source.index('reads_only_sources(rewrite["sql"]') < source.index("run_equivalence(spark_adapter, example")


def test_measure_is_allowed_but_other_unknown_functions_stay_refused():
    from src.adoption import reads_only_sources

    view = [MV]
    assert reads_only_sources(f"SELECT region, MEASURE(total) FROM {MV} GROUP BY ALL", view)
    assert not reads_only_sources(f"SELECT region, my_udf(total) FROM {MV}", view)
    assert not reads_only_sources("SELECT region, MEASURE(total) FROM main.sales.orders", view)
