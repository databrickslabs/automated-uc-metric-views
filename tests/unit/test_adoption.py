from datetime import datetime, timedelta, timezone

import pytest

from src.adoption import (
    EVIDENCE_FALLBACK,
    EVIDENCE_LINEAGE,
    USAGE_ACTIVE,
    USAGE_AT_RISK,
    USAGE_NEW,
    USAGE_REGRESSED,
    USAGE_UNKNOWN,
    USAGE_UNUSED,
    SparkStatementAdapter,
    build_legacy_reads_sql,
    build_mv_reads_fallback_sql,
    build_mv_reads_sql,
    build_statement_text_sql,
    classify_legacy_statements,
    consumer_kind,
    daily_rollups,
    expected_plan_names,
    first_read_p10_hour,
    health_from_describe,
    is_service_principal_identity,
    legacy_coverage_features,
    migration_summary,
    normalize_read_rows,
    parse_pipeline_id,
    reads_only_sources,
    revalidation_due,
    revalidation_record,
    revalidation_result,
    schedule_drift,
    served_share,
    statements_by_mv,
    summarize_reads,
    usage_state_for,
    validated_fqn,
)
from src.validation_engine import MATCH, MISMATCH

NOW = datetime(2026, 10, 23, 12, 0, tzinfo=timezone.utc)
MV = "main.metric_views.sales_mv"

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
}
LEGACY_SQL = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region"


def _read(
    mv=MV,
    *,
    at=NOW - timedelta(hours=1),
    statement="s1",
    user="alice@example.com",
    duration=120.0,
    status="FINISHED",
    entity_metadata=None,
    query_source=None,
):
    return {
        "mv_name": mv,
        "statement_id": statement,
        "read_time": at.isoformat(),
        "entity_type": None,
        "entity_metadata_json": entity_metadata,
        "executed_by": user,
        "total_duration_ms": duration,
        "execution_status": status,
        "query_source_json": query_source,
    }


# ---------------------------------------------------------------------------
# SQL builders
# ---------------------------------------------------------------------------


def test_validated_fqn_accepts_three_part_names_only():
    assert validated_fqn("main.metric_views.sales_mv") == "main.metric_views.sales_mv"
    for bad in ("sales_mv", "main.sales.mv; DROP TABLE x", "main.`s`.mv", "a.b.c.d", ""):
        with pytest.raises(ValueError):
            validated_fqn(bad)


def test_mv_reads_sql_filters_on_metric_view_lineage_and_exclusions():
    sql = build_mv_reads_sql(
        [MV, "main.metric_views.other_mv"],
        window_days=30,
        excluded_principals=["app-sp-id", "Job-Identity@example.com"],
        excluded_statement_ids=["stmt-app-1"],
    )
    assert "l.source_type = 'METRIC_VIEW'" in sql
    assert "l.direct_access = true" in sql
    assert "l.target_table_full_name IS NULL" in sql
    assert "l.source_table_full_name IN ('main.metric_views.other_mv', 'main.metric_views.sales_mv')" in sql
    assert "l.event_date >= date_sub(current_date(), 30)" in sql
    assert "ON q.statement_id = l.statement_id" in sql
    assert "'app-sp-id'" in sql and "'job-identity@example.com'" in sql
    assert "l.statement_id NOT IN ('stmt-app-1')" in sql


def test_mv_reads_sql_escapes_literals_and_rejects_bad_names():
    with pytest.raises(ValueError):
        build_mv_reads_sql([])
    with pytest.raises(ValueError):
        build_mv_reads_sql(["main.s.x'); DROP TABLE y; --"])
    sql = build_mv_reads_sql([MV], excluded_principals=["o'brien@example.com"])
    assert "'o''brien@example.com'" in sql


def test_fallback_sql_matches_full_name_with_word_boundaries():
    sql = build_mv_reads_fallback_sql(MV, excluded_principals=["app-sp"], excluded_statement_ids=["s9"])
    assert "system.query.history" in sql
    # The pattern is a regexp on the full three-part name, dots as character classes.
    assert "main[.]metric_views[.]sales_mv" in sql
    assert "(^|[^a-z0-9_.`])" in sql
    assert "($|[^a-z0-9_`])" in sql
    assert "'app-sp'" in sql
    assert "q.statement_id NOT IN ('s9')" in sql
    assert "'main.metric_views.sales_mv' AS mv_name" in sql


def test_fallback_sql_does_not_use_the_short_name():
    sql = build_mv_reads_fallback_sql("main.metric_views.sales_mv")
    assert "sales_mv" in sql
    assert "LIKE '%sales_mv%'" not in sql
    assert "'%" not in sql


def test_legacy_reads_sql_aggregates_texts_over_the_window_and_caps_per_table():
    sql = build_legacy_reads_sql(["main.sales.orders"], per_table_limit=5000, excluded_principals=["app"])
    assert "l.source_type = 'TABLE'" in sql
    # Counted per (table, text) over the whole window; the cap keeps the most frequent texts.
    assert "COUNT(DISTINCT statement_id) AS statement_count" in sql
    assert "GROUP BY source_table, statement_text" in sql
    assert "PARTITION BY source_table ORDER BY statement_count DESC, statement_text) <= 5000" in sql
    assert "COUNT(*) OVER (PARTITION BY source_table) AS distinct_texts" in sql
    assert "LEFT(q.statement_text, 20000) AS statement_text" in sql
    assert "'app'" in sql
    # Pipeline materialization reads are not legacy reads.
    assert "NOT LIKE '%PIPELINE%'" in sql


def test_statement_text_sql_and_empty_inputs():
    sql = build_statement_text_sql(["b", "a", "a"])
    assert "statement_id IN ('a', 'b')" in sql
    with pytest.raises(ValueError):
        build_statement_text_sql([])


# ---------------------------------------------------------------------------
# Consumers, rollups, summaries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "payload,expected",
    [
        ('{"job_info": {"job_id": "1"}}', "job"),
        ('{"dashboard_id": "d1"}', "dashboard"),
        ('{"legacy_dashboard_id": "d0"}', "dashboard"),
        ('{"notebook_id": "n1"}', "notebook"),
        ('{"sql_query_id": "q1"}', "sql_query"),
        ('{"genie_space_id": "g1"}', "genie_space"),
        ('{"alert_id": "a1"}', "alert"),
        ('{"dlt_pipeline_info": {"dlt_pipeline_id": "p"}}', "pipeline"),
        (None, "other"),
        ("{}", "other"),
    ],
)
def test_consumer_kind_from_entity_metadata(payload, expected):
    assert consumer_kind(payload) == expected


def test_consumer_kind_falls_back_to_query_source_then_entity_type():
    assert consumer_kind(None, '{"dashboard_id": "d1"}') == "dashboard"
    assert consumer_kind(None, None, "DASHBOARD_V3") == "dashboard"
    assert consumer_kind(None, None, "JOB_RUN") == "job"


def test_normalize_read_rows_types_time_user_and_status():
    rows = normalize_read_rows(
        [
            _read(entity_metadata='{"job_info": {"job_id": "9"}}', user="Alice@Example.com"),
            _read(statement="s2", status="FAILED", duration=None),
            {"mv_name": MV, "statement_id": "x", "read_time": None},  # dropped: no time
        ]
    )
    assert len(rows) == 2
    assert rows[0]["consumer"] == "job"
    assert rows[0]["finished"] is True
    assert rows[0]["mv_name"] == MV.lower()
    assert rows[1]["finished"] is False
    assert rows[0]["user"] == rows[1]["user"]  # same identity, case-insensitively
    assert len(rows[0]["user"]) == 10


def test_daily_rollups_count_users_consumers_and_percentiles():
    base = NOW - timedelta(hours=2)
    reads = normalize_read_rows(
        [
            _read(statement="a", at=base, user="u1", duration=100.0, entity_metadata='{"dashboard_id": "d"}'),
            _read(statement="b", at=base + timedelta(minutes=5), user="u2", duration=300.0),
            _read(
                statement="c",
                at=base + timedelta(minutes=9),
                user="u1",
                duration=200.0,
                entity_metadata='{"job_info": {"job_id": "1"}}',
            ),
        ]
    )
    day = base.date().isoformat()
    rollup = daily_rollups(reads)[(MV.lower(), day)]
    assert rollup["queries"] == 3
    assert rollup["distinct_users"] == 2
    assert rollup["consumers"] == {"dashboard": 1, "job": 1, "other": 1}
    assert rollup["p50_ms"] == 200.0
    assert rollup["p95_ms"] == pytest.approx(290.0)


def test_summarize_reads_windows_and_latency_use_finished_only():
    reads = normalize_read_rows(
        [
            _read(statement="recent", at=NOW - timedelta(days=1), duration=50.0),
            _read(statement="older", at=NOW - timedelta(days=20), duration=500.0, user="bob@example.com"),
            _read(statement="failed", at=NOW - timedelta(days=2), status="FAILED", duration=9999.0),
            _read(statement="ancient", at=NOW - timedelta(days=45), duration=1.0),
        ]
    )
    out = summarize_reads(reads, now=NOW)[MV.lower()]
    assert out["reads_7d"] == 2
    assert out["reads_30d"] == 3
    assert out["distinct_users_30d"] >= 2
    assert out["mv_p50_ms"] == pytest.approx(275.0)  # median of the two FINISHED reads (50, 500)
    assert out["mv_p95_ms"] is not None and out["mv_p95_ms"] < 9999.0
    assert len(out["hour_histogram"]) == 24 and sum(out["hour_histogram"]) == 3
    assert out["last_read_at"] is not None
    assert "failed" not in out["sample_statement_ids"]


def test_first_read_p10_hour_uses_earliest_read_per_day():
    reads = normalize_read_rows(
        [
            _read(statement=f"s{i}", at=datetime(2026, 10, d, h, 0, tzinfo=timezone.utc))
            for i, (d, h) in enumerate([(20, 8), (20, 9), (21, 7), (21, 12), (22, 6)])
        ]
    )
    assert first_read_p10_hour(reads, MV.lower()) == pytest.approx(6.2, abs=0.01)


# ---------------------------------------------------------------------------
# Usage state transitions
# ---------------------------------------------------------------------------


def _state(**kwargs):
    base = dict(
        current="NEW",
        finalized_at=NOW - timedelta(days=3),
        now=NOW,
        reads_7d=0,
        reads_30d=0,
        regressed=None,
        evidence_source=EVIDENCE_LINEAGE,
    )
    base.update(kwargs)
    return usage_state_for(**base)


def test_usage_state_new_when_finalized_recently_and_no_reads():
    assert _state(finalized_at=NOW - timedelta(days=3)) == USAGE_NEW


def test_usage_state_active_with_a_read_in_seven_days():
    assert _state(reads_7d=1, reads_30d=1, finalized_at=NOW - timedelta(days=90)) == USAGE_ACTIVE


def test_usage_state_at_risk_with_reads_only_in_thirty_days():
    assert _state(reads_7d=0, reads_30d=4, finalized_at=NOW - timedelta(days=90)) == USAGE_AT_RISK


def test_usage_state_at_risk_when_finalized_seven_to_thirty_days_with_no_reads():
    assert _state(finalized_at=NOW - timedelta(days=10)) == USAGE_AT_RISK
    assert _state(finalized_at=NOW - timedelta(days=30)) == USAGE_AT_RISK


def test_usage_state_unused_after_thirty_days_without_reads():
    assert _state(finalized_at=NOW - timedelta(days=31)) == USAGE_UNUSED


def test_usage_state_regressed_when_revalidation_mismatches_and_clears_on_match():
    assert _state(reads_7d=5, reads_30d=5, regressed=True) == USAGE_REGRESSED
    recent = NOW - timedelta(days=2)
    assert (
        _state(current=USAGE_REGRESSED, reads_7d=5, reads_30d=5, regressed=None, mismatch_at=recent) == USAGE_REGRESSED
    )
    assert _state(current=USAGE_REGRESSED, reads_7d=5, reads_30d=5, regressed=False) == USAGE_ACTIVE


def test_regressed_moves_to_unknown_when_no_recheck_has_run_for_seven_days():
    stale = NOW - timedelta(days=8)
    assert _state(current=USAGE_REGRESSED, reads_7d=5, reads_30d=5, regressed=None, mismatch_at=stale) == USAGE_UNKNOWN
    # A REGRESSED row with no timestamp cannot prove it is recent, so it is not kept as REGRESSED.
    assert _state(current=USAGE_REGRESSED, reads_7d=5, reads_30d=5, regressed=None) == USAGE_UNKNOWN
    # UNKNOWN stays while the mismatch is stale and unconfirmed, and a MATCH clears it.
    assert _state(current=USAGE_UNKNOWN, reads_7d=5, reads_30d=5, regressed=None, mismatch_at=stale) == USAGE_UNKNOWN
    assert _state(current=USAGE_UNKNOWN, reads_7d=5, reads_30d=5, regressed=False, mismatch_at=stale) == USAGE_ACTIVE
    # A later MISMATCH sets REGRESSED again.
    assert _state(current=USAGE_UNKNOWN, reads_7d=5, reads_30d=5, regressed=True, mismatch_at=NOW) == USAGE_REGRESSED


def test_revalidation_record_keeps_mismatch_time_across_inconclusive_rechecks():
    earlier = (NOW - timedelta(days=3)).isoformat()
    now_iso = NOW.isoformat()
    mismatch = revalidation_record(checked_at=earlier, outcome=MISMATCH, reason="rows differ")
    assert mismatch["mismatch_at"] == earlier
    # Re-check cannot run: the previous mismatch time carries forward, so REGRESSED can age out.
    skipped = revalidation_record(checked_at=now_iso, outcome=None, reason="not re-checked", previous=mismatch)
    assert skipped["mismatch_at"] == earlier and skipped["outcome"] is None
    # A MATCH clears the mismatch time.
    matched = revalidation_record(checked_at=now_iso, outcome=MATCH, reason=None, previous=skipped)
    assert "mismatch_at" not in matched
    # A fresh MISMATCH moves the time forward.
    again = revalidation_record(checked_at=now_iso, outcome=MISMATCH, reason="rows differ", previous=mismatch)
    assert again["mismatch_at"] == now_iso


def test_usage_state_unknown_without_evidence_source():
    assert _state(evidence_source=None, reads_7d=3) == USAGE_UNKNOWN
    assert _state(finalized_at=None) == USAGE_UNKNOWN


def test_usage_state_fallback_evidence_is_still_a_state():
    assert _state(evidence_source=EVIDENCE_FALLBACK, reads_7d=1) == USAGE_ACTIVE


def test_revalidation_mapping_and_due_rule():
    assert revalidation_result(MISMATCH) is True
    assert revalidation_result(MATCH) is False
    assert revalidation_result("ERROR") is None
    assert revalidation_due(None, NOW) is True
    assert revalidation_due((NOW - timedelta(days=8)).replace(tzinfo=None).isoformat(), NOW) is True
    assert revalidation_due((NOW - timedelta(days=2)).replace(tzinfo=None).isoformat(), NOW) is False


# ---------------------------------------------------------------------------
# Migration
# ---------------------------------------------------------------------------


def _coverage():
    feats = legacy_coverage_features(LEGACY_SQL)
    return {
        "source_tables": feats["tables"],
        "join_features": feats["joins"],
        "dimensions": feats["dimensions"],
        "measures": feats["measures"],
    }


def test_legacy_coverage_features_use_the_snapshot_token_format():
    feats = legacy_coverage_features(LEGACY_SQL)
    assert feats["tables"] == ["main.sales.orders"]
    assert feats["dimensions"] == ["region"]
    assert feats["measures"] == ["SUM,amount"]
    assert legacy_coverage_features("this is not sql (((") is None


def test_classify_counts_coverable_and_rewrites_each_fingerprint_once():
    statements = [
        {
            "statement_id": "1",
            "statement_text": LEGACY_SQL,
            "consumer": "dashboard",
            "duration_ms": 400.0,
            "finished": True,
        },
        {
            "statement_id": "2",
            "statement_text": LEGACY_SQL,
            "consumer": "dashboard",
            "duration_ms": 600.0,
            "finished": True,
        },
        {"statement_id": "3", "statement_text": LEGACY_SQL, "consumer": "job", "duration_ms": 800.0, "finished": True},
    ]
    out = classify_legacy_statements(statements, mv_name=MV, field_map=FIELD_MAP, coverage=_coverage())
    assert out["coverable"] == 3
    assert out["not_coverable"] == 0
    assert len(out["by_fingerprint"]) == 1
    entry = next(iter(out["by_fingerprint"].values()))
    assert entry["count"] == 3
    assert entry["rewritten_sql"].startswith(
        "SELECT region, MEASURE(total_amount) AS total FROM main.metric_views.sales_mv"
    )
    assert out["legacy_p50_ms"] == 600.0


def test_classify_separates_not_coverable_and_masked_and_unparseable():
    other_table = "SELECT region, SUM(amount) AS total FROM main.sales.returns GROUP BY region"
    statements = [
        {"statement_text": other_table, "consumer": "user", "finished": True, "duration_ms": 10.0},
        {"statement_text": "<REDACTED>", "consumer": "user", "finished": True, "duration_ms": 10.0},
        {"statement_text": None, "consumer": "user"},
        {"statement_text": "SELECT ((( broken", "consumer": "user"},
        {"statement_text": LEGACY_SQL, "consumer": "user", "finished": True, "duration_ms": 50.0},
    ]
    out = classify_legacy_statements(statements, mv_name=MV, field_map=FIELD_MAP, coverage=_coverage())
    assert out["coverable"] == 1
    assert out["not_coverable"] == 1
    assert out["unknown"] == 2
    assert out["unparseable"] == 1


def test_classify_reports_why_a_coverable_statement_has_no_rewrite():
    distinct = "SELECT DISTINCT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region"
    statements = [{"statement_text": distinct, "consumer": "job", "finished": True, "duration_ms": 5.0}]
    out = classify_legacy_statements(statements, mv_name=MV, field_map=FIELD_MAP, coverage=_coverage())
    entry = next(iter(out["by_fingerprint"].values()))
    assert entry["rewritten_sql"] is None
    assert "DISTINCT" in entry["rewrite_reason"]


def test_migration_rate_is_mv_reads_over_mv_reads_plus_coverable_legacy():
    classified = {"coverable": 3, "unknown": 0, "by_fingerprint": {}, "legacy_p50_ms": 500.0, "legacy_p95_ms": 900.0}
    out = migration_summary(mv_reads_30d=9, classified=classified)
    assert out["migration_rate"] == pytest.approx(0.75)
    assert out["status"] == "measured"
    assert out["legacy_remaining_30d"] == 3


def test_migration_is_unknown_when_only_masked_text_exists_but_reads_still_count():
    out = migration_summary(mv_reads_30d=12, classified={"coverable": 0, "unknown": 40, "by_fingerprint": {}})
    assert out["status"] == "unknown"
    assert out["migration_rate"] is None
    assert out["mv_reads_30d"] == 12
    assert out["legacy_unknown_30d"] == 40


def test_migration_no_data_and_rate_edge_cases():
    out = migration_summary(mv_reads_30d=0, classified={"coverable": 0, "unknown": 0, "by_fingerprint": {}})
    assert out["status"] == "no_data" and out["migration_rate"] is None
    only_mv = migration_summary(mv_reads_30d=4, classified={"coverable": 0, "unknown": 0, "by_fingerprint": {}})
    assert only_mv["migration_rate"] == 1.0


def test_top_legacy_consumers_are_ranked_and_other_becomes_user():
    by_fp = {
        "fp1": {
            "count": 2,
            "consumers": {"dashboard": 2},
            "original_sql": "A",
            "rewritten_sql": "RA",
            "rewrite_reason": None,
        },
        "fp2": {
            "count": 5,
            "consumers": {"other": 5},
            "original_sql": "B",
            "rewritten_sql": None,
            "rewrite_reason": "no",
        },
    }
    out = migration_summary(1, {"coverable": 7, "unknown": 0, "by_fingerprint": by_fp})
    assert [t["consumer"] for t in out["top_legacy"]] == ["user", "dashboard"]
    assert out["top_legacy"][0]["count"] == 5


def test_statements_by_mv_follows_source_tables_and_skips_pipelines():
    rows = [
        {
            "source_table": "main.sales.orders",
            "statement_text": "SELECT 1",
            "statement_count": 4,
            "finished_count": 4,
            "median_finished_ms": 1.0,
            "p95_finished_ms": 2.0,
            "distinct_texts": 1,
        },
        {
            "source_table": "main.sales.orders",
            "statement_text": "SELECT 9",
            "statement_count": 2,
            "finished_count": 0,
            "distinct_texts": 1,
            "entity_type": "PIPELINE",
        },
        {"source_table": "main.other.t", "statement_text": "SELECT 7", "statement_count": 1, "distinct_texts": 1},
    ]
    grouped, overflowed = statements_by_mv(rows, {MV: ["main.sales.orders"], "main.x.y": ["main.other.t"]})
    assert [e["statement_text"] for e in grouped[MV]] == ["SELECT 1"]
    assert grouped[MV][0]["statement_count"] == 4
    assert [e["statement_text"] for e in grouped["main.x.y"]] == ["SELECT 7"]
    assert overflowed == set()


def test_statements_by_mv_flags_a_view_whose_texts_exceed_the_cap():
    rows = [
        {
            "source_table": "main.sales.orders",
            "statement_text": f"SELECT {i}",
            "statement_count": 1,
            "distinct_texts": 6000,
        }
        for i in range(3)
    ]
    _, overflowed = statements_by_mv(rows, {MV: ["main.sales.orders"]}, per_mv_limit=5000)
    assert overflowed == {MV}


# ---------------------------------------------------------------------------
# Materialization health, served share, schedule drift
# ---------------------------------------------------------------------------

PIPELINE = "9f8e7d6c-5b4a-4321-8765-0fedcba98765"


def test_parse_pipeline_id_reads_the_exact_pipeline_uuid_from_describe_rows():
    rows = [
        ("# Refresh Information", "", ""),
        ("Latest Refresh Status", "Succeeded", ""),
        ("Latest Refresh", f"https://ws.example.com/#joblist/pipelines/{PIPELINE}/updates/abc", ""),
        ("Refresh Schedule", "EVERY 6 HOURS", ""),
    ]
    assert parse_pipeline_id(rows) == PIPELINE
    assert parse_pipeline_id([("Owner", "x", "")]) is None


def test_health_from_describe_reports_status_time_schedule_and_pipeline():
    rows = [
        ("# Refresh Information", "", ""),
        ("Latest Refresh Status", "Succeeded", ""),
        ("Latest Refresh", "2026-10-23T05:00:00Z", ""),
        ("Refresh Schedule", "EVERY 6 HOURS", ""),
        ("Pipeline Link", f"https://ws/#joblist/pipelines/{PIPELINE}", ""),
    ]
    out = health_from_describe(rows)
    assert out == {
        "status": "Succeeded",
        "time": "2026-10-23T05:00:00Z",
        "schedule": "EVERY 6 HOURS",
        "pipeline_id": PIPELINE,
    }


def test_served_share_counts_plans_that_read_a_materialization():
    marker = "__materialization_mat_abc123___metric_view_mat_"
    served_plan = f"Scan {marker.replace('abc123', 'grain_1')} ..."
    base_plan = "Scan main.sales.orders"
    out = served_share([served_plan, base_plan, base_plan, ""], ["grain_1"])
    assert out == {"sampled": 3, "served_pct": pytest.approx(33.3, abs=0.1)}
    assert served_share([], []) == {"sampled": 0, "served_pct": None}


def test_expected_plan_names_reads_the_materialization_block():
    plan = {"materialization": {"materialized_views": [{"name": "grain_1"}, {"name": "grain_2"}]}}
    assert expected_plan_names(plan) == ["grain_1", "grain_2"]
    assert expected_plan_names(None) == []


def _hist(hours):
    h = [0] * 24
    for hour, count in hours.items():
        h[hour] = count
    return h


def test_schedule_drift_detects_a_stale_cadence_against_read_peaks_for_fast_sources():
    fresh = {
        "main.sales.orders": {
            "status": "ok",
            "median_gap_hours": 2.0,
            "p90_update_hour_utc": 5.0,
            "typical_update_hour_utc": 4.0,
        }
    }
    hist = _hist({9: 40, 10: 50, 11: 45, 15: 40, 16: 42})
    out = schedule_drift("EVERY 6 HOURS", hour_histogram=hist, freshness=fresh)
    assert out["rule"] == "fast_source_read_peaks"
    assert out["recommended"] == "CRON '0 0 8,14 * * ?' AT TIME ZONE 'UTC'"
    assert out["drift"] is True
    assert out["rationale"]


def test_schedule_drift_is_false_when_configured_matches_recommendation():
    fresh = {
        "main.sales.orders": {
            "status": "ok",
            "median_gap_hours": 2.0,
            "p90_update_hour_utc": 5.0,
            "typical_update_hour_utc": 4.0,
        }
    }
    hist = _hist({9: 40, 10: 50, 11: 45})
    rec = schedule_drift("manual", hour_histogram=hist, freshness=fresh)["recommended"]
    out = schedule_drift(rec, hour_histogram=hist, freshness=fresh)
    assert out["drift"] is False


def test_schedule_drift_unknown_without_configured_schedule_and_daily_rule_for_slow_sources():
    slow = {
        "main.sales.orders": {
            "status": "ok",
            "median_gap_hours": 48.0,
            "p90_update_hour_utc": 3.0,
            "typical_update_hour_utc": 2.0,
        }
    }
    out = schedule_drift(None, hour_histogram=_hist({12: 5}), freshness=slow)
    assert out["drift"] is None
    assert out["rule"] == "slow_source_daily"
    assert out["recommended"].startswith("CRON '0 30 3 * * ?'")


# ---------------------------------------------------------------------------
# Spark adapter for the comparator
# ---------------------------------------------------------------------------


class _Field:
    def __init__(self, name, type_name):
        self.name = name
        self.dataType = type("T", (), {"typeName": staticmethod(lambda t=type_name: t)})()


class _Frame:
    def __init__(self, rows, fields):
        self._rows = rows
        self.schema = type("S", (), {"fields": fields})()

    def limit(self, n):
        return _Frame(self._rows[:n], self.schema.fields)

    def collect(self):
        return [tuple(r) for r in self._rows]


class _Spark:
    def __init__(self):
        self.sqls = []

    def sql(self, text):
        self.sqls.append(text)
        # The marker is a leading comment; Spark reads past it, so the fake does too.
        if text.removeprefix("/* aumv:probe */ ").startswith("DESCRIBE HISTORY"):
            return _Frame([(7, "t")], [])
        return _Frame([("east", 1.5), ("west", None)], [_Field("region", "string"), _Field("total", "double")])


def test_spark_adapter_matches_the_statement_api_result_shape():
    adapter = SparkStatementAdapter(_Spark())
    result = adapter.execute("SELECT 1", row_limit=10)
    cols = result["manifest"]["schema"]["columns"]
    assert [c["name"] for c in cols] == ["region", "total"]
    assert cols[0]["type_name"] == "STRING"
    assert cols[1]["type_name"] == "DOUBLE"
    assert result["result"]["data_array"] == [["east", 1.5], ["west", None]]
    assert adapter.get_table_version("main.sales.orders") == 7


# ---------------------------------------------------------------------------
# Fail-closed read gate: what a mined statement may read before EXPLAIN or re-validation
# ---------------------------------------------------------------------------

SOURCES = ["main.sales.orders", "main.sales.customers"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT region FROM main.sales.orders",
        "WITH x AS (SELECT * FROM main.sales.orders) SELECT * FROM x",
        "SELECT * FROM (SELECT region FROM main.sales.orders) s",
        "SELECT * FROM main.sales.orders o JOIN main.sales.customers c ON o.id = c.id",
    ],
)
def test_reads_only_sources_allows_the_views_own_tables_and_ctes(sql):
    assert reads_only_sources(sql, SOURCES) is True


@pytest.mark.parametrize(
    "sql",
    [
        # table-valued function in FROM
        "SELECT * FROM read_files('/Volumes/main/raw/landing')",
        "SELECT * FROM main.sales.orders o JOIN read_files('s3://bucket/x') f ON 1 = 1",
        # http_request in WHERE
        "SELECT * FROM main.sales.orders WHERE http_request('GET', 'https://example.com') IS NOT NULL",
        # ai_query in the projection
        "SELECT ai_query('endpoint', region) AS answer FROM main.sales.orders",
        # lateral table-valued function
        "SELECT * FROM main.sales.orders LATERAL VIEW explode(array(1, 2)) t AS x",
        "SELECT * FROM main.sales.orders, LATERAL (SELECT 1 AS a) s",
        # a table the view does not read, in FROM, in a subquery, and in a CTE body
        "SELECT * FROM main.finance.salaries",
        "SELECT * FROM main.sales.orders WHERE region IN (SELECT r FROM main.finance.salaries)",
        "WITH t AS (SELECT * FROM main.finance.salaries) SELECT * FROM t",
        # unqualified names, VALUES and range() are not allowed
        "SELECT * FROM orders",
        "SELECT * FROM VALUES (1) AS v(a)",
        "SELECT * FROM range(10)",
    ],
)
def test_reads_only_sources_refuses_external_reads_and_foreign_tables(sql):
    assert reads_only_sources(sql, SOURCES) is False


def test_reads_only_sources_refuses_when_no_source_list_or_not_a_query():
    assert reads_only_sources("SELECT * FROM main.sales.orders", []) is False
    assert reads_only_sources("DELETE FROM main.sales.orders", SOURCES) is False
    assert reads_only_sources("SELECT 1; SELECT 2", SOURCES) is False


# ---------------------------------------------------------------------------
# statements_by_mv: a statement that reads two sources of one view counts once
# ---------------------------------------------------------------------------


def test_statement_reading_two_sources_of_one_view_counts_once():
    rows = [
        {"source_table": "main.sales.orders", "statement_text": "SELECT 1", "statement_count": 3, "distinct_texts": 1},
        {
            "source_table": "main.sales.customers",
            "statement_text": "SELECT 1",
            "statement_count": 3,
            "distinct_texts": 1,
        },
        {"source_table": "main.sales.orders", "statement_text": "SELECT 2", "statement_count": 1, "distinct_texts": 2},
    ]
    grouped, _ = statements_by_mv(rows, {MV: SOURCES})
    counts = {e["statement_text"]: e["statement_count"] for e in grouped[MV]}
    assert counts == {"SELECT 1": 3, "SELECT 2": 1}


# ---------------------------------------------------------------------------
# Excluded statement ids go to a temp view (no unbounded NOT IN list)
# ---------------------------------------------------------------------------


def test_excluded_statement_view_builds_a_correlated_anti_join_not_an_in_list():
    sql = build_mv_reads_sql(
        [MV],
        excluded_statement_ids=["a", "b"],
        excluded_statement_view="aumv_excluded_statement_ids",
    )
    assert "NOT EXISTS (SELECT 1 FROM aumv_excluded_statement_ids AS excluded" in sql
    assert "NOT IN" not in sql
    assert "'a'" not in sql


def test_excluded_statement_view_name_is_validated():
    with pytest.raises(ValueError):
        build_mv_reads_sql([MV], excluded_statement_view="x; DROP TABLE y")


@pytest.mark.parametrize(
    "builder",
    [
        lambda **kw: build_mv_reads_sql([MV], **kw),
        lambda **kw: build_mv_reads_fallback_sql(MV, **kw),
        lambda **kw: build_legacy_reads_sql(["main.sales.orders"], **kw),
    ],
)
def test_excluded_job_ids_filter_on_query_source_job_id_in_every_reads_builder(builder):
    sql = builder(excluded_job_ids=["123", "456"])
    assert "AND COALESCE(CAST(q.query_source.job_info.job_id AS STRING), '') NOT IN ('123', '456')" in sql
    assert builder().count("query_source.job_info.job_id") == 0


def test_excluded_job_ids_reject_anything_but_digits():
    for bad in ["12a", "1; DROP TABLE y", "-1", "1.5", "²"]:
        with pytest.raises(ValueError):
            build_mv_reads_sql([MV], excluded_job_ids=[bad])
    # Blank entries are dropped, not refused.
    assert "job_info" not in build_mv_reads_sql([MV], excluded_job_ids=["", "  "])


def test_service_principal_identity_is_a_uuid_or_has_no_at_sign():
    assert is_service_principal_identity("3f2a9c1e-7b4d-4e8a-9c2f-1a2b3c4d5e6f") is True
    assert is_service_principal_identity("app-sp-name") is True
    assert is_service_principal_identity("deployer@example.com") is False
    assert is_service_principal_identity("Job-Identity@example.com") is False
    assert is_service_principal_identity("") is False
    assert is_service_principal_identity(None) is False


@pytest.mark.parametrize(
    "sql",
    [
        # A qualified call names some other function that happens to end in measure.
        "SELECT evil.steal.measure(total) FROM main.sales.orders",
        "SELECT main.default.measure(total) FROM main.sales.orders",
        "SELECT s.measure(total) FROM main.sales.orders",
        # Any other qualified built-in call is refused too.
        "SELECT main.default.abs(total) FROM main.sales.orders",
    ],
)
def test_qualified_function_calls_are_refused_even_when_named_measure(sql):
    assert reads_only_sources(sql, SOURCES) is False


def test_unqualified_measure_call_is_allowed_on_a_listed_source():
    assert reads_only_sources("SELECT MEASURE(total) FROM main.sales.orders", SOURCES) is True


def test_migration_rewrites_use_the_same_catalog_columns_as_validate(monkeypatch):
    import src.adoption as adoption_module

    seen = []

    def fake_rewrite(sql, mv_name, field_map, catalog_columns=None, view_scope=None):
        seen.append(catalog_columns)
        return {"outcome": "NOT_COVERED", "reason": "stub"}

    monkeypatch.setattr(adoption_module, "rewrite_example", fake_rewrite)
    catalog = {"main.sales.orders": {"region", "amount"}}
    statements = [{"statement_text": "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region"}]
    classify_legacy_statements(
        statements,
        mv_name=MV,
        field_map=FIELD_MAP,
        coverage=_coverage(),
        catalog_columns=catalog,
    )
    assert seen and all(c is catalog for c in seen)


def test_classify_keeps_the_corrected_sql_of_an_original_fan_out_and_marks_it_unverified():
    # The legacy query sums orders once per lineitem row. Its rewrite is the corrected query, labelled as such.
    fan_out_map = {
        **FIELD_MAP,
        "SUM,o_totalprice": {
            "kind": "measure",
            "name": "total_price",
            "expr": "SUM(o_totalprice)",
            "owner_table": "main.sales.orders",
        },
    }
    scope = {
        "source": "main.sales.orders",
        "joins": [
            {
                "name": "lineitem",
                "table": "main.sales.lineitem",
                "parent": "main.sales.orders",
                "cardinality": "one_to_many",
                "on": [["main.sales.orders", "o_orderkey", "main.sales.lineitem", "l_orderkey"]],
                "complex": False,
            }
        ],
    }
    sql = (
        "SELECT o.region, SUM(o.o_totalprice) AS t FROM main.sales.orders o "
        "JOIN main.sales.lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY o.region"
    )
    feats = legacy_coverage_features(sql)
    coverage = {
        "source_tables": feats["tables"],
        "join_features": feats["joins"],
        "dimensions": feats["dimensions"],
        "measures": feats["measures"],
    }
    statements = [{"statement_text": sql, "consumer": "job", "finished": True, "duration_ms": 5.0}]
    out = classify_legacy_statements(
        statements,
        mv_name=MV,
        field_map=fan_out_map,
        coverage=coverage,
        view_scope=scope,
    )
    entry = next(iter(out["by_fingerprint"].values()))
    assert entry["rewrite_outcome"] == "ORIGINAL_FAN_OUT"
    assert entry["rewritten_sql"].startswith("SELECT region, MEASURE(total_price)")
    assert "counts each orders row several times" in entry["rewrite_reason"]
