from datetime import datetime

import pytest

from src.consumption_profile import (
    build_consumption_profile,
    consumer_hash,
    rollup_consumption_profiles,
    source_from_query_source,
)
from src.field_map import build_field_map, reconcile_field_map
from src.metric_view_generator import (
    _build_skeleton,
    _doc_to_yaml,
    create_sql_with_materialization,
    render_with_materialization,
    split_create_sql,
)
from src.source_object_metadata import freshness_for_sources, freshness_from_history, safe_table_fqn

# ---- field map ----

# One deployment key for the whole module (the discovery job keeps one per deployment).
PROFILE_KEY = "test-deployment-key"


def _skeleton():
    return {
        "version": 1.1,
        "source": "main.sales.orders",
        "dimensions": [{"name": "region", "expr": "region", "_token": "region"}],
        "measures": [{"name": "total_amount", "expr": "SUM(amount)", "_token": "SUM,amount"}],
    }


def test_build_field_map_links_tokens_to_names():
    fmap = build_field_map(_skeleton())
    assert fmap == {
        "region": {
            "kind": "dimension",
            "name": "region",
            "expr": "region",
            "owner_table": "main.sales.orders",
            "grain": "source",
        },
        "SUM,amount": {
            "kind": "measure",
            "name": "total_amount",
            "expr": "SUM(amount)",
            "owner_table": "main.sales.orders",
            "grain": "source",
        },
    }


def test_yaml_is_emitted_without_internal_token_keys():
    yaml_text = _doc_to_yaml(_skeleton())
    assert "_token" not in yaml_text
    assert "total_amount" in yaml_text


def test_build_skeleton_tags_entries_and_no_longer_adds_baseline_materialization():
    skeleton = _build_skeleton(
        primary_source="main.sales.orders",
        spine_joins=[],
        spine_dims=["region"],
        spine_measures=["SUM,amount"],
        derived_expressions={},
        comment="test",
    )
    assert "materialization" not in skeleton
    assert skeleton["dimensions"][0]["_token"] == "region"
    assert skeleton["measures"][0]["_token"] == "SUM,amount"
    fmap = build_field_map(skeleton)
    assert set(fmap) == {"region", "SUM,amount"}


def test_reconcile_keeps_renamed_expr_and_drops_vanished_fields():
    fmap = build_field_map(_skeleton())
    fmap["ORDER_CNT"] = {"kind": "measure", "name": "order_count", "expr": "COUNT(*)"}
    edited = """
dimensions:
  - name: region
    expr: upper(region)
measures:
  - name: total_amount
    expr: SUM(amount * 2)
"""
    out = reconcile_field_map(fmap, edited)
    assert set(out) == {"region", "SUM,amount"}
    assert out["region"]["expr"] == "upper(region)"
    assert out["SUM,amount"]["expr"] == "SUM(amount * 2)"


def test_reconcile_drops_entry_when_name_changes_kind():
    fmap = {"region": {"kind": "dimension", "name": "region", "expr": "region"}}
    out = reconcile_field_map(fmap, "measures:\n  - name: region\n    expr: SUM(x)\n")
    assert out == {}


def test_create_sql_split_and_materialization_rewrite_round_trip():
    yaml_text = _doc_to_yaml(_skeleton())
    create = f"CREATE OR REPLACE VIEW main.metric_views.mv WITH METRICS LANGUAGE YAML AS $$\n{yaml_text}$$"
    head, body = split_create_sql(create)
    assert head.endswith("AS $$\n")
    assert "name: region" in body

    block = {
        "schedule": "every 6 hours",
        "mode": "relaxed",
        "materialized_views": [{"name": "grain_1", "type": "aggregated", "measures": ["total_amount"]}],
    }
    with_block = create_sql_with_materialization(create, block)
    assert "schedule: every 6 hours" in with_block
    assert with_block.rstrip().endswith("$$")
    without = create_sql_with_materialization(with_block, None)
    assert "materialization" not in without


def test_render_with_materialization_attaches_block_only_when_given():
    yaml_text, create = render_with_materialization(_skeleton(), "main.metric_views.mv", None)
    assert "materialization" not in yaml_text
    assert create.startswith("CREATE OR REPLACE VIEW main.metric_views.mv")
    yaml_text, _ = render_with_materialization(
        _skeleton(),
        "main.metric_views.mv",
        {
            "schedule": "every 6 hours",
            "mode": "relaxed",
            "materialized_views": [{"name": "grain_1", "type": "aggregated", "measures": ["total_amount"]}],
        },
    )
    assert "materialization:" in yaml_text


# ---- consumption profile ----


def _ev(ts, by="alice", qs=None):
    return {"end_time": ts, "executed_by": by, "query_source": qs}


def test_source_precedence_prefers_job_then_dashboard():
    assert source_from_query_source({"job_info": {"job_id": "9"}, "dashboard_id": "d"}) == ("job", "9")
    assert source_from_query_source({"dashboard_id": "d1"}) == ("dashboard", "d1")
    assert source_from_query_source({"genie_space_id": "g"}) == ("genie_space", "g")
    assert source_from_query_source({}) is None
    assert source_from_query_source(None) is None


def test_hour_histogram_active_days_and_consumers():
    events = [
        _ev("2026-10-01T09:15:00Z", "alice"),
        _ev("2026-10-01T09:45:00Z", "bob"),
        _ev("2026-10-02T14:00:00Z", "alice"),
    ]
    p = build_consumption_profile(events, window_days=2, consumer_key=PROFILE_KEY)
    assert p["hour_histogram"][9] == 2 and p["hour_histogram"][14] == 1
    assert sum(p["hour_histogram"]) == 3
    assert p["active_days"] == 2
    assert p["distinct_consumers"] == 2
    assert p["reads_per_day"] == 1.5
    assert consumer_hash("alice", PROFILE_KEY) in p["consumer_hashes"]


def test_first_read_p10_uses_the_first_read_of_each_day():
    events = []
    for day, hour in zip(range(1, 11), [8, 8, 9, 9, 9, 10, 10, 11, 12, 13]):
        events.append(_ev(datetime(2026, 10, day, hour, 0, 0)))
    p = build_consumption_profile(events, window_days=10, consumer_key=PROFILE_KEY)
    # Ten first-read values 8,8,9,9,9,10,10,11,12,13: p10 interpolates between 8 and 8.
    assert p["first_read_p10_hour"] == pytest.approx(8.0)


def test_periodic_source_detected_with_median_interval_and_hour():
    events = [_ev(datetime(2026, 10, d, 6, 30, 0), qs={"dashboard_id": "dash-1"}) for d in range(1, 6)]
    events.append(_ev(datetime(2026, 10, 6, 6, 31, 0), qs={"dashboard_id": "dash-1"}))
    p = build_consumption_profile(events, window_days=6, consumer_key=PROFILE_KEY)
    assert len(p["periodic_sources"]) == 1
    src = p["periodic_sources"][0]
    assert src["kind"] == "dashboard" and src["id"] == "dash-1"
    assert src["median_interval_sec"] == pytest.approx(86400.0, rel=0.01)
    assert src["typical_hour_utc"] == pytest.approx(6.5, abs=0.02)


def test_irregular_source_is_not_periodic():
    times = [datetime(2026, 10, 1, 1), datetime(2026, 10, 1, 9), datetime(2026, 10, 1, 10), datetime(2026, 10, 3, 3)]
    events = [_ev(t, qs={"sql_query_id": "q"}) for t in times]
    assert build_consumption_profile(events, window_days=3, consumer_key=PROFILE_KEY)["periodic_sources"] == []


def test_rollup_adds_histograms_and_unions_consumers():
    a = build_consumption_profile([_ev("2026-10-01T09:00:00Z", "alice")], window_days=1, consumer_key=PROFILE_KEY)
    b = build_consumption_profile(
        [_ev("2026-10-01T14:00:00Z", "bob"), _ev("2026-10-01T14:30:00Z", "alice")],
        window_days=1,
        consumer_key=PROFILE_KEY,
    )
    r = rollup_consumption_profiles([a, b], window_days=1)
    assert r["hour_histogram"][9] == 1 and r["hour_histogram"][14] == 2
    assert r["reads"] == 3
    assert r["distinct_consumers"] == 2
    assert r["reads_per_day"] == 3.0


# ---- source freshness ----


def test_freshness_uses_only_data_changing_operations_inside_window():
    history = [
        {"timestamp": "2026-10-01T05:00:00", "operation": "WRITE"},
        {"timestamp": "2026-10-02T05:30:00", "operation": "MERGE"},
        {"timestamp": "2026-10-03T06:00:00", "operation": "WRITE"},
        {"timestamp": "2026-10-03T07:00:00", "operation": "OPTIMIZE"},
        {"timestamp": "2026-09-01T05:00:00", "operation": "WRITE"},
    ]
    f = freshness_from_history(history, window_start="2026-10-01")
    assert f["status"] == "ok"
    assert f["update_count"] == 3
    assert f["median_gap_hours"] == pytest.approx(24.5, abs=0.01)
    assert f["typical_update_hour_utc"] == pytest.approx(5.5, abs=0.01)
    assert f["p90_update_hour_utc"] == pytest.approx(5.9, abs=0.01)
    assert f["last_update_at"].startswith("2026-10-03T06:00")


def test_freshness_with_no_updates_and_single_update():
    assert freshness_from_history([], window_start="2026-10-01")["status"] == "no_updates_in_window"
    single = freshness_from_history([{"timestamp": "2026-10-02T05:00:00", "operation": "WRITE"}], "2026-10-01")
    assert single["status"] == "single_update"
    assert "median_gap_hours" not in single


class _FakeExecutor:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def execute(self, sql, **kwargs):
        self.calls.append(sql)
        if self.fail:
            raise RuntimeError("permission denied")
        return {
            "manifest": {"schema": {"columns": [{"name": "version"}, {"name": "timestamp"}, {"name": "operation"}]}},
            "result": {
                "data_array": [
                    ["3", "2026-10-02T05:00:00", "WRITE"],
                    ["2", "2026-10-01T05:00:00", "MERGE"],
                ]
            },
        }


def test_freshness_for_sources_unreadable_view_is_unknown_and_errors_are_tolerated():
    ex = _FakeExecutor()
    out = freshness_for_sources(ex, ["main.sales.orders", "main.sales.v"], {"main.sales.v": "VIEW"}, "2026-10-01")
    assert out["main.sales.v"]["status"] == "unknown"
    assert out["main.sales.orders"]["status"] == "ok"
    assert all("VIEW" not in c for c in ex.calls)

    failing = freshness_for_sources(_FakeExecutor(fail=True), ["main.sales.orders"], {}, "2026-10-01")
    assert failing["main.sales.orders"]["status"] == "unknown"
    # Warehouse text stays in the log; the stored reason is generic and carries an error_id.
    assert "permission denied" not in failing["main.sales.orders"]["reason"]
    assert "error_id" in failing["main.sales.orders"]["reason"]


def test_safe_table_fqn_rejects_injection():
    assert safe_table_fqn("main.sales.orders") == "main.sales.orders"
    assert safe_table_fqn("main.sales.orders; DROP TABLE x") is None
    assert safe_table_fqn("orders") is None
    # Hyphens are not identifier characters here: a hyphenated part is refused, not interpolated.
    assert safe_table_fqn("main.sales-2026.orders") is None
    assert safe_table_fqn("my-catalog.sales.orders") is None
    assert safe_table_fqn("main.sales.order_items") == "main.sales.order_items"


def test_consumer_hash_is_keyed_and_does_not_reveal_the_name():
    from src.consumption_profile import new_consumer_hash_key

    key = new_consumer_hash_key()
    assert len(key) == 64 and key != new_consumer_hash_key()
    h = consumer_hash("Alice@Example.com", key)
    assert len(h) == 16 and "alice" not in h
    # Same user, same deployment key: same pseudonym (so distinct counts work across patterns and runs).
    assert consumer_hash("alice@example.com", key) == h
    # A different deployment key gives a different pseudonym, so a plain SHA-1 of the name cannot match.
    assert consumer_hash("alice@example.com", new_consumer_hash_key()) != h
    import hashlib

    assert h != hashlib.sha1(b"alice@example.com").hexdigest()[:8]


def test_consumer_hash_needs_a_key():
    with pytest.raises(ValueError):
        consumer_hash("alice", "")
