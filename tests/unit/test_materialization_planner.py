from src.materialization_planner import (
    expected_refreshes_per_day,
    measure_is_additive,
    member_grain,
    parse_planner_config,
    plan_for_non_admin,
    plan_grains,
    plan_materialization,
    plan_schedule,
    read_burst_gap_hours,
    read_peak_hours,
    timestamp_dimension_tokens,
    valid_schedule,
)

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "year": {"kind": "dimension", "name": "year", "expr": "year"},
    "order_ts": {"kind": "dimension", "name": "order_ts", "expr": "order_ts"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
    "COUNT,amount": {"kind": "measure", "name": "row_count", "expr": "COUNT(amount)"},
    "COUNT_DISTINCT,cust_id": {"kind": "measure", "name": "customers", "expr": "COUNT(DISTINCT cust_id)"},
}


def _member(pid, freq, dur, dims, measures, filters=()):
    feats = [f"G:dim({d})" for d in dims] + [f"A:func({m})" for m in measures] + [f"P:where({f})" for f in filters]
    return {"pattern_id": pid, "frequency": freq, "avg_duration_sec": dur, "features": feats}


def _histogram(**hours):
    hist = [0] * 24
    for key, count in hours.items():
        hist[int(key[1:])] = count
    return hist


def _profile(hist=None, reads_per_day=50.0, first_read=None, periodic=None):
    return {
        "reads": int(reads_per_day * 7),
        "reads_per_day": reads_per_day,
        "hour_histogram": hist or [0] * 24,
        "first_read_p10_hour": first_read,
        "periodic_sources": periodic or [],
    }


def _fresh(gap=24.0, typical=5.0, p90=6.0):
    return {
        "status": "ok",
        "median_gap_hours": gap,
        "typical_update_hour_utc": typical,
        "p90_update_hour_utc": p90,
    }


# ---- additivity and config ----


def test_only_single_sum_count_min_max_are_additive():
    assert measure_is_additive("SUM,amount")
    assert measure_is_additive("COUNT,amount")
    assert measure_is_additive("MIN,amount")
    assert measure_is_additive("MAX,amount")
    assert not measure_is_additive("COUNT_DISTINCT,cust_id")
    assert not measure_is_additive("AVG,amount")


def test_parse_planner_config_defaults_and_overrides():
    cfg = parse_planner_config({})
    assert cfg["min_reads_per_day_for_materialization"] == 5.0
    assert cfg["max_materializations"] == 3
    assert cfg["materialization_coverage_target"] == 0.9
    assert cfg["max_refreshes_per_day"] == 6
    cfg = parse_planner_config({"max_refreshes_per_day": "4", "min_reads_per_day_for_materialization": "12"})
    assert cfg["max_refreshes_per_day"] == 4
    assert cfg["min_reads_per_day_for_materialization"] == 12.0
    assert parse_planner_config({"max_materializations": "not-a-number"})["max_materializations"] == 3


# ---- grains ----


def test_finer_additive_grain_serves_coarser_member_via_rollup():
    members = [
        _member("p1", 10, 5.0, ["region"], ["SUM,amount"]),
        _member("p2", 10, 5.0, ["region", "year"], ["SUM,amount"]),
    ]
    out = plan_grains(members, FIELD_MAP, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert len(out["grains"]) == 1
    assert out["grains"][0]["dimensions"] == ["region", "year"]
    assert out["covered_weight_share"] == 1.0
    assert out["uncovered"] == []


def test_non_additive_measure_needs_an_exact_grain():
    members = [
        _member("p1", 10, 5.0, ["region", "year"], ["SUM,amount"]),
        _member("p2", 10, 5.0, ["region"], ["COUNT_DISTINCT,cust_id"]),
    ]
    out = plan_grains(members, FIELD_MAP, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    # The distinct count cannot be rolled up from the finer SUM grain: it gets its own grain.
    assert len(out["grains"]) == 2
    assert out["covered_weight_share"] == 1.0


def test_one_to_many_join_forces_exact_matches_even_for_additive_measures():
    members = [
        _member("p1", 10, 5.0, ["region"], ["SUM,amount"]),
        _member("p2", 10, 5.0, ["region", "year"], ["SUM,amount"]),
    ]
    out = plan_grains(members, FIELD_MAP, set(), exact_only_joins=True, max_materializations=3, coverage_target=0.9)
    assert len(out["grains"]) == 2


def test_raw_timestamp_dimension_is_excluded_and_reported():
    members = [
        _member("p1", 10, 5.0, ["order_ts"], ["SUM,amount"]),
        _member("p2", 10, 5.0, ["region"], ["SUM,amount"]),
    ]
    out = plan_grains(
        members, FIELD_MAP, {"order_ts"}, exact_only_joins=False, max_materializations=3, coverage_target=0.9
    )
    assert [g["dimensions"] for g in out["grains"]] == [["region"]]
    assert out["uncovered"][0]["pattern_id"] == "p1"
    assert "timestamp" in out["uncovered"][0]["reason"]


def test_filter_column_that_is_a_dimension_joins_the_grain():
    members = [_member("p1", 10, 5.0, ["region"], ["SUM,amount"], filters=["year=?"])]
    out = plan_grains(members, FIELD_MAP, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert out["grains"][0]["dimensions"] == ["region", "year"]


def test_greedy_cover_respects_the_materialization_cap():
    members = [
        _member("p1", 100, 5.0, ["region"], ["SUM,amount"]),
        _member("p2", 10, 5.0, ["year"], ["COUNT,amount"]),
        _member("p3", 1, 5.0, ["region"], ["COUNT_DISTINCT,cust_id"]),
    ]
    out = plan_grains(members, FIELD_MAP, set(), exact_only_joins=True, max_materializations=1, coverage_target=0.9)
    assert len(out["grains"]) == 1
    assert out["grains"][0]["covers_pattern_ids"] == ["p1"]
    assert {u["pattern_id"] for u in out["uncovered"]} == {"p2", "p3"}


def test_member_with_unknown_measure_is_uncovered():
    members = [_member("p1", 10, 5.0, ["region"], ["MAX,discount"])]
    out = plan_grains(members, FIELD_MAP, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert out["grains"] == []
    assert "measure not in metric view" in out["uncovered"][0]["reason"]


def test_having_member_is_uncovered():
    member = {
        "pattern_id": "p1",
        "frequency": 5,
        "avg_duration_sec": 1.0,
        "features": ["G:dim(region)", "A:func(SUM,amount)", "P:having(SUM(amount)>1)"],
    }
    out = plan_grains([member], FIELD_MAP, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert "HAVING" in out["uncovered"][0]["reason"]


def test_timestamp_dimension_tokens_from_column_types():
    tokens = timestamp_dimension_tokens(FIELD_MAP, {"main.sales.orders": {"order_ts": "TIMESTAMP", "region": "STRING"}})
    assert tokens == {"order_ts"}


# ---- eligibility ----


def test_system_source_is_not_eligible():
    plan = plan_materialization(
        members=[_member("p1", 10, 5.0, ["region"], ["SUM,amount"])],
        field_map=FIELD_MAP,
        profile=_profile(),
        freshness={},
        sources=["system.billing.usage"],
        policy_blockers={},
    )
    assert plan["eligible"] is False
    assert plan["materialization"] is None
    assert "system table" in plan["eligibility_reason"]


def test_row_filter_or_column_mask_blocks_materialization():
    plan = plan_materialization(
        members=[_member("p1", 10, 5.0, ["region"], ["SUM,amount"])],
        field_map=FIELD_MAP,
        profile=_profile(),
        freshness={},
        sources=["main.sales.orders"],
        policy_blockers={"main.sales.orders": "column_mask"},
    )
    assert plan["eligible"] is False
    assert "column mask on main.sales.orders" in plan["eligibility_reason"]


def test_low_read_volume_is_not_worth_materializing():
    plan = plan_materialization(
        members=[_member("p1", 10, 5.0, ["region"], ["SUM,amount"])],
        field_map=FIELD_MAP,
        profile=_profile(reads_per_day=2.0),
        freshness={},
        sources=["main.sales.orders"],
        policy_blockers={},
    )
    assert plan["eligible"] is False
    assert "low read volume" in plan["eligibility_reason"]


def test_eligible_plan_has_aggregated_views_schedule_and_rationale():
    plan = plan_materialization(
        members=[_member("p1", 10, 5.0, ["region"], ["SUM,amount"])],
        field_map=FIELD_MAP,
        profile=_profile(hist=_histogram(h9=100, h14=100), reads_per_day=50.0),
        freshness={"main.sales.orders": _fresh(gap=1.0)},
        sources=["main.sales.orders"],
        policy_blockers={},
    )
    assert plan["eligible"] is True
    block = plan["materialization"]
    assert block["mode"] == "relaxed"
    assert block["schedule"] == plan["schedule"]
    view = block["materialized_views"][0]
    assert view["type"] == "aggregated"
    assert view["dimensions"] == ["region"]
    assert view["measures"] == ["total_amount"]
    assert view["cluster_by"] == {"auto": True}
    assert plan["rationale"]


# ---- schedule ----


def test_slow_source_refreshes_daily_thirty_minutes_after_p90_update():
    out = plan_schedule(
        _profile(hist=_histogram(h9=10)), {"s": _fresh(gap=24.0, typical=5.0, p90=6.0)}, parse_planner_config({})
    )
    assert out["rule"] == "slow_source_daily"
    assert out["schedule"] == "CRON '0 30 6 * * ?' AT TIME ZONE 'UTC'"
    assert out["expected_refreshes_per_day"] == 1


def test_slow_source_moves_earlier_to_land_before_first_reads():
    out = plan_schedule(
        _profile(hist=_histogram(h9=10), first_read=6.2),
        {"s": _fresh(gap=24.0, typical=5.0, p90=6.0)},
        parse_planner_config({}),
    )
    assert out["schedule"] == "CRON '0 42 5 * * ?' AT TIME ZONE 'UTC'"
    assert any("moved earlier" in line for line in out["rationale"])


def test_slow_source_keeps_time_and_warns_when_first_reads_precede_the_update():
    out = plan_schedule(
        _profile(hist=_histogram(h9=10), first_read=4.0),
        {"s": _fresh(gap=24.0, typical=5.0, p90=6.0)},
        parse_planner_config({}),
    )
    assert out["schedule"] == "CRON '0 30 6 * * ?' AT TIME ZONE 'UTC'"
    assert any("previous refresh" in line for line in out["rationale"])


def test_daily_periodic_consumer_is_aligned_after_the_refresh():
    periodic = [{"kind": "dashboard", "id": "d1", "reads": 7, "median_interval_sec": 86400.0, "typical_hour_utc": 6.5}]
    out = plan_schedule(
        _profile(hist=_histogram(h9=10), periodic=periodic),
        {"s": _fresh(gap=24.0, typical=5.0, p90=6.0)},
        parse_planner_config({}),
    )
    assert out["schedule"] == "CRON '0 0 6 * * ?' AT TIME ZONE 'UTC'"
    assert any("aligned" in line for line in out["rationale"])


def test_fast_source_refreshes_one_hour_before_each_read_peak():
    out = plan_schedule(
        _profile(hist=_histogram(h9=100, h14=100)),
        {"s": _fresh(gap=1.0)},
        parse_planner_config({}),
    )
    assert out["rule"] == "fast_source_read_peaks"
    assert out["schedule"] == "CRON '0 0 8,13 * * ?' AT TIME ZONE 'UTC'"
    assert out["expected_refreshes_per_day"] == 2


def test_fast_source_falls_back_to_interval_when_peaks_exceed_cap():
    out = plan_schedule(
        _profile(hist=_histogram(h1=10, h3=10, h5=10)),
        {"s": _fresh(gap=1.0)},
        parse_planner_config({"max_refreshes_per_day": "2"}),
    )
    assert out["rule"] == "fast_source_interval"
    assert out["schedule"] == "every 2 hours"
    assert out["expected_refreshes_per_day"] == 12


def test_unknown_freshness_refreshes_daily_before_first_reads():
    out = plan_schedule(
        _profile(hist=_histogram(h9=10), first_read=6.0),
        {"main.v": {"status": "unknown", "reason": "source is a view"}},
        parse_planner_config({}),
    )
    assert out["rule"] == "unknown_freshness"
    assert out["schedule"] == "CRON '0 0 5 * * ?' AT TIME ZONE 'UTC'"


def test_peak_and_burst_helpers():
    hist = _histogram(h1=10, h3=10, h5=10)
    assert read_peak_hours(hist) == [1, 3, 5]
    assert read_burst_gap_hours(hist) == 2
    assert read_burst_gap_hours(_histogram(h9=5)) == 24
    assert read_peak_hours([0] * 24) == []


def test_schedule_validation_and_refresh_counts():
    assert valid_schedule("every 6 hours")
    assert valid_schedule("every 1 hour")
    assert not valid_schedule("every 0 hours")
    assert not valid_schedule("every 25 hours")
    assert valid_schedule("CRON '0 30 6 * * ?' AT TIME ZONE 'UTC'")
    assert not valid_schedule("CRON '0 30 6 * * ?'")
    assert not valid_schedule("DROP TABLE x")
    assert expected_refreshes_per_day("every 6 hours") == 4
    assert expected_refreshes_per_day("CRON '0 0 8,13 * * ?' AT TIME ZONE 'UTC'") == 2
    assert expected_refreshes_per_day("CRON '0 30 6 * * ?' AT TIME ZONE 'UTC'") == 1


def test_composed_member_materializes_its_components_not_the_ratio():
    ratio_token = "compose#abcdef12"
    field_map = {
        **FIELD_MAP,
        ratio_token: {"kind": "measure", "name": "avg_ticket", "expr": "SUM(amount) / COUNT(amount)"},
    }
    member = {
        "pattern_id": "p1",
        "frequency": 10,
        "avg_duration_sec": 5.0,
        "features": [
            "G:dim(region)",
            f"C:compose({ratio_token}|SUM,amount|COUNT,amount)",
            "A:func(SUM,amount)",
            "A:func(COUNT,amount)",
        ],
    }
    out = plan_grains([member], field_map, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert len(out["grains"]) == 1
    grain = out["grains"][0]
    assert ratio_token not in grain["measure_tokens"]
    assert grain["measures"] == ["row_count", "total_amount"]
    assert out["uncovered"] == []


def test_composed_member_without_plain_aggregate_features_still_plans_its_components():
    ratio_token = "compose#abcdef12"
    field_map = {
        **FIELD_MAP,
        ratio_token: {"kind": "measure", "name": "avg_ticket", "expr": "SUM(amount) / COUNT(amount)"},
    }
    member = {
        "pattern_id": "p1",
        "frequency": 10,
        "avg_duration_sec": 5.0,
        "features": ["G:dim(region)", f"C:compose({ratio_token}|SUM,amount|COUNT,amount)"],
    }
    out = plan_grains([member], field_map, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert out["grains"][0]["measures"] == ["row_count", "total_amount"]


def test_composed_member_with_unplanned_component_is_uncovered_with_reason():
    ratio_token = "compose#abcdef12"
    field_map = {
        **FIELD_MAP,
        ratio_token: {"kind": "measure", "name": "avg_ticket", "expr": "SUM(amount) / COUNT(amount)"},
    }
    member = {
        "pattern_id": "p1",
        "frequency": 10,
        "avg_duration_sec": 5.0,
        "features": ["G:dim(region)", f"C:compose({ratio_token}|SUM,missing|COUNT,amount)"],
    }
    out = plan_grains([member], field_map, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    assert out["grains"] == []
    assert out["uncovered"][0]["reason"] == "measure not in metric view: SUM,missing"


# ---- Source ids stay out of rationale text ----


def test_rationale_names_the_kind_of_a_periodic_source_and_the_plan_keeps_its_id():
    periodic = [{"kind": "job", "id": "987654321", "reads": 7, "median_interval_sec": 86400.0, "typical_hour_utc": 6.5}]
    plan = plan_materialization(
        members=[_member("p1", 10, 5.0, ["region"], ["SUM,amount"])],
        field_map=FIELD_MAP,
        profile=_profile(hist=_histogram(h9=10), reads_per_day=50.0, periodic=periodic),
        freshness={"main.sales.orders": _fresh(gap=24.0, typical=5.0, p90=6.0)},
        sources=["main.sales.orders"],
        policy_blockers={},
    )
    assert plan["eligible"] is True
    assert any(
        line == "a scheduled job runs daily around 6.5 h UTC; refresh aligned to 6.0 h before it."
        for line in plan["rationale"]
    )
    assert "987654321" not in " ".join(plan["rationale"])
    assert plan["periodic_sources"] == [{"kind": "job", "id": "987654321", "typical_hour_utc": 6.5}]


def test_daily_source_ids_are_absent_from_every_rationale_line_for_each_kind():
    for kind in ("job", "dashboard", "notebook"):
        periodic = [
            {
                "kind": kind,
                "id": f"id-{kind}-424242",
                "reads": 7,
                "median_interval_sec": 86400.0,
                "typical_hour_utc": 6.5,
            }
        ]
        out = plan_schedule(
            _profile(hist=_histogram(h9=10), periodic=periodic),
            {"s": _fresh(gap=24.0, typical=5.0, p90=6.0)},
            parse_planner_config({}),
        )
        text = " ".join(out["rationale"])
        assert f"a scheduled {kind} runs daily" in text
        assert "424242" not in text


def test_non_admin_plan_drops_the_admin_fields_and_rewords_legacy_source_lines():
    stored = {
        "eligible": False,
        "eligibility_reason": "low read volume",
        "periodic_sources": [{"kind": "job", "id": "987654321", "typical_hour_utc": 6.5}],
        "rationale": [
            "job 987654321 runs daily around 6.5 h UTC; refresh aligned to 6.0 h before it.",
            "Sources change about daily or slower.",
        ],
    }
    out = plan_for_non_admin(stored)
    assert "eligibility_reason" not in out and "periodic_sources" not in out
    assert "987654321" not in str(out)
    assert out["rationale"] == [
        "a scheduled job runs daily around 6.5 h UTC; refresh aligned to 6.0 h before it.",
        "Sources change about daily or slower.",
    ]
    # The stored plan is not changed by the copy that a non-admin response gets.
    assert stored["periodic_sources"] and stored["eligibility_reason"]


def test_plan_for_non_admin_passes_through_values_that_are_not_plans():
    assert plan_for_non_admin(None) is None


def test_management_plan_helper_is_admin_only_for_the_admin_fields():

    from app.backend.routes import management as management_module

    plan = {"eligible": True, "eligibility_reason": "x", "periodic_sources": [{"id": "987654321"}], "rationale": []}
    assert management_module._plan_for_caller(plan, True) == plan
    non_admin = management_module._plan_for_caller(plan, False)
    assert "periodic_sources" not in non_admin and "eligibility_reason" not in non_admin
    assert management_module._plan_for_caller(
        '{"eligible": true, "periodic_sources": [{"id": "987654321"}]}', False
    ) == {"eligible": True}


# ---- quoted identifiers in mined member features ----

QUOTED_FIELD_MAP = {
    "c_mktsegment": {"kind": "dimension", "name": "c_mktsegment", "expr": "c_mktsegment"},
    "n_name": {"kind": "dimension", "name": "n_name", "expr": "n_name"},
    "o_orderdate": {"kind": "dimension", "name": "o_orderdate", "expr": "o_orderdate"},
    "SUM,o_totalprice": {"kind": "measure", "name": "total_price", "expr": "SUM(o_totalprice)"},
    "SUM,l_discount+l_extendedprice#1a2b3c4d": {
        "kind": "measure",
        "name": "net_revenue",
        "expr": "SUM(l_discount + l_extendedprice)",
    },
}


def _quoted_member(dims_text):
    return {
        "pattern_id": "p-quoted",
        "frequency": 40,
        "avg_duration_sec": 2.0,
        "features": [
            *[f"G:dim({d})" for d in dims_text],
            'P:where("o_orderdate" >= ?)',
            'A:func(SUM,"o_totalprice")',
            "A:func(SUM,\"l_discount\"+l_extendedprice#1a2b3c4d)",
        ],
    }


def test_quoted_member_tokens_map_onto_bare_field_map_names_and_plan_is_eligible():
    member = _quoted_member(['"c_mktsegment"', "`n_name`", "o_orderdate"])
    out = member_grain(member, QUOTED_FIELD_MAP, set())
    assert "reason" not in out
    assert out["dimensions"] == frozenset({"c_mktsegment", "n_name", "o_orderdate"})
    assert out["measures"] == frozenset({"SUM,o_totalprice", "SUM,l_discount+l_extendedprice#1a2b3c4d"})

    plan = plan_materialization(
        members=[member],
        field_map=QUOTED_FIELD_MAP,
        profile=_profile(reads_per_day=136.5),
        freshness={},
        sources=["cat.sch.orders"],
        policy_blockers={},
        config={"min_reads_per_day_for_materialization": 1},
    )
    assert plan["eligible"] is True
    assert plan["eligibility_reason"] is None
    assert plan["grains"] and plan["grains"][0]["dimensions"] == ["c_mktsegment", "n_name", "o_orderdate"]
    assert plan["schedule"] and plan["schedule_rule"] == "unknown_freshness"


def test_member_dimension_match_is_case_insensitive_and_still_reports_real_misses():
    member = _quoted_member(['"C_MKTSEGMENT"'])
    out = member_grain(member, QUOTED_FIELD_MAP, set())
    assert out["dimensions"] >= frozenset({"c_mktsegment"})
    missing = member_grain(_quoted_member(['"not_a_column"']), QUOTED_FIELD_MAP, set())
    assert missing["reason"] == "dimension not in metric view: not_a_column"
