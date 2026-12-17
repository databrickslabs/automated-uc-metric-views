"""Fan-trap grain rules: source choice, one_to_many emission, refusals, version gate, fallbacks and warnings.

The scenarios use the TPC-H fixture catalog (tests/fixtures/join_candidates/tpch_catalog.json). The warehouse is
the FakeExecutor from test_join_cardinality, extended with a version answer and an orphan answer.
"""

import json
from pathlib import Path

import pytest

from src.ast_parser import parse_query
from src.field_map import build_field_map
from src.join_cardinality import (
    CODE_INNER_JOIN,
    MODE_OFF,
    MODE_STRICT,
    check_joins_against_warehouse,
    classify_joins_against_warehouse,
    probe_inner_orphans,
)
from src.materialization_planner import plan_grains
from src.measure_grain import (
    AMBIGUOUS_OWNER,
    FAN_OUT_DIMENSION,
    FAN_OUT_MEASURE,
    ONE_TO_MANY_UNSUPPORTED,
    SOURCE,
    _owner_table_text,
    apply_grain_rules,
    has_one_to_many,
    member_grain_inputs,
    servable_impact,
    warehouse_supports_one_to_many,
)
from src.metric_view_generator import (
    MetricViewGenerator,
    _build_create_sql,
    _doc_to_yaml,
    _prepare_bindable_skeleton,
    ddl_has_one_to_many,
    drop_one_to_many_from_create_sql,
)
from tests.unit.test_join_cardinality import FakeExecutor

FIXTURES = Path(__file__).parent / "fixtures" / "join_candidates"
TPCH = json.loads((FIXTURES / "tpch_catalog.json").read_text())
LINEITEM = "demo_catalog.tpch.lineitem"
ORDERS = "demo_catalog.tpch.orders"
CUSTOMER = "demo_catalog.tpch.customer"
NATION = "demo_catalog.tpch.nation"
TABLES = [CUSTOMER, LINEITEM, NATION, ORDERS]

VERSION_18_1 = '{"dbr_version":"18.1","dbsql_version":null,"u_build_hash":"x","r_build_hash":"y"}'
VERSION_17_3 = '{"dbr_version":"17.3","dbsql_version":null,"u_build_hash":"x","r_build_hash":"y"}'
VERSION_DBSQL_2026_42 = '{"dbr_version":null,"dbsql_version":"2026.42","u_build_hash":"x","r_build_hash":"y"}'

EXAMPLE_SQL = (
    "SELECT n.n_name, SUM(o.o_totalprice) AS t, SUM(l.l_extendedprice) AS r "
    "FROM demo_catalog.tpch.lineitem l "
    "JOIN demo_catalog.tpch.orders o ON l.l_orderkey = o.o_orderkey "
    "JOIN demo_catalog.tpch.customer c ON o.o_custkey = c.c_custkey "
    "JOIN demo_catalog.tpch.nation n ON c.c_nationkey = n.n_nationkey "
    "GROUP BY n.n_name"
)


class WarehouseFake(FakeExecutor):
    """FakeExecutor that also answers current_version() and the INNER orphan probe."""

    def __init__(self, *, duplicate_tables=(), version=VERSION_18_1, orphans=False, fail_version=False):
        super().__init__(duplicate_tables=duplicate_tables)
        self.version = version
        self.orphans = orphans
        self.fail_version = fail_version

    def execute_fetchall(self, sql):
        if "current_version()" in sql:
            self.sql.append(sql)
            if self.fail_version:
                raise RuntimeError("warehouse unavailable")
            return [[self.version]] if self.version is not None else []
        if "LEFT ANTI JOIN" in sql:
            self.sql.append(sql)
            return [[1]] if self.orphans else []
        return super().execute_fetchall(sql)


def _run(
    spine_measures,
    spine_dims,
    *,
    member_grains=None,
    supported=True,
    duplicates=(LINEITEM,),
    example=EXAMPLE_SQL,
    catalog=None,
):
    """Build the bindable skeleton with the warehouse fake; returns (skeleton, removed, chosen source)."""
    pq = parse_query(example)
    ex = WarehouseFake(duplicate_tables=duplicates)
    cache: dict = {}

    def cardinality_check(joins, candidate=None):
        problems = check_joins_against_warehouse(
            joins,
            ex.execute_fetchall,
            mode=MODE_STRICT,
            cache=cache,
            primary_source=candidate,
        )
        return problems[0] if problems else None

    def hop_directions(joins, candidate):
        records = classify_joins_against_warehouse(joins, ex.execute_fetchall, primary_source=candidate, cache=cache)
        return {r["join"]: r["direction"] for r in records if r["direction"]}

    return _prepare_bindable_skeleton(
        spine_tables=TABLES,
        spine_joins=[],
        spine_dims=spine_dims,
        spine_measures=spine_measures,
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns=catalog if catalog is not None else TPCH,
        catalog_column_types=None,
        comment="fan trap",
        allow_unresolved_without_catalog=False,
        cardinality_check=cardinality_check,
        hop_directions=hop_directions,
        one_to_many_supported=lambda: supported,
        member_grains=member_grains,
    )


def _member(pid, frequency, dims, measures, filters=()):
    features = (
        [f"G:dim({d})" for d in dims] + [f"A:func({m})" for m in measures] + [f"P:where({c} = 'x')" for c in filters]
    )
    return {"pattern_id": pid, "frequency": frequency, "avg_duration_sec": 1.0, "features": features}


def _measure_names(skeleton):
    return [m["name"] for m in skeleton.get("measures") or []]


# ---- lineitem and orders: the revenue shape -----------------------------------------------------------


def test_orders_is_the_source_and_lineitem_is_one_to_many_with_both_measures_kept():
    skeleton, removed, chosen = _run(["SUM,o_totalprice", "SUM,l_extendedprice"], ["n_name"])
    assert chosen == ORDERS
    assert skeleton["source"] == ORDERS
    assert removed == []
    assert "_grain_refusals" not in skeleton
    assert _measure_names(skeleton) == ["sum_o_totalprice", "sum_l_extendedprice"]
    lineitem = [j for j in skeleton["joins"] if j["source"] == LINEITEM]
    assert lineitem == [
        {
            "name": "lineitem",
            "source": LINEITEM,
            "on": "source.o_orderkey = lineitem.l_orderkey",
            "cardinality": "one_to_many",
        }
    ]


def test_yaml_carries_cardinality_and_the_dotted_measure_path():
    skeleton, _removed, _chosen = _run(["SUM,o_totalprice", "SUM,l_extendedprice"], ["n_name"])
    text = _doc_to_yaml(skeleton)
    assert "cardinality: one_to_many" in text
    assert "expr: SUM(lineitem.l_extendedprice)" in text
    assert "expr: SUM(o_totalprice)" in text
    assert "expr: customer.nation.n_name" in text
    assert has_one_to_many(skeleton)


def test_field_map_records_owner_table_and_grain_for_each_field():
    skeleton, _removed, _chosen = _run(["SUM,o_totalprice", "SUM,l_extendedprice"], ["n_name"])
    fmap = build_field_map(skeleton)
    assert fmap["SUM,o_totalprice"]["owner_table"] == ORDERS
    assert fmap["SUM,o_totalprice"]["grain"] == "source"
    assert fmap["SUM,l_extendedprice"]["owner_table"] == LINEITEM
    assert fmap["SUM,l_extendedprice"]["grain"] == "lineitem"
    assert fmap["n_name"]["owner_table"] == NATION
    assert fmap["n_name"]["grain"] == "customer.nation"


# ---- a dimension on the repeated table: the source moves to lineitem --------------------------------


def test_a_dimension_on_lineitem_moves_the_source_when_member_impact_says_so():
    members = member_grain_inputs(
        [
            _member("heavy", 50, ["l_shipmode"], ["SUM,l_extendedprice"]),
            _member("light", 1, ["n_name"], ["SUM,o_totalprice"]),
        ]
    )
    skeleton, _removed, chosen = _run(
        ["SUM,o_totalprice", "SUM,l_extendedprice"],
        ["n_name", "l_shipmode"],
        member_grains=members,
    )
    assert chosen == LINEITEM
    assert skeleton["source"] == LINEITEM
    refused = {(r["kind"], r["code"]) for r in skeleton["_grain_refusals"]}
    assert ("measure", FAN_OUT_MEASURE) in refused
    measure_refusal = next(r for r in skeleton["_grain_refusals"] if r["code"] == FAN_OUT_MEASURE)
    assert measure_refusal["field"] == "sum_o_totalprice"
    assert "Create a view with orders as source." in measure_refusal["reason"] + measure_refusal["hint"]
    assert _measure_names(skeleton) == ["sum_l_extendedprice"]


def test_without_member_grains_the_most_kept_measures_win_and_the_dimension_is_refused():
    skeleton, _removed, chosen = _run(["SUM,o_totalprice", "SUM,l_extendedprice"], ["n_name", "l_shipmode"])
    assert chosen == ORDERS
    refusals = skeleton["_grain_refusals"]
    assert [(r["kind"], r["code"], r["field"]) for r in refusals] == [
        ("dimension", FAN_OUT_DIMENSION, "l_shipmode"),
    ]


# ---- the grain rules, table-driven on a synthetic skeleton --------------------------------------------


def _skeleton(source, joins, dims, measures):
    return {
        "source": source,
        "joins": joins,
        "dimensions": [{"name": n, "expr": e, "_token": n} for n, e in dims],
        "measures": [{"name": n, "expr": e, "_token": n} for n, e in measures],
    }


_LINEITEM_SOURCE_JOINS = [
    {"name": "orders", "source": ORDERS, "on": "source.l_orderkey = orders.o_orderkey"},
]


@pytest.mark.parametrize(
    "expr, refused_code",
    [
        ("SUM(orders.o_totalprice)", FAN_OUT_MEASURE),
        ("AVG(orders.o_totalprice)", FAN_OUT_MEASURE),
        ("COUNT(orders.o_orderkey)", FAN_OUT_MEASURE),
        ("MIN(orders.o_totalprice)", None),
        ("MAX(orders.o_totalprice)", None),
        ("COUNT(DISTINCT orders.o_custkey)", None),
        ("SUM(l_extendedprice)", None),
        ("COUNT(1)", None),
    ],
)
def test_a_measure_on_a_many_to_one_lookup_is_allowed_only_for_min_max_and_count_distinct(expr, refused_code):
    skeleton = _skeleton(LINEITEM, _LINEITEM_SOURCE_JOINS, [], [("m", expr)])
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    if refused_code is None:
        assert refusals == []
        assert [m["name"] for m in out["measures"]] == ["m"]
    else:
        assert [r["code"] for r in refusals] == [refused_code]
        assert out["measures"] == []
        assert "Create a view with orders as source." in refusals[0]["reason"]


@pytest.mark.parametrize("supported, expected", [(True, None), (False, ONE_TO_MANY_UNSUPPORTED)])
def test_one_to_many_measures_depend_on_the_warehouse_capability(supported, expected):
    skeleton = _skeleton(
        ORDERS,
        [{"name": "lineitem", "source": LINEITEM, "on": "source.o_orderkey = lineitem.l_orderkey"}],
        [],
        [("m", "SUM(lineitem.l_extendedprice)")],
    )
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=ORDERS,
        directions={"lineitem": "one_to_many"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: supported,
    )
    if expected is None:
        assert refusals == []
        assert out["joins"][0]["cardinality"] == "one_to_many"
    else:
        assert [r["code"] for r in refusals] == [expected]
        assert "joins" not in out  # the unread one_to_many hop is not emitted


def test_a_dimension_on_a_one_to_many_table_is_refused():
    skeleton = _skeleton(
        ORDERS,
        [{"name": "lineitem", "source": LINEITEM, "on": "source.o_orderkey = lineitem.l_orderkey"}],
        [("ship", "lineitem.l_shipmode")],
        [("m", "SUM(o_totalprice)")],
    )
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=ORDERS,
        directions={"lineitem": "one_to_many"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    assert [(r["kind"], r["code"]) for r in refusals] == [("dimension", FAN_OUT_DIMENSION)]
    assert out["dimensions"] == []


def test_one_aggregation_that_mixes_two_tables_is_refused_but_arithmetic_between_aggregations_is_not():
    skeleton = _skeleton(
        LINEITEM,
        _LINEITEM_SOURCE_JOINS,
        [],
        [
            ("mixed", "SUM(l_extendedprice * orders.o_totalprice)"),
            ("ratio_of_sums", "SUM(l_extendedprice) / MAX(orders.o_totalprice)"),
        ],
    )
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    assert [(r["field"], r["code"]) for r in refusals] == [("mixed", FAN_OUT_MEASURE)]
    assert "mixes columns from" in refusals[0]["reason"]
    assert [m["name"] for m in out["measures"]] == ["ratio_of_sums"]


def test_an_unqualified_column_owned_by_two_joined_tables_is_refused_as_ambiguous():
    catalog = {
        LINEITEM: {"l_orderkey"},
        ORDERS: {"o_orderkey", "shared"},
        CUSTOMER: {"c_custkey", "shared"},
    }
    skeleton = _skeleton(
        LINEITEM,
        [
            {"name": "orders", "source": ORDERS, "on": "source.l_orderkey = orders.o_orderkey"},
            {"name": "customer", "source": CUSTOMER, "on": "orders.o_orderkey = customer.c_custkey"},
        ],
        [],
        [("m", "SUM(shared)")],
    )
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one", "customer": "many_to_one"},
        catalog_columns=catalog,
        one_to_many_supported=lambda: True,
    )
    assert [r["code"] for r in refusals] == [AMBIGUOUS_OWNER]
    assert out["measures"] == []


def test_a_composed_measure_is_dropped_with_a_reason_when_a_component_is_refused():
    skeleton = _skeleton(
        LINEITEM,
        _LINEITEM_SOURCE_JOINS,
        [],
        [("sum_o", "SUM(orders.o_totalprice)"), ("sum_l", "SUM(l_extendedprice)")],
    )
    skeleton["measures"].append(
        {
            "name": "ratio",
            "expr": "MEASURE(sum_o) / MEASURE(sum_l)",
            "_token": "C:ratio",
            "_composed": True,
        }
    )
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    assert [m["name"] for m in out["measures"]] == ["sum_l"]
    codes = sorted((r["kind"], r["field"], r["code"]) for r in refusals)
    assert codes == [("measure", "ratio", FAN_OUT_MEASURE), ("measure", "sum_o", FAN_OUT_MEASURE)]
    dropped = next(r for r in refusals if r["field"] == "ratio")
    assert "sum_o" in dropped["reason"]


def test_a_one_to_many_hop_under_a_many_to_one_parent_is_refused_as_a_nesting_error():
    skeleton = _skeleton(
        LINEITEM,
        [
            {"name": "orders", "source": ORDERS, "on": "source.l_orderkey = orders.o_orderkey"},
            {"name": "customer", "source": CUSTOMER, "on": "orders.o_custkey = customer.c_custkey"},
        ],
        [],
        [("m", "SUM(customer.c_acctbal)")],
    )
    out, refusals = apply_grain_rules(
        skeleton,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one", "customer": "one_to_many"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    assert [r["code"] for r in refusals] == [ONE_TO_MANY_UNSUPPORTED]
    assert "joins" not in out or all(j["name"] != "customer" for j in out["joins"])


# ---- version gate -------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, expected",
    [
        (VERSION_18_1, True),
        ('{"dbr_version":"18.2","dbsql_version":null}', True),
        (VERSION_17_3, False),
        (VERSION_DBSQL_2026_42, True),
        ('{"dbr_version":null,"dbsql_version":"2026.10"}', True),
        ('{"dbr_version":null,"dbsql_version":null}', False),
        (None, False),
        ("not json", False),
        ({"dbr_version": "18.1"}, True),
    ],
)
def test_version_gate_reads_the_dbr_or_dbsql_version(raw, expected):
    assert warehouse_supports_one_to_many(raw) is expected


def test_below_dbr_18_1_the_one_to_many_join_is_not_emitted_and_its_measures_are_refused():
    skeleton, _removed, chosen = _run(["SUM,o_totalprice", "SUM,l_extendedprice"], ["n_name"], supported=False)
    assert chosen == ORDERS
    assert "cardinality" not in _doc_to_yaml(skeleton)
    assert not has_one_to_many(skeleton)
    refusals = skeleton.get("_grain_refusals") or []
    assert [(r["kind"], r["code"], r["field"]) for r in refusals] == [
        ("measure", ONE_TO_MANY_UNSUPPORTED, "sum_l_extendedprice"),
    ]
    assert _measure_names(skeleton) == ["sum_o_totalprice"]


def test_generator_reads_the_version_once_and_caches_it():
    stub = MetricViewGenerator.__new__(MetricViewGenerator)
    stub._version_cache = {}
    stub.executor = WarehouseFake(version=VERSION_18_1)
    assert stub._one_to_many_supported() is True
    assert stub._one_to_many_supported() is True
    assert [s for s in stub.executor.sql if "current_version()" in s] == [
        "/* aumv:probe */ SELECT current_version()",
    ]


@pytest.mark.parametrize(
    "executor",
    [
        WarehouseFake(version=VERSION_17_3),
        WarehouseFake(fail_version=True),
        WarehouseFake(version=None),
        None,
    ],
)
def test_generator_treats_an_unreadable_or_old_version_as_unsupported(executor):
    stub = MetricViewGenerator.__new__(MetricViewGenerator)
    stub._version_cache = {}
    stub.executor = executor
    assert stub._one_to_many_supported() is False


# ---- create-time fallback --------------------------------------------------------------------------------


def _revenue_ddl():
    skeleton, _removed, _chosen = _run(["SUM,o_totalprice", "SUM,l_extendedprice"], ["n_name"])
    skeleton["materialization"] = {
        "schedule": "every 6 hours",
        "mode": "relaxed",
        "materialized_views": [
            {
                "name": "m1",
                "type": "aggregated",
                "dimensions": ["n_name"],
                "measures": ["sum_o_totalprice", "sum_l_extendedprice"],
            }
        ],
    }
    yaml_text = _doc_to_yaml(skeleton)
    return _build_create_sql("demo_catalog.aumv.revenue", yaml_text)


def test_create_fallback_drops_the_one_to_many_join_its_measures_and_the_materialization():
    ddl = _revenue_ddl()
    assert ddl_has_one_to_many(ddl)
    out, dropped = drop_one_to_many_from_create_sql(ddl)
    assert dropped == ["sum_l_extendedprice"]
    assert "cardinality" not in out
    assert "lineitem" not in out
    assert "materialization" not in out
    assert "sum_o_totalprice" in out and "n_name" in out
    assert not ddl_has_one_to_many(out)


def test_create_fallback_leaves_a_ddl_without_one_to_many_alone():
    ddl = _build_create_sql(
        "demo_catalog.aumv.plain",
        "version: 1.1\nsource: demo_catalog.tpch.orders\nmeasures:\n- name: n\n  expr: COUNT(1)\n",
    )
    assert drop_one_to_many_from_create_sql(ddl) == (ddl, [])


def test_create_rejection_is_recognised_only_when_the_ddl_has_one_to_many():
    from app.backend.routes import workflow

    ddl = _revenue_ddl()
    rejected = RuntimeError("[METRIC_VIEW_ONE_TO_MANY_JOIN_DISABLED] one_to_many joins are disabled")
    assert workflow._one_to_many_rejected(ddl, rejected) is True
    assert workflow._one_to_many_rejected(ddl, RuntimeError("permission denied")) is False
    assert workflow._one_to_many_rejected("CREATE VIEW x AS $$ version: 1.1 $$", rejected) is False


# ---- planner ------------------------------------------------------------------------------------------


def test_a_generated_one_to_many_view_plans_exact_grains_only():
    """A coarser member is served by rolling up SUM at a finer grain only when the joins are many_to_one."""
    field_map = {
        "n_name": {"kind": "dimension", "name": "n_name", "expr": "customer.nation.n_name"},
        "r_name": {"kind": "dimension", "name": "r_name", "expr": "customer.nation.n_regionkey"},
        "SUM,l_extendedprice": {"kind": "measure", "name": "sum_l", "expr": "SUM(lineitem.l_extendedprice)"},
    }
    members = [
        {
            "pattern_id": "fine",
            "frequency": 10,
            "avg_duration_sec": 1.0,
            "features": ["G:dim(n_name)", "G:dim(r_name)", "A:func(SUM,l_extendedprice)"],
        },
        {
            "pattern_id": "coarse",
            "frequency": 10,
            "avg_duration_sec": 1.0,
            "features": ["G:dim(r_name)", "A:func(SUM,l_extendedprice)"],
        },
    ]
    rolled = plan_grains(members, field_map, set(), exact_only_joins=False, max_materializations=3, coverage_target=0.9)
    exact = plan_grains(members, field_map, set(), exact_only_joins=True, max_materializations=3, coverage_target=0.9)
    assert len(rolled["grains"]) == 1
    assert len(exact["grains"]) == 2


# ---- member grains and source choice -----------------------------------------------------------------


def test_member_grain_inputs_mark_having_members_unservable_and_keep_weights():
    members = member_grain_inputs(
        [
            {
                "pattern_id": "a",
                "frequency": 4,
                "avg_duration_sec": 2.0,
                "features": ["G:dim(n_name)", "A:func(SUM,o_totalprice)", "P:where(o_orderstatus = 'F')"],
            },
            {
                "pattern_id": "b",
                "frequency": 1,
                "avg_duration_sec": 1.0,
                "features": ["G:dim(n_name)", "A:func(SUM,o_totalprice)", "P:having(SUM(o_totalprice) > 1)"],
            },
        ]
    )
    assert members[0]["servable"] is True and members[0]["weight"] == pytest.approx(8.0)
    assert members[0]["filters"] == ["o_orderstatus"]
    assert members[1]["servable"] is False


# ---- INNER join warning ------------------------------------------------------------------------------


class _InnerStub:
    def __init__(self, executor, mode=MODE_STRICT):
        self.executor = executor
        self.join_cardinality_mode = mode


def _inner_skeleton(kind="INNER"):
    return {
        "source": ORDERS,
        "joins": [
            {"name": "customer", "source": CUSTOMER, "on": "source.o_custkey = customer.c_custkey", "_join_kind": kind}
        ],
    }


def test_inner_hop_with_orphan_source_rows_emits_the_warning():
    stub = _InnerStub(WarehouseFake(orphans=True))
    warnings = MetricViewGenerator._inner_join_warnings(stub, _inner_skeleton())
    assert [w["code"] for w in warnings] == [CODE_INNER_JOIN]
    detail = warnings[0]["detail"]
    assert "LEFT OUTER" in detail and "NULL" in detail
    assert any("LEFT ANTI JOIN" in s for s in stub.executor.sql)


def test_inner_hop_without_orphans_emits_nothing():
    stub = _InnerStub(WarehouseFake(orphans=False))
    assert MetricViewGenerator._inner_join_warnings(stub, _inner_skeleton()) == []


def test_left_outer_hops_are_not_probed():
    stub = _InnerStub(WarehouseFake(orphans=True))
    assert MetricViewGenerator._inner_join_warnings(stub, _inner_skeleton("LEFT OUTER")) == []
    assert not any("LEFT ANTI JOIN" in s for s in stub.executor.sql)


def test_off_mode_skips_the_orphan_probe():
    stub = _InnerStub(WarehouseFake(orphans=True), mode=MODE_OFF)
    assert MetricViewGenerator._inner_join_warnings(stub, _inner_skeleton()) == []


def test_orphan_probe_is_none_for_a_nested_hop():
    join = {"name": "nation", "source": NATION, "on": "customer.c_nationkey = nation.n_nationkey"}
    assert probe_inner_orphans(WarehouseFake(orphans=True).execute_fetchall, ORDERS, join) is None


def test_mined_attributions_carry_the_join_kind_into_the_skeleton():
    attributions = [
        {
            "left_table": ORDERS,
            "left_column": "o_custkey",
            "right_table": CUSTOMER,
            "right_column": "c_custkey",
            "join_type": "INNER",
            "resolution": "qualified",
            "detail": "",
            "join_ordinal": 0,
        }
    ]
    skeleton, _removed, _chosen = _prepare_bindable_skeleton(
        spine_tables=[ORDERS, CUSTOMER],
        spine_joins=[],
        spine_dims=["c_mktsegment"],
        spine_measures=["SUM,o_totalprice"],
        derived_expressions={},
        expression_asts=None,
        query_ast=None,
        lineage_graph=None,
        catalog_columns=TPCH,
        catalog_column_types=None,
        comment="x",
        allow_unresolved_without_catalog=False,
        join_attributions=attributions,
    )
    assert [j.get("_join_kind") for j in skeleton["joins"]] == ["INNER"]


# ---- servable impact: a candidate that serves a member's measures in full ranks above one that does not ----------


def test_a_candidate_that_serves_a_member_in_full_outranks_one_that_does_not():
    members = member_grain_inputs(
        [
            {
                "pattern_id": "revenue_and_orders",
                "frequency": 4,
                "avg_duration_sec": 2.0,
                "features": ["G:dim(n_name)", "A:func(SUM,o_totalprice)", "A:func(COUNT,o_orderkey)"],
            },
            {
                "pattern_id": "revenue_only",
                "frequency": 1,
                "avg_duration_sec": 1.0,
                "features": ["G:dim(n_name)", "A:func(SUM,o_totalprice)"],
            },
        ]
    )
    full = _skeleton(
        LINEITEM,
        [],
        [("n_name", "n_name")],
        [("SUM,o_totalprice", "SUM(o_totalprice)"), ("COUNT,o_orderkey", "COUNT(o_orderkey)")],
    )
    partial = _skeleton(LINEITEM, [], [("n_name", "n_name")], [("SUM,o_totalprice", "SUM(o_totalprice)")])
    assert servable_impact(members, full) == pytest.approx(9.0)
    assert servable_impact(members, partial) == pytest.approx(1.0)
    assert servable_impact(members, full) > servable_impact(members, partial)


# ---- owner resolution: alias map, catalog-less source qualifier, refusal text ----------------------------------


def _owner_skeleton(expr, joins=None):
    joins = joins if joins is not None else [{"name": "o", "source": ORDERS, "on": "source.l_orderkey = o.o_orderkey"}]
    return _skeleton(LINEITEM, joins, [], [("m", expr)])


def test_a_table_alias_from_the_original_sql_resolves_to_its_join_node_through_the_alias_map():
    aliases = {"u": "DEMO_CATALOG.TPCH.ORDERS"}  # upper case: the lookup is case-insensitive
    out, refusals = apply_grain_rules(
        _owner_skeleton("MIN(u.o_totalprice)"),
        primary_source=LINEITEM,
        directions={"o": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
        alias_to_fqn=aliases.get,
    )
    assert refusals == []
    assert out["measures"][0]["_owner_table"] == ORDERS


def test_without_the_alias_map_the_same_table_alias_cannot_be_placed():
    out, refusals = apply_grain_rules(
        _owner_skeleton("MIN(u.o_totalprice)"),
        primary_source=LINEITEM,
        directions={"o": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    assert [r["code"] for r in refusals] == [AMBIGUOUS_OWNER]
    assert out["measures"] == []


def test_an_alias_that_names_the_source_table_is_owned_by_the_source():
    out, refusals = apply_grain_rules(
        _owner_skeleton("SUM(u.l_extendedprice)", joins=[]),
        primary_source=LINEITEM,
        directions={},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
        alias_to_fqn={"u": "DEMO_CATALOG.TPCH.LINEITEM"}.get,
    )
    assert refusals == []
    assert (out["measures"][0]["_grain"], out["measures"][0]["_owner_table"]) == (SOURCE, LINEITEM)


def test_an_alias_the_map_cannot_resolve_is_ambiguous_and_does_not_crash():
    out, refusals = apply_grain_rules(
        _owner_skeleton("MIN(zz.o_totalprice)"),
        primary_source=LINEITEM,
        directions={"o": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
        alias_to_fqn=lambda alias: None,
    )
    assert [r["code"] for r in refusals] == [AMBIGUOUS_OWNER]


def test_a_source_qualified_column_resolves_to_the_source_without_a_catalog():
    out, refusals = apply_grain_rules(
        _owner_skeleton("SUM(lineitem.l_extendedprice)", joins=[]),
        primary_source=LINEITEM,
        directions={},
        catalog_columns=None,
        one_to_many_supported=lambda: True,
    )
    assert refusals == []
    assert (out["measures"][0]["_grain"], out["measures"][0]["_owner_table"]) == (SOURCE, LINEITEM)


def test_a_mixed_table_refusal_names_the_tables_and_not_the_join_aliases():
    out, refusals = apply_grain_rules(
        _owner_skeleton("SUM(l_extendedprice * o.o_totalprice)"),
        primary_source=LINEITEM,
        directions={"o": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    assert [r["code"] for r in refusals] == [FAN_OUT_MEASURE]
    assert "mixes columns from lineitem, orders." in refusals[0]["reason"]


def test_owner_table_text_names_a_join_node_by_its_table_and_the_source_by_its_short_name():
    nodes = {"o": {"table": ORDERS}}
    assert _owner_table_text("o", nodes, LINEITEM) == "orders"
    assert _owner_table_text(SOURCE, nodes, LINEITEM) == "lineitem"
    # An owner that is not a joined node is passed through as text (apply_grain_rules never produces one).
    assert _owner_table_text("ghost", nodes, LINEITEM) == "ghost"


# ---- composed measures: the ratio takes its components' grain when they agree -------------------------------


def test_a_composed_ratio_takes_the_grain_of_agreeing_components_and_is_mixed_otherwise():
    source_only = _skeleton(
        LINEITEM,
        _LINEITEM_SOURCE_JOINS,
        [],
        [("sum_l", "SUM(l_extendedprice)"), ("sum_q", "SUM(l_quantity)")],
    )
    source_only["measures"].append(
        {"name": "ratio", "expr": "MEASURE(sum_l) / MEASURE(sum_q)", "_token": "C:ratio", "_composed": True}
    )
    out, _ = apply_grain_rules(
        source_only,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    ratio = next(m for m in out["measures"] if m["name"] == "ratio")
    assert (ratio["_grain"], ratio["_owner_table"]) == (SOURCE, LINEITEM)

    lookup_only = _skeleton(
        LINEITEM,
        _LINEITEM_SOURCE_JOINS,
        [],
        [("min_o", "MIN(orders.o_totalprice)"), ("max_o", "MAX(orders.o_totalprice)")],
    )
    lookup_only["measures"].append(
        {"name": "spread", "expr": "MEASURE(min_o) / MEASURE(max_o)", "_token": "C:spread", "_composed": True}
    )
    out, _ = apply_grain_rules(
        lookup_only,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    spread = next(m for m in out["measures"] if m["name"] == "spread")
    assert (spread["_grain"], spread["_owner_table"]) == ("orders", ORDERS)

    mixed = _skeleton(
        LINEITEM,
        _LINEITEM_SOURCE_JOINS,
        [],
        [("min_o", "MIN(orders.o_totalprice)"), ("sum_l", "SUM(l_extendedprice)")],
    )
    mixed["measures"].append(
        {"name": "ratio", "expr": "MEASURE(min_o) / MEASURE(sum_l)", "_token": "C:ratio", "_composed": True}
    )
    out, _ = apply_grain_rules(
        mixed,
        primary_source=LINEITEM,
        directions={"orders": "many_to_one"},
        catalog_columns=TPCH,
        one_to_many_supported=lambda: True,
    )
    ratio = next(m for m in out["measures"] if m["name"] == "ratio")
    assert (ratio["_grain"], ratio["_owner_table"]) == ("mixed", "mixed")
