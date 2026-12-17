"""Join cardinality guard: many-to-one verification with mocked constraints and probes."""

import pytest

from src.join_cardinality import (
    CODE_NOT_MANY_TO_ONE,
    CODE_UNVERIFIED,
    MODE_OFF,
    MODE_STRICT,
    MODE_WARN,
    _hop_terms,
    check_joins_against_warehouse,
    evaluate_join_cardinality,
    fetch_unique_constraints,
    normalize_cardinality_mode,
    probe_has_duplicates,
)
from src.metric_view_generator import BindingDropGenerationError, MetricViewGenerator

CUSTOMER_JOIN = {"name": "customer", "source": "demo.tpch.customer", "on": "source.o_custkey = customer.c_custkey"}
NATION_HOP = {"name": "nation", "source": "demo.tpch.nation", "on": "customer.c_nationkey = nation.n_nationkey"}
LINEITEM_JOIN = {"name": "lineitem", "source": "demo.tpch.lineitem", "on": "source.o_orderkey = lineitem.l_orderkey"}


def _no_constraints(_table):
    return []


def _probe_returning(mapping):
    """probe(table, cols) -> mapping[(table, cols)] (True=duplicates, False=unique, None=unverified)."""
    calls = []

    def probe(table, cols):
        calls.append((table, tuple(cols)))
        value = mapping.get((table, tuple(cols)), False)
        if isinstance(value, Exception):
            raise value
        return value

    probe.calls = calls
    return probe


# ---- parsing ----------------------------------------------------------------------------------------


def test_hop_terms_read_the_joined_side_of_a_single_key():
    table, cols, _on, _parent, _parent_cols = _hop_terms(CUSTOMER_JOIN)
    assert table == "demo.tpch.customer"
    assert cols == ("c_custkey",)


def test_hop_terms_read_nested_snowflake_hops_from_the_parent_alias():
    _table, cols, _on, _parent, _parent_cols = _hop_terms(NATION_HOP)
    assert cols == ("n_nationkey",)


def test_hop_terms_support_composite_keys_in_on_order():
    join = {"name": "t", "source": "demo.x.t", "on": "source.a = t.x AND source.b = t.y"}
    assert _hop_terms(join)[1] == ("x", "y")


def test_hop_terms_are_none_when_no_term_names_the_joined_alias():
    assert _hop_terms({"name": "t", "source": "demo.x.t", "on": "source.a = source.b"}) is None
    assert _hop_terms({"name": "t", "source": "demo.x.t", "on": "a > b"}) is None


# ---- decisions ----------------------------------------------------------------------------------------


def test_unique_primary_key_passes_without_probing():
    probe = _probe_returning({})
    problems = evaluate_join_cardinality(
        [CUSTOMER_JOIN],
        constraints_fn=lambda t: [frozenset({"c_custkey"})],
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert problems == []
    assert probe.calls == []


def test_non_unique_key_is_refused_in_strict_with_the_detail_text():
    probe = _probe_returning({("demo.tpch.lineitem", ("l_orderkey",)): True})
    problems = evaluate_join_cardinality(
        [LINEITEM_JOIN],
        constraints_fn=_no_constraints,
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert len(problems) == 1
    assert problems[0]["code"] == CODE_NOT_MANY_TO_ONE
    assert problems[0]["detail"] == (
        "join lineitem ON source.o_orderkey = lineitem.l_orderkey: lineitem.l_orderkey is not unique"
    )


def test_unverified_probe_error_is_refused_in_strict():
    probe = _probe_returning({("demo.tpch.customer", ("c_custkey",)): RuntimeError("timeout")})
    problems = evaluate_join_cardinality(
        [CUSTOMER_JOIN],
        constraints_fn=_no_constraints,
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert problems[0]["code"] == CODE_UNVERIFIED
    assert "could not be verified" in problems[0]["detail"]


def test_probe_returning_none_is_unverified():
    probe = _probe_returning({("demo.tpch.customer", ("c_custkey",)): None})
    problems = evaluate_join_cardinality(
        [CUSTOMER_JOIN],
        constraints_fn=_no_constraints,
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert problems[0]["code"] == CODE_UNVERIFIED


def test_warn_mode_returns_the_problems_for_the_caller_to_record():
    probe = _probe_returning({("demo.tpch.lineitem", ("l_orderkey",)): True})
    problems = evaluate_join_cardinality(
        [LINEITEM_JOIN],
        constraints_fn=_no_constraints,
        probe_fn=probe,
        mode=MODE_WARN,
    )
    assert [p["code"] for p in problems] == [CODE_NOT_MANY_TO_ONE]


def test_composite_key_with_a_matching_constraint_passes_regardless_of_column_order():
    join = {"name": "t", "source": "demo.x.t", "on": "source.a = t.y AND source.b = t.x"}
    probe = _probe_returning({})
    problems = evaluate_join_cardinality(
        [join],
        constraints_fn=lambda t: [frozenset({"x", "y"})],
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert problems == []
    assert probe.calls == []


def test_composite_key_is_probed_with_all_columns_together():
    join = {"name": "t", "source": "demo.x.t", "on": "source.a = t.x AND source.b = t.y"}
    probe = _probe_returning({("demo.x.t", ("x", "y")): True})
    problems = evaluate_join_cardinality(
        [join],
        constraints_fn=_no_constraints,
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert probe.calls == [("demo.x.t", ("x", "y"))]
    assert problems[0]["detail"] == "join t ON source.a = t.x AND source.b = t.y: t.(x, y) is not unique"


def test_nested_hop_is_checked_too():
    # nation repeats, and customer.c_nationkey repeats too (many customers share a nation): many_to_many
    probe = _probe_returning(
        {("demo.tpch.nation", ("n_nationkey",)): True, ("demo.tpch.customer", ("c_nationkey",)): True}
    )
    problems = evaluate_join_cardinality(
        [CUSTOMER_JOIN, NATION_HOP],
        constraints_fn=lambda t: [frozenset({"c_custkey"})],
        probe_fn=probe,
        mode=MODE_STRICT,
    )
    assert ("demo.tpch.nation", ("n_nationkey",)) in probe.calls
    assert [p["join"] for p in problems] == ["nation"]


def test_off_mode_never_calls_the_constraint_lookup_or_probe():
    probe = _probe_returning({("demo.tpch.lineitem", ("l_orderkey",)): True})
    seen = []

    def constraints(table):
        seen.append(table)
        return []

    assert (
        evaluate_join_cardinality(
            [LINEITEM_JOIN],
            constraints_fn=constraints,
            probe_fn=probe,
            mode=MODE_OFF,
        )
        == []
    )
    assert probe.calls == [] and seen == []


def test_probe_result_is_cached_per_table_and_key():
    probe = _probe_returning({})
    cache = {}
    evaluate_join_cardinality(
        [CUSTOMER_JOIN, CUSTOMER_JOIN], constraints_fn=_no_constraints, probe_fn=probe, mode=MODE_STRICT, cache=cache
    )
    assert probe.calls == [("demo.tpch.customer", ("c_custkey",))]


def test_unknown_mode_normalises_to_strict(caplog):
    assert normalize_cardinality_mode("bogus") == MODE_STRICT
    assert normalize_cardinality_mode("") == MODE_STRICT
    assert normalize_cardinality_mode(" WARN ") == MODE_WARN


# ---- warehouse SQL shape (fake executor) ------------------------------------------------------------


class FakeExecutor:
    def __init__(self, duplicate_tables=(), constraints=None, fail=False):
        self.sql = []
        self.duplicate_tables = set(duplicate_tables)
        self.constraints = constraints or []
        self.fail = fail

    def execute_fetchall(self, sql):
        self.sql.append(sql)
        if self.fail:
            raise RuntimeError("warehouse unavailable")
        if "information_schema.table_constraints" in sql:
            return [[name, col] for name, cols in self.constraints for col in cols]
        if "HAVING COUNT(*) > 1" in sql:
            return [[1]] if any(f"`{t.rsplit('.', 1)[-1]}`" in sql for t in self.duplicate_tables) else []
        return []


def test_fetch_unique_constraints_groups_columns_per_constraint():
    ex = FakeExecutor(constraints=[("pk_customer", ["c_custkey"]), ("uq_pair", ["a", "b"])])
    assert sorted(map(sorted, fetch_unique_constraints(ex.execute_fetchall, "demo.tpch.customer"))) == [
        ["a", "b"],
        ["c_custkey"],
    ]


def test_probe_sql_is_exact_and_null_safe_for_composite_keys():
    ex = FakeExecutor()
    assert probe_has_duplicates(ex.execute_fetchall, "demo.tpch.lineitem", ["l_orderkey", "l_linenumber"]) is False
    sql = ex.sql[-1]
    assert sql == (
        "/* aumv:probe */ SELECT 1 FROM `demo`.`tpch`.`lineitem` WHERE `l_orderkey` IS NOT NULL AND `l_linenumber` IS NOT NULL "
        "GROUP BY `l_orderkey`, `l_linenumber` HAVING COUNT(*) > 1 LIMIT 1"
    )


def test_warehouse_wrapper_refuses_a_fan_out_hop_and_passes_a_unique_one():
    ex = FakeExecutor(duplicate_tables=["demo.tpch.lineitem"])
    problems = check_joins_against_warehouse([CUSTOMER_JOIN, LINEITEM_JOIN], ex.execute_fetchall, mode=MODE_STRICT)
    assert [p["join"] for p in problems] == ["lineitem"]
    assert problems[0]["code"] == CODE_NOT_MANY_TO_ONE


def test_warehouse_failure_is_unverified_not_passed():
    ex = FakeExecutor(fail=True)
    problems = check_joins_against_warehouse([CUSTOMER_JOIN], ex.execute_fetchall, mode=MODE_STRICT)
    assert problems[0]["code"] == CODE_UNVERIFIED


# ---- generator enforcement (no LLM, no warehouse) -----------------------------------------------------


class _GenStub:
    """Carries only the attributes _enforce_join_cardinality reads."""

    def __init__(self, mode, executor):
        self.join_cardinality_mode = mode
        self.executor = executor
        self._cardinality_cache = {}
        self.last_cardinality_warnings = []


def test_generator_refuses_a_fan_out_join_in_strict_with_a_diagnostic_and_no_ddl():
    stub = _GenStub(MODE_STRICT, FakeExecutor(duplicate_tables=["demo.tpch.lineitem"]))
    with pytest.raises(BindingDropGenerationError) as exc:
        MetricViewGenerator._enforce_join_cardinality(stub, [CUSTOMER_JOIN, LINEITEM_JOIN])
    diagnostics = exc.value.diagnostics
    assert diagnostics["failure_code"] == CODE_NOT_MANY_TO_ONE
    assert diagnostics["user_summary"].startswith("join lineitem ON source.o_orderkey = lineitem.l_orderkey")


def test_generator_allows_and_records_warnings_in_warn_mode():
    stub = _GenStub(MODE_WARN, FakeExecutor(duplicate_tables=["demo.tpch.lineitem"]))
    MetricViewGenerator._enforce_join_cardinality(stub, [LINEITEM_JOIN])
    assert [w["code"] for w in stub.last_cardinality_warnings] == [CODE_NOT_MANY_TO_ONE]


def test_generator_without_an_executor_skips_the_guard_offline():
    """No warehouse means no evidence source: offline generation is not the production path."""
    stub = _GenStub(MODE_STRICT, None)
    MetricViewGenerator._enforce_join_cardinality(stub, [LINEITEM_JOIN])
    assert stub.last_cardinality_warnings == []


def test_generator_with_an_executor_that_cannot_probe_refuses_in_strict():
    stub = _GenStub(MODE_STRICT, FakeExecutor(fail=True))
    with pytest.raises(BindingDropGenerationError) as exc:
        MetricViewGenerator._enforce_join_cardinality(stub, [CUSTOMER_JOIN])
    assert exc.value.diagnostics["failure_code"] == CODE_UNVERIFIED


def test_generator_off_mode_skips_everything():
    stub = _GenStub(MODE_OFF, None)
    MetricViewGenerator._enforce_join_cardinality(stub, [LINEITEM_JOIN])
    assert stub.last_cardinality_warnings == []


# ---- source selection driven by the guard ------------------------------------------------------------


def _star_skeleton(duplicate_tables, one_to_many_supported=True, member_grains=None):
    """Build the 5-table star from the sanitized fixture with a warehouse fake that repeats the duplicate tables."""
    import json
    from pathlib import Path

    from src.ast_parser import parse_query
    from src.join_cardinality import classify_joins_against_warehouse
    from src.metric_view_generator import _prepare_bindable_skeleton

    fixtures = Path(__file__).parent / "fixtures" / "join_candidates"
    fx = json.loads((fixtures / "five_table_orders_star_with_lineitem.json").read_text())
    tpch = json.loads((fixtures / "tpch_catalog.json").read_text())
    pq = parse_query(fx["example_sql"])
    executor = FakeExecutor(duplicate_tables=duplicate_tables)
    cache: dict = {}

    def cardinality_check(joins, candidate=None):
        problems = check_joins_against_warehouse(
            joins,
            executor.execute_fetchall,
            mode=MODE_STRICT,
            cache=cache,
            primary_source=candidate,
        )
        return problems[0] if problems else None

    def hop_directions(joins, candidate):
        records = classify_joins_against_warehouse(
            joins,
            executor.execute_fetchall,
            primary_source=candidate,
            cache=cache,
        )
        return {r["join"]: r["direction"] for r in records if r["direction"]}

    return _prepare_bindable_skeleton(
        spine_tables=fx["source_tables"],
        spine_joins=fx["join_features"],
        spine_dims=fx["dimensions"],
        spine_measures=fx["measures"],
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns=tpch,
        catalog_column_types=None,
        comment="star",
        allow_unresolved_without_catalog=False,
        cardinality_check=cardinality_check,
        hop_directions=hop_directions,
        one_to_many_supported=lambda: one_to_many_supported,
        member_grains=member_grains,
    )


def test_repeated_lineitem_key_keeps_orders_as_source_and_drops_the_unread_one_to_many_hop():
    """lineitem repeats the order key: orders stays the source, and lineitem is one_to_many (not a refusal).
    No field reads lineitem in this fixture, so the hop is not emitted."""
    skeleton, removed, chosen = _star_skeleton(duplicate_tables=["demo_catalog.tpch.lineitem"])
    assert chosen == "demo_catalog.tpch.orders"
    assert skeleton["source"] == "demo_catalog.tpch.orders"
    assert removed == []
    assert all(j["source"] != "demo_catalog.tpch.lineitem" for j in skeleton.get("joins") or [])


def test_source_choice_does_not_depend_on_one_to_many_support_when_nothing_reads_the_repeated_table():
    skeleton, _removed, chosen = _star_skeleton(
        duplicate_tables=["demo_catalog.tpch.lineitem"], one_to_many_supported=False
    )
    assert chosen == "demo_catalog.tpch.orders"
    assert all(j["source"] != "demo_catalog.tpch.lineitem" for j in skeleton.get("joins") or [])


def test_guard_refuses_when_no_candidate_source_is_many_to_one():
    with pytest.raises(BindingDropGenerationError) as exc:
        _star_skeleton(duplicate_tables=["demo_catalog.tpch.lineitem", "demo_catalog.tpch.orders"])
    assert exc.value.diagnostics["failure_code"] == CODE_NOT_MANY_TO_ONE
    assert "refused_sources" in exc.value.diagnostics["technical"]


def test_hop_terms_read_the_joined_side_when_the_join_alias_is_on_the_left_of_the_equality():
    join = {"name": "customer", "source": "demo.tpch.customer", "on": "customer.c_custkey = source.o_custkey"}
    table, cols, on, parent, parent_cols = _hop_terms(join)
    assert (table, cols, parent, parent_cols) == ("demo.tpch.customer", ("c_custkey",), "source", ("o_custkey",))
    assert on == join["on"]


def test_hop_terms_read_composite_keys_with_the_alias_on_the_left():
    join = {
        "name": "lineitem",
        "source": "demo.tpch.lineitem",
        "on": "lineitem.l_orderkey = orders.o_orderkey AND lineitem.l_linenumber = orders.o_linenumber",
    }
    table, cols, _on, parent, parent_cols = _hop_terms(join)
    assert cols == ("l_orderkey", "l_linenumber")
    assert parent_cols == ("o_orderkey", "o_linenumber")
    assert parent == "orders"


@pytest.mark.parametrize(
    "on",
    ["customer.c_custkey = customer.c_nationkey", "customer.c_custkey = customer.c_custkey"],
)
def test_hop_terms_are_none_when_both_sides_of_a_term_use_the_joined_alias(on):
    assert _hop_terms({"name": "customer", "source": "demo.tpch.customer", "on": on}) is None
