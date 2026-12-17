"""Validation gate: the totals check (SQL shape and verdicts), the proof per field, and the status rules."""

from sqlglot import parse_one

from src.validation_engine import (
    MATCH,
    MISMATCH,
    composed_component_names,
    field_proofs,
    public_totals_check,
    run_totals_check,
    where_columns,
)

NOT_CHECKED_OUTCOME = "NOT_CHECKED"
MV = "main.metric_views.sales_mv"
SOURCE_FIELDS = {
    "SUM,amount": {
        "kind": "measure",
        "name": "total_amount",
        "expr": "SUM(amount)",
        "owner_table": "main.sales.orders",
        "grain": "source",
    },
    "region": {
        "kind": "dimension",
        "name": "region",
        "expr": "region",
        "owner_table": "main.sales.orders",
        "grain": "source",
    },
}
SOURCE_SCOPE = {"source": "main.sales.orders", "joins": []}


class _TotalsWarehouse:
    """Answers the totals pair: the original (aggregates keyed by alias) and the MEASURE query."""

    def __init__(self, base, mv):
        self.base = dict(base)
        self.mv = dict(mv)
        self.sql = []

    def get_table_version(self, table):
        return 7

    def execute_fetchall(self, sql, **kwargs):
        return []

    def execute(self, sql, **kwargs):
        self.sql.append(sql)
        answers = self.mv if "MEASURE(" in sql else self.base
        names = [e.alias_or_name for e in parse_one(sql, read="databricks").expressions]
        return {
            "manifest": {
                "schema": {"columns": [{"name": n, "type_name": "DOUBLE"} for n in names]},
                "truncated": False,
            },
            "result": {"data_array": [[str(answers[n]) for n in names]]},
        }


def _base_sql(warehouse):
    return [s for s in warehouse.sql if "MEASURE(" not in s]


# ---- totals check -------------------------------------------------------------------------------------


def test_totals_match_compares_the_source_aggregate_with_the_measure():
    wh = _TotalsWarehouse(base={"total_amount": 10.0}, mv={"total_amount": 10.0})
    out = run_totals_check(wh, MV, SOURCE_FIELDS, SOURCE_SCOPE)
    assert out["total_amount"]["outcome"] == MATCH
    assert out["total_amount"]["table"] == "main.sales.orders"
    base = _base_sql(wh)[0]
    assert "main.sales.orders VERSION AS OF 7" in base and "WHERE" not in base
    assert any("MEASURE(total_amount)" in sql for sql in wh.sql)


def test_totals_mismatch_reports_both_totals_and_the_table():
    wh = _TotalsWarehouse(base={"total_amount": 10.0}, mv={"total_amount": 12.0})
    out = run_totals_check(wh, MV, SOURCE_FIELDS, SOURCE_SCOPE)
    assert out["total_amount"]["outcome"] == MISMATCH
    assert out["total_amount"]["reason"] == "measure total_amount total differs from main.sales.orders: 10.0 vs 12.0"
    stored = public_totals_check(out)
    assert stored["total_amount"] == {
        "outcome": MISMATCH,
        "table": "main.sales.orders",
        "reason": "measure total_amount total differs from main.sales.orders",
    }


LINEITEM_FIELDS = {
    "SUM,l_extendedprice": {
        "kind": "measure",
        "name": "total_price",
        "expr": "SUM(lineitem.l_extendedprice)",
        "owner_table": "main.sales.lineitem",
        "grain": "lineitem",
    },
}
ONE_TO_MANY_SCOPE = {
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


def test_one_to_many_measure_is_totals_checked_on_its_own_table_with_a_semi_join():
    wh = _TotalsWarehouse(base={"total_price": 5.0}, mv={"total_price": 5.0})
    out = run_totals_check(wh, MV, LINEITEM_FIELDS, ONE_TO_MANY_SCOPE)
    assert out["total_price"]["outcome"] == MATCH
    assert out["total_price"]["table"] == "main.sales.lineitem"
    base = " ".join(_base_sql(wh)[0].split())
    assert "SUM(l_extendedprice)" in base
    assert "FROM main.sales.lineitem VERSION AS OF 7 AS t" in base
    assert "EXISTS(SELECT 1 FROM main.sales.orders VERSION AS OF 7 AS s WHERE t.l_orderkey = s.o_orderkey)" in base


def test_lookup_measures_are_skipped_and_nothing_runs_for_them():
    fields = {
        "MIN,n_name": {
            "kind": "measure",
            "name": "first_nation",
            "expr": "MIN(n_name)",
            "owner_table": "main.sales.nation",
            "grain": "nation",
        },
    }
    scope = {
        "source": "main.sales.orders",
        "joins": [
            {
                "name": "nation",
                "table": "main.sales.nation",
                "parent": "main.sales.orders",
                "cardinality": None,
                "on": [["main.sales.orders", "o_nationkey", "main.sales.nation", "n_nationkey"]],
                "complex": False,
            }
        ],
    }
    wh = _TotalsWarehouse(base={}, mv={})
    out = run_totals_check(wh, MV, fields, scope)
    assert out["first_nation"]["outcome"] == NOT_CHECKED_OUTCOME
    assert "lookup" in out["first_nation"]["reason"]
    assert wh.sql == []


def test_composed_measures_are_not_totals_checked_but_name_their_components():
    fields = {
        **SOURCE_FIELDS,
        "compose#abcd1234": {
            "kind": "measure",
            "name": "ratio",
            "expr": "MEASURE(total_amount) / MEASURE(total_amount2)",
            "owner_table": "main.sales.orders",
            "grain": "source",
        },
    }
    wh = _TotalsWarehouse(base={"total_amount": 1.0}, mv={"total_amount": 1.0})
    out = run_totals_check(wh, MV, fields, SOURCE_SCOPE)
    assert out["ratio"]["outcome"] == NOT_CHECKED_OUTCOME
    assert composed_component_names(fields["compose#abcd1234"]) == ["total_amount", "total_amount2"]


def test_a_measure_on_a_table_behind_a_row_filter_is_not_checked():
    wh = _TotalsWarehouse(base={"total_amount": 1.0}, mv={"total_amount": 1.0})
    out = run_totals_check(wh, MV, SOURCE_FIELDS, SOURCE_SCOPE, blocked_tables={"main.sales.orders"})
    assert out["total_amount"]["outcome"] == NOT_CHECKED_OUTCOME
    assert "row filter or column mask" in out["total_amount"]["reason"]
    assert wh.sql == []


def test_without_a_view_scope_no_measure_is_checked():
    out = run_totals_check(_TotalsWarehouse({}, {}), MV, SOURCE_FIELDS, None)
    assert out["total_amount"]["outcome"] == NOT_CHECKED_OUTCOME


# ---- proof per field ----------------------------------------------------------------------------------


def _match(measures=(), dimensions=(), sql="SELECT 1"):
    return {"outcome": MATCH, "measures": list(measures), "dimensions": list(dimensions), "rewritten_sql": sql}


def test_a_dimension_in_a_where_clause_is_proven_too():
    records = [_match(measures=["total_amount"], sql="SELECT MEASURE(total_amount) AS t FROM mv WHERE region = 'EU'")]
    proofs = {p["name"]: p for p in field_proofs(SOURCE_FIELDS, records, {})}
    assert proofs["region"]["proven_by"] == "example" and proofs["region"]["example"] == 1
    assert proofs["total_amount"]["proven_by"] == "example"


def test_original_fan_out_and_not_covered_records_prove_nothing():
    records = [
        {
            "outcome": "ORIGINAL_FAN_OUT",
            "measures": ["total_amount"],
            "dimensions": ["region"],
            "rewritten_sql": "SELECT 1",
        },
        {"outcome": "NOT_COVERED", "measures": ["total_amount"], "dimensions": ["region"], "rewritten_sql": None},
    ]
    proofs = field_proofs(SOURCE_FIELDS, records, {})
    assert all(p["proven_by"] is None for p in proofs)


def test_a_totals_match_proves_its_measure_and_a_composed_measure_follows_its_components():
    fields = {
        **SOURCE_FIELDS,
        "SUM,amount2": {
            "kind": "measure",
            "name": "total_amount2",
            "expr": "SUM(amount2)",
            "owner_table": "main.sales.orders",
            "grain": "source",
        },
        "compose#abcd1234": {
            "kind": "measure",
            "name": "ratio",
            "expr": "MEASURE(total_amount) / MEASURE(total_amount2)",
            "owner_table": "main.sales.orders",
            "grain": "source",
        },
    }
    totals = {"total_amount": {"outcome": MATCH}, "total_amount2": {"outcome": MATCH}}
    proofs = {p["name"]: p["proven_by"] for p in field_proofs(fields, [], totals)}
    assert proofs["total_amount"] == "totals"
    assert proofs["ratio"] == "components"


def test_where_columns_reads_only_the_where_clause():
    assert where_columns("SELECT MEASURE(a) AS a FROM mv WHERE b = 1 AND c IN (1, 2)") == {"b", "c"}
    assert where_columns("SELECT MEASURE(a) AS a FROM mv") == set()


# ---- status rules -------------------------------------------------------------------------------------


def test_status_rules_follow_the_outcomes_and_the_proof():
    from app.backend.routes import workflow as workflow_module

    status = workflow_module._validation_status_from_outcomes
    assert status(["MATCH"]) == "VALIDATED"
    assert status(["MATCH"], unvalidated_dimensions=["country"]) == "PARTIALLY_VALIDATED"
    assert status(["MATCH"], unvalidated_measures=["total_amount"]) == "NOT_VALIDATED"
    assert status(["NOT_COVERED"], totals_outcomes=["MATCH"]) == "NOT_VALIDATED"
    assert status(["MATCH", "MISMATCH"]) == "VALIDATION_FAILED"
    assert status(["MATCH"], totals_outcomes=["MISMATCH"]) == "VALIDATION_FAILED"
    assert status(["STALE_MATERIALIZATION", "INCONCLUSIVE_EMPTY"]) == "NOT_VALIDATED"
