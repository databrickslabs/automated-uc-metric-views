"""A keyed expression dimension whose AST is only in a member pattern's example still reaches the view.

A merged pattern can carry date_trunc('MONTH', o_orderdate) as a keyed dimension even when none of the group's
example SQLs has it. The generator must still emit that dimension, or the materialization planner finds no grain.
Member pattern examples supply keyed ASTs only (a keyed token is an HMAC of the normalized expression, so the same
token is the same expression); they never drive lineage or source choice.
"""

from src.ast_parser import parse_query
from src.metric_view_generator import _resolve_best_example_sql_context
from src.spjg_extractor import outer_query_mining_tokens

ORDERS = "demo_catalog.tpch.orders"
GROUP_EXAMPLE = f"SELECT o.o_orderpriority, SUM(o.o_totalprice) AS revenue FROM {ORDERS} o GROUP BY o.o_orderpriority"
MEMBER_EXAMPLE = (
    f"SELECT date_trunc('MONTH', o.o_orderdate) AS m, o.o_orderpriority, SUM(o.o_totalprice) AS revenue "
    f"FROM {ORDERS} o GROUP BY date_trunc('MONTH', o.o_orderdate), o.o_orderpriority"
)


def _keyed_token() -> str:
    dims = outer_query_mining_tokens(parse_query(MEMBER_EXAMPLE))["dimensions"]
    return next(d["token"] for d in dims if "#" in str(d["token"]))


def test_member_examples_supply_a_keyed_dimension_ast_missing_from_the_group():
    token = _keyed_token()
    without = _resolve_best_example_sql_context([GROUP_EXAMPLE], [ORDERS], [token], ["SUM,o_totalprice"])
    assert token not in without["expression_asts"]
    with_members = _resolve_best_example_sql_context(
        [GROUP_EXAMPLE],
        [ORDERS],
        [token],
        ["SUM,o_totalprice"],
        keyed_ast_sqls=[MEMBER_EXAMPLE],
    )
    assert token in with_members["expression_asts"]


def test_member_examples_never_change_the_lineage_context():
    token = _keyed_token()
    base = _resolve_best_example_sql_context([GROUP_EXAMPLE], [ORDERS], [token], ["SUM,o_totalprice"])
    with_members = _resolve_best_example_sql_context(
        [GROUP_EXAMPLE],
        [ORDERS],
        [token],
        ["SUM,o_totalprice"],
        keyed_ast_sqls=[MEMBER_EXAMPLE],
    )
    assert with_members["query_ast"].sql() == base["query_ast"].sql()
    assert with_members["derived_expressions"] == base["derived_expressions"]


def test_generate_passes_member_example_sqls_for_keyed_asts(monkeypatch):
    import src.metric_view_generator as gen_module

    seen = {}

    def capture(*args, **kwargs):
        seen["keyed_ast_sqls"] = kwargs.get("keyed_ast_sqls")
        raise RuntimeError("stop after context resolution")

    monkeypatch.setattr(gen_module, "_resolve_best_example_sql_context", capture)
    gen = gen_module.MetricViewGenerator.__new__(gen_module.MetricViewGenerator)
    gen.executor = None
    gen.join_cardinality_mode = "off"
    gen.last_cardinality_warnings = []
    gen._cardinality_cache = {}
    group = {
        "group_id": "g1",
        "source_tables": [ORDERS],
        "dimensions": ["o_orderpriority"],
        "measures": ["SUM,o_totalprice"],
        "example_sqls": [GROUP_EXAMPLE],
        "member_example_sqls": [MEMBER_EXAMPLE],
    }
    try:
        gen.generate(group)
    except RuntimeError:
        pass
    assert seen.get("keyed_ast_sqls") == [MEMBER_EXAMPLE]


def test_workflow_collects_member_example_and_alternative_sqls(monkeypatch):
    from backend.routes import workflow as workflow_module

    monkeypatch.setattr(workflow_module, "fetch_one", lambda sql, params=None: {"member_pattern_ids": ["p1", "p2"]})
    monkeypatch.setattr(
        workflow_module,
        "fetch_all",
        lambda sql, params=None: [
            {"example_sql": "SELECT 1", "alternative_example_sqls": ["SELECT 2", "SELECT 1"]},
            {"example_sql": None, "alternative_example_sqls": '["SELECT 3"]'},
        ],
    )
    assert workflow_module._member_example_sqls("g1") == ["SELECT 1", "SELECT 2", "SELECT 3"]
    assert workflow_module._member_example_sqls("g1", limit=2) == ["SELECT 1", "SELECT 2"]
