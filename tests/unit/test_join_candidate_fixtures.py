"""Multi-table join generation against sanitized stored candidate payloads.

Fixtures are real `metric_view_candidates` rows (catalog renamed to demo_catalog.tpch).
They reproduce the production defect where mined join features name ON columns without
table ownership, which produced `source.c_custkey = customer.c_custkey` (wrong owner) and
duplicate joins per table, and the warehouse rejected the DDL with UNRESOLVED_COLUMN.
"""

import json
import re
from pathlib import Path

import pytest

from src.ast_parser import parse_query
from src.metric_view_generator import _parse_join_feature, _prepare_bindable_skeleton

FIXTURES = Path(__file__).parent / "fixtures" / "join_candidates"
CATALOG = json.loads((FIXTURES / "tpch_catalog.json").read_text())
FACT_TABLES = {"demo_catalog.tpch.orders", "demo_catalog.tpch.lineitem"}
CASES = [
    "three_table_orders_customer_nation",
    "five_table_orders_star_with_lineitem",
    "five_table_no_measures",
]


def _load(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text())


def _build(name: str):
    fx = _load(name)
    pq = parse_query(fx["example_sql"])
    skeleton, removed, chosen = _prepare_bindable_skeleton(
        spine_tables=fx["source_tables"],
        spine_joins=fx["join_features"],
        spine_dims=fx["dimensions"],
        spine_measures=fx["measures"],
        derived_expressions={},
        expression_asts=None,
        query_ast=pq.ast,
        lineage_graph=pq.lineage_graph,
        catalog_columns=CATALOG,
        catalog_column_types=None,
        comment="fixture",
        allow_unresolved_without_catalog=False,
    )
    return fx, skeleton, removed, chosen


def _owner_map(skeleton: dict) -> dict:
    """Qualifier (`source` or join alias) -> physical table."""
    mapping = {"source": skeleton["source"]}
    for join in skeleton.get("joins") or []:
        mapping[join["name"]] = join["source"]
    return mapping


@pytest.mark.parametrize("name", ["three_table_orders_customer_nation", "five_table_orders_star_with_lineitem"])
def test_primary_source_is_fact_table_when_measures_present(name):
    """Measures name fact columns (AVG(o_totalprice) -> orders), so the owner is the fact table."""
    _, skeleton, _, chosen = _build(name)
    assert chosen in FACT_TABLES, f"primary source should be a fact table, got {chosen}"
    assert skeleton["source"] == chosen


def test_primary_source_without_measures_is_a_joined_table():
    """No measure signal: dimensions alone cannot identify a fact, so only validity is asserted."""
    fx, skeleton, _, chosen = _build("five_table_no_measures")
    assert chosen in fx["source_tables"]
    assert skeleton["source"] == chosen


@pytest.mark.parametrize("name", CASES)
def test_each_other_table_joined_exactly_once(name):
    fx, skeleton, _, _ = _build(name)
    joined = [j["source"] for j in skeleton.get("joins") or []]
    assert len(joined) == len(set(joined)), f"duplicate joins: {joined}"
    expected = set(fx["source_tables"]) - {skeleton["source"]}
    assert set(joined) == expected, f"joined={sorted(joined)} expected={sorted(expected)}"


@pytest.mark.parametrize("name", CASES)
def test_join_predicates_reference_owning_tables(name):
    _, skeleton, _, _ = _build(name)
    owners = _owner_map(skeleton)
    assert skeleton.get("joins"), "multi-table candidate must produce joins"
    for join in skeleton["joins"]:
        terms = [t.strip() for t in re.split(r"\s+AND\s+", join["on"]) if t.strip()]
        assert terms, f"empty ON for {join['name']}"
        for term in terms:
            m = re.fullmatch(r"(\w+)\.(\w+)\s*=\s*(\w+)\.(\w+)", term)
            assert m, f"unexpected predicate shape: {term!r}"
            lq, lcol, rq, rcol = m.groups()
            assert lq in owners and rq in owners, f"unknown qualifier in {term!r}"
            assert lcol in CATALOG[owners[lq]], f"{lcol} is not a column of {owners[lq]} ({term!r})"
            assert rcol in CATALOG[owners[rq]], f"{rcol} is not a column of {owners[rq]} ({term!r})"
            # The joined table must be one side of its own predicate.
            assert join["name"] in (lq, rq), f"predicate does not touch joined alias: {term!r}"


@pytest.mark.parametrize("name", CASES)
def test_all_dimensions_and_measures_bind(name):
    _, _, removed, _ = _build(name)
    assert removed == [], f"bindings dropped after join repair: {removed}"


def test_yaml_nests_snowflake_hop_under_its_parent_join():
    """nation hangs off customer: it must be a nested join, not a sibling referencing customer."""
    import yaml

    from src.metric_view_generator import _doc_to_yaml

    _, skeleton, _, _ = _build("three_table_orders_customer_nation")
    doc = yaml.safe_load(_doc_to_yaml(dict(skeleton)))
    top = {j["name"]: j for j in doc["joins"]}
    assert "nation" not in top, "snowflake hop must not be a top-level join"
    assert [j["name"] for j in top["customer"]["joins"]] == ["nation"]
    assert top["customer"]["joins"][0]["on"].startswith("customer.")


def test_parse_join_feature_declines_ambiguous_pairs():
    """ON:c_custkey,o_custkey has no table ownership; emitting a predicate would be a guess."""
    assert _parse_join_feature("J:join(INNER,demo_catalog.tpch.customer,ON:c_custkey,o_custkey)") is None


def test_parse_join_feature_keeps_single_key_and_same_name_keys():
    single = _parse_join_feature("J:join(INNER,lake.workspaces,ON:workspace_id)")
    assert single == {
        "name": "workspaces",
        "source": "lake.workspaces",
        "on": "source.workspace_id = workspaces.workspace_id",
        "_join_kind": "INNER",
    }
