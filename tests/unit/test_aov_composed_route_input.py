"""The aov seed (SUM(o_totalprice) / COUNT(*)) reaches the YAML as a composed measure.

The generate route builds the group dict from the candidate row. It must carry composed_components,
otherwise extract_spine files the COMPOSE measure as downstream and the view loses the ratio.
"""

from __future__ import annotations

from src.ast_parser import parse_query
from src.metric_view_generator import _doc_to_yaml, _prepare_bindable_skeleton, _resolve_best_example_sql_context
from src.pattern_merger import _parse_features
from src.spine_extractor import extract_spine
from src.spjg_extractor import extract_spjg

AOV_SQL = (
    "SELECT o.o_orderpriority, SUM(o.o_totalprice) / COUNT(*) AS aov FROM demo_catalog.src.orders o "
    "WHERE o.o_orderdate >= DATE '1995-01-01' GROUP BY o.o_orderpriority"
)


def _route_group(row_composed: bool) -> dict:
    prof = extract_spjg(parse_query(AOV_SQL))
    parsed = _parse_features(sorted(prof.feature_vector))
    group = {
        "source_tables": ["demo_catalog.src.orders"],
        "join_features": [],
        "dimensions": sorted(parsed["dimensions"]),
        "measures": sorted(parsed["measures"]),
        "predicates": [],
        "windows": [],
        "window_measures": [],
        "example_sql": AOV_SQL,
        "group_id": "aov",
        "derived_expressions": dict(prof.derived_expressions),
    }
    if row_composed:
        group["composed_components"] = parsed["composed"]
    return group


def _yaml_for(group: dict) -> str:
    spine = extract_spine(group)
    ctx = _resolve_best_example_sql_context(
        [group["example_sql"]],
        spine["spine_tables"],
        spine["spine_dimensions"],
        spine["spine_measures"],
        dict(group["derived_expressions"]),
        {},
    )
    skeleton, _removed, _src = _prepare_bindable_skeleton(
        spine_tables=spine["spine_tables"],
        spine_joins=spine["spine_joins"],
        spine_dims=spine["spine_dimensions"],
        spine_measures=spine["spine_measures"],
        derived_expressions=ctx["derived_expressions"],
        expression_asts=ctx["expression_asts"],
        query_ast=ctx["query_ast"],
        lineage_graph=ctx["lineage_graph"],
        catalog_columns=None,
        catalog_column_types=None,
        comment="aov",
        allow_unresolved_without_catalog=True,
        join_attributions=None,
        composed_expressions=ctx["composed_expressions"],
    )
    return _doc_to_yaml(skeleton)


def test_aov_seed_yaml_has_composed_ratio_when_group_carries_components():
    yaml = _yaml_for(_route_group(row_composed=True))
    assert "expr: MEASURE(sum_o_totalprice) / MEASURE(count)" in yaml


def test_route_group_without_components_drops_the_ratio():
    # Documents the cause: without composed_components the COMPOSE measure is downstream and never emitted.
    yaml = _yaml_for(_route_group(row_composed=False))
    assert "MEASURE(sum_o_totalprice) / MEASURE(count)" not in yaml


def test_generate_route_passes_composed_components_to_the_generator():
    # The generate route builds the generator input inline from the metric_view_candidates row.
    import inspect

    import app.backend.routes.workflow as workflow_module

    source = inspect.getsource(workflow_module._execute_generate_mv)
    assert '"composed_components": _json_field_dict(group, "composed_components")' in source
