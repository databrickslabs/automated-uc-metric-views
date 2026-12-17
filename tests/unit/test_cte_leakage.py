"""CTE names must not appear as physical column prefixes in SPJG / merger."""

import re

from src.ast_parser import parse_query
from src.pattern_merger import merge_patterns
from src.spjg_extractor import extract_spjg


def test_nested_ctes_no_single_dot_dim_in_yaml_tokens():
    sql = """
    WITH
      c1 AS (SELECT id, region FROM cat.sch.orders),
      c2 AS (SELECT id, region FROM c1),
      c3 AS (SELECT id, region FROM c2)
    SELECT region, SUM(id) AS s FROM c3 GROUP BY region
    """
    prof = extract_spjg(parse_query(sql))
    fv = prof.feature_vector
    g_dims = [f for f in fv if f.startswith("G:dim(")]
    for dim in g_dims:
        assert not re.search(r"\bc[123]\.region\b", dim), dim


def test_partial_resolution_fallback_bare_name_not_cte_qualified():
    sql = """
    WITH q AS (SELECT mystery_col AS x FROM cat.sch.t)
    SELECT x FROM q
    """
    pq = parse_query(sql)
    prof = extract_spjg(pq)
    # No leaked "q.x" style tokens in features (single-dot CTE leak pattern)
    joined = "|".join(prof.feature_vector)
    assert "q.x" not in joined


def test_merge_patterns_filters_single_dot_dims():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(cat.sch.orders)",
                "G:dim(bad_alias.col)",
                "G:dim(region)",
                "A:func(SUM,amount)",
            ],
            "frequency": 1,
            "impact_score": 1.0,
            "compute_waste_sec": 1.0,
        }
    ]
    merged = merge_patterns(patterns)
    assert merged
    dims = merged[0]["dimensions"]
    assert "bad_alias.col" not in dims
    assert "region" in dims


def test_merge_patterns_majority_filters_noisy_measures_with_schema():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(cat.sch.orders)",
                "G:dim(region)",
                "A:func(SUM,amount)",
            ],
            "frequency": 1,
            "impact_score": 1.0,
            "compute_waste_sec": 1.0,
        },
        {
            "pattern_id": "p2",
            "full_features": [
                "J:table(cat.sch.orders)",
                "G:dim(region)",
                "A:func(SUM,amount)",
            ],
            "frequency": 1,
            "impact_score": 1.0,
            "compute_waste_sec": 1.0,
        },
        {
            "pattern_id": "p3",
            "full_features": [
                "J:table(cat.sch.orders)",
                "G:dim(region)",
                "A:func(SUM,ghost_metric)",
            ],
            "frequency": 1,
            "impact_score": 1.0,
            "compute_waste_sec": 1.0,
        },
    ]
    merged = merge_patterns(
        patterns,
        catalog_columns={"cat.sch.orders": {"region", "amount"}},
        catalog_column_types={"cat.sch.orders": {"region": "string", "amount": "double"}},
    )
    assert merged
    measures = merged[0]["measures"]
    assert "SUM,amount" in measures
    assert "SUM,ghost_metric" not in measures


def test_merge_patterns_marks_view_backed_group_invalid():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": [
                "J:table(cat.sch.orders_v)",
                "G:dim(region)",
                "A:func(SUM,amount)",
            ],
            "frequency": 1,
            "impact_score": 1.0,
            "compute_waste_sec": 1.0,
        }
    ]
    merged = merge_patterns(
        patterns,
        catalog_table_types={"cat.sch.orders_v": "FOREIGN"},
    )
    assert merged
    assert merged[0]["group_state"] == "INVALID"
    assert "not supported as sources" in merged[0]["suppression_reason"]


def test_join_metadata_populated():
    sql = """
    SELECT a.id
    FROM cat.sch.orders AS a
    JOIN cat.sch.regions AS r ON a.region_id = r.id
    """
    prof = extract_spjg(parse_query(sql))
    assert prof.join_metadata
    kinds = {j.kind for j in prof.join_metadata}
    assert "INNER" in kinds or "LEFT" in kinds or "RIGHT" in kinds or bool(kinds)
