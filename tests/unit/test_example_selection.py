"""Example choice for a pattern follows its consensus features, not the example's extra dimensions or joins.

A pattern merges member fingerprints. The revenue group's single example was a 5-table variant with region and
r_name, while the consensus was customer, lineitem, nation and orders. These tests pin the fit ranking.
"""

from __future__ import annotations

from src.example_selection import (
    DEFAULT_ALTERNATIVE_COUNT,
    alternative_example_sqls,
    fit_score,
    rank_member_examples,
)

T = "aumv_e2e_catalog.e2e_src"
CONSENSUS = [
    "G:dim(c_mktsegment)",
    "G:dim(n_name)",
    "A:func(SUM,o_totalprice)",
    f"J:table({T}.customer)",
    f"J:table({T}.lineitem)",
    f"J:table({T}.nation)",
    f"J:table({T}.orders)",
]
MATCH_SQL = f"SELECT c.c_mktsegment, SUM(o.o_totalprice) FROM {T}.orders o JOIN {T}.customer c GROUP BY c.c_mktsegment"
MATCH_LONG_SQL = MATCH_SQL + " ORDER BY 1"  # same features, longer text
EXTRA_SQL = (
    f"SELECT r.r_name, c.c_mktsegment, SUM(o.o_totalprice) FROM {T}.orders o JOIN {T}.customer c "
    f"JOIN {T}.region r GROUP BY r.r_name, c.c_mktsegment"
)


def _candidate(fingerprint, features, sql, quality=0.0):
    return {
        "fingerprint": fingerprint,
        "features": features,
        "example_sql": sql,
        "resolution_quality": quality,
    }


def test_consensus_matching_example_beats_the_one_with_extra_region_and_r_name():
    extra = _candidate(
        "fp-extra",
        CONSENSUS + ["G:dim(r_name)", "G:dim(region)", f"J:table({T}.region)"],
        EXTRA_SQL,
        quality=1.0,  # higher lineage quality must not outrank the fit
    )
    match_a = _candidate("fp-match-a", CONSENSUS, MATCH_SQL, quality=0.5)
    match_b = _candidate("fp-match-b", CONSENSUS, MATCH_LONG_SQL, quality=0.5)

    ranked = rank_member_examples(CONSENSUS, [extra, match_a, match_b])

    assert ranked[0]["fingerprint"] in {"fp-match-a", "fp-match-b"}
    assert ranked[-1]["fingerprint"] == "fp-extra"
    assert ranked[0]["fit"] == 1.0


def test_ties_on_fit_go_to_quality_then_shorter_example_then_fingerprint():
    low_quality = _candidate("fp-a", CONSENSUS, MATCH_SQL, quality=0.2)
    high_quality = _candidate("fp-b", CONSENSUS, MATCH_LONG_SQL, quality=0.9)
    ranked = rank_member_examples(CONSENSUS, [low_quality, high_quality])
    assert [c["fingerprint"] for c in ranked] == ["fp-b", "fp-a"]

    shorter = _candidate("fp-z", CONSENSUS, MATCH_SQL, quality=0.5)
    longer = _candidate("fp-y", CONSENSUS, MATCH_LONG_SQL, quality=0.5)
    ranked = rank_member_examples(CONSENSUS, [longer, shorter])
    assert ranked[0]["fingerprint"] == "fp-z"


def test_absent_join_features_are_penalized_on_top_of_the_overlap():
    base = fit_score(CONSENSUS, CONSENSUS)
    with_extra_join = fit_score(CONSENSUS, CONSENSUS + [f"J:table({T}.region)"])
    with_extra_dim = fit_score(CONSENSUS, CONSENSUS + ["G:dim(region)"])
    assert base == 1.0
    assert with_extra_join < with_extra_dim < base
    assert round(with_extra_join, 4) == round(7 / 8 - 0.25, 4)


def test_quoted_and_backticked_features_match_the_consensus():
    quoted = [f.replace("G:dim(", 'G:dim("').replace(")", '")') if f.startswith("G:dim(") else f for f in CONSENSUS]
    assert fit_score(CONSENSUS, quoted) == 1.0


def test_a_member_without_an_example_is_never_chosen_for_the_example():
    no_sql = _candidate("fp-nosql", CONSENSUS, "", quality=1.0)
    with_sql = _candidate("fp-sql", CONSENSUS[:3], MATCH_SQL, quality=0.0)
    ranked = rank_member_examples(CONSENSUS, [no_sql, with_sql])
    assert ranked[0]["fingerprint"] == "fp-sql"
    assert alternative_example_sqls(ranked) == [MATCH_SQL]


def test_alternatives_are_the_top_distinct_examples_capped_at_three():
    assert DEFAULT_ALTERNATIVE_COUNT == 3
    candidates = [
        _candidate(f"fp-{i}", CONSENSUS, f"SELECT {i} FROM {T}.orders GROUP BY 1", quality=1.0 - i / 10)
        for i in range(5)
    ]
    duplicate = _candidate("fp-dup", CONSENSUS, "SELECT 0 FROM " + T + ".orders GROUP BY 1 ; ", quality=0.99)
    ranked = rank_member_examples(CONSENSUS, candidates + [duplicate])
    alts = alternative_example_sqls(ranked)
    assert len(alts) == 3
    assert len(set(alts)) == 3
    assert alts[0] == "SELECT 0 FROM " + T + ".orders GROUP BY 1"


# ---- greedy coverage order ------------------------------------------------------------------


def test_coverage_order_takes_new_measures_then_new_dimensions_then_fit():
    from src.example_selection import coverage_order

    candidates = [
        {"measures": ["a"], "dimensions": ["d"], "fit": 0.1},
        {"measures": ["a"], "dimensions": ["d"], "fit": 0.9},  # same coverage as 0, better fit: wins the tie
        {"measures": ["b"], "dimensions": [], "fit": 0.0},  # new measure: beats any new dimension
        {"measures": [], "dimensions": ["e"], "fit": 0.5},  # new dimension only
    ]
    assert coverage_order(candidates, 4) == [1, 2, 3, 0]


def test_coverage_order_respects_the_limit_and_keeps_the_fetch_order_on_full_ties():
    from src.example_selection import coverage_order

    same = [{"measures": ["a"], "dimensions": ["d"], "fit": 0.0} for _ in range(5)]
    assert coverage_order(same, 2) == [0, 1]
    assert coverage_order([], 10) == []
