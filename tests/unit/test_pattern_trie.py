from src.pattern_trie import PatternTrie


def test_top_patterns_can_return_branch_prefixes():
    trie = PatternTrie()
    trie.insert(
        [
            "J:table(system.billing.usage)",
            "G:dim(workspace_name)",
            "A:func(SUM,usage_quantity)",
        ],
        query_id="q1",
        duration_ms=1000.0,
        weight=10,
    )
    trie.insert(
        [
            "J:table(system.billing.usage)",
            "G:dim(workspace_name)",
            "A:func(SUM,usage_usd)",
        ],
        query_id="q2",
        duration_ms=1000.0,
        weight=5,
    )

    patterns = trie.top_patterns(k=None, min_depth=2)

    assert any(
        pattern["path"]
        == [
            "J:table(system.billing.usage)",
            "G:dim(workspace_name)",
        ]
        for pattern in patterns
    ), patterns


def test_top_patterns_keep_member_query_ids_for_branch_patterns():
    trie = PatternTrie()
    trie.insert(
        ["J:table(system.billing.usage)", "G:dim(workspace_name)", "A:func(SUM,usage_quantity)"],
        query_id="q1",
        weight=2,
    )
    trie.insert(
        ["J:table(system.billing.usage)", "G:dim(workspace_name)", "A:func(SUM,usage_usd)"],
        query_id="q2",
        weight=1,
    )

    patterns = trie.top_patterns(k=None, min_depth=2)
    branch = next(
        pattern
        for pattern in patterns
        if pattern["path"]
        == [
            "J:table(system.billing.usage)",
            "G:dim(workspace_name)",
        ]
    )

    assert set(branch["member_query_ids"]) == {"q1", "q2"}


def test_node_impact_is_compute_waste_and_ignores_complexity():
    trie = PatternTrie()
    trie.insert(feature_vector=["F:orders"], query_id="q1", duration_ms=2000.0, complexity=3.0, weight=5)
    node = trie.root.children["F:orders"]
    assert node.compute_waste_sec == 10.0
    assert node.impact_score == 10.0
