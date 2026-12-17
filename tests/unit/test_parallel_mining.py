import hashlib
from copy import deepcopy

from src.feature_ranker import build_feature_rank, reorder_feature_vector
from src.parallel_mining import (
    RankedTrieRecord,
    build_parallel_trie_from_shards,
    build_trie_from_ranked_records,
    merge_tries_deterministically,
)
from src.pattern_merger import merge_patterns
from src.pattern_trie import PatternTrie
from src.zero_dim_diagnostics import SCHEMA_COMPAT_STRIPPED, classify_zero_dimension_group


def _shard_by_first_feature(records):
    """Groups ranked records by RankedTrieRecord.shard_key, as the discovery notebook does."""
    shards = {}
    for record in records:
        if record.feature_vector:
            shards.setdefault(record.shard_key, []).append(record)
    return {key: shards[key] for key in sorted(shards)}


def _make_ranked_records():
    raw_rows = [
        {
            "query_id": "q_orders_sum",
            "features": [
                "J:table(main.sales.orders)",
                "G:dim(main.sales.orders.region)",
                "A:func(SUM,main.sales.orders.amount)",
            ],
            "weight": 10,
            "duration_ms": 1000.0,
            "complexity": 2.0,
        },
        {
            "query_id": "q_orders_count",
            "features": [
                "J:table(main.sales.orders)",
                "G:dim(main.sales.orders.region)",
                "A:func(COUNT,main.sales.orders.id)",
            ],
            "weight": 5,
            "duration_ms": 800.0,
            "complexity": 2.0,
        },
        {
            "query_id": "q_usage_sum",
            "features": [
                "J:table(system.billing.usage)",
                "G:dim(workspace_name)",
                "A:func(SUM,usage_quantity)",
            ],
            "weight": 7,
            "duration_ms": 900.0,
            "complexity": 2.0,
        },
        {
            "query_id": "q_usage_count",
            "features": [
                "J:table(system.billing.usage)",
                "G:dim(workspace_name)",
                "A:func(COUNT,workspace_id)",
            ],
            "weight": 3,
            "duration_ms": 700.0,
            "complexity": 2.0,
        },
    ]

    feature_frequencies = {}
    for row in raw_rows:
        unique_features = set(row["features"])
        rank_weight = int(row["weight"]) * len(unique_features)
        for feature in unique_features:
            feature_frequencies[feature] = feature_frequencies.get(feature, 0) + rank_weight
    _, feature_rank = build_feature_rank(feature_frequencies, min_support=1)

    ranked_records = []
    for row in raw_rows:
        ranked_records.append(
            RankedTrieRecord(
                feature_vector=tuple(reorder_feature_vector(row["features"], feature_rank)),
                query_id=row["query_id"],
                duration_ms=float(row["duration_ms"]),
                complexity=float(row["complexity"]),
                weight=int(row["weight"]),
            )
        )
    return ranked_records


def test_reorder_feature_vector_deduplicates_duplicate_prefix_features():
    repeated = [
        "J:table(tpcds.sf_10000.date_dim)",
        "J:table(tpcds.sf_10000.date_dim)",
        "J:table(tpcds.sf_10000.date_dim)",
        "G:dim(cd_gender)",
    ]
    _, feature_rank = build_feature_rank(
        {feature: 10 for feature in set(repeated)},
        min_support=1,
    )

    ranked = reorder_feature_vector(repeated, feature_rank)

    assert ranked.count("J:table(tpcds.sf_10000.date_dim)") == 1
    assert len(ranked) == 2


def _patterns_for_stability(trie: PatternTrie):
    patterns = trie.top_patterns(k=None, min_depth=2)
    for pattern in patterns:
        pattern["pattern_id"] = hashlib.sha256("|".join(sorted(pattern.get("path", []))).encode()).hexdigest()[:16]
        pattern["full_features"] = list(pattern.get("path", []))
        pattern["example_sql"] = ""
        pattern["lineage_resolution_quality"] = 1.0
    return patterns


def test_parallel_trie_matches_single_trie_exactly():
    records = _make_ranked_records()
    single_trie, _ = build_trie_from_ranked_records(records)
    shard_map = _shard_by_first_feature(records)
    parallel_trie, parallel_stats = build_parallel_trie_from_shards(shard_map, max_workers=2)

    assert parallel_stats["workers_used"] == 2
    assert single_trie.summary() == parallel_trie.summary()
    assert single_trie.top_patterns(k=None, min_depth=2) == parallel_trie.top_patterns(k=None, min_depth=2)


def test_parallel_merge_is_deterministic_even_if_shards_are_reordered():
    records = _make_ranked_records()
    shard_map = _shard_by_first_feature(records)

    shard_tries = {}
    for shard_key, shard_records in shard_map.items():
        trie, _ = build_trie_from_ranked_records(shard_records)
        shard_tries[shard_key] = trie

    merged_forward = merge_tries_deterministically(shard_tries)
    merged_reverse = merge_tries_deterministically({k: shard_tries[k] for k in reversed(list(shard_tries.keys()))})

    assert merged_forward.summary() == merged_reverse.summary()
    assert merged_forward.top_patterns(k=None, min_depth=2) == merged_reverse.top_patterns(k=None, min_depth=2)


def test_parallel_trie_preserves_pattern_and_group_ids():
    records = _make_ranked_records()
    single_trie, _ = build_trie_from_ranked_records(records)
    parallel_trie, _ = build_parallel_trie_from_shards(
        _shard_by_first_feature(records),
        max_workers=2,
    )

    baseline_patterns = _patterns_for_stability(single_trie)
    parallel_patterns = _patterns_for_stability(parallel_trie)

    assert [(p["pattern_id"], p["path"], p["member_query_ids"]) for p in baseline_patterns] == [
        (p["pattern_id"], p["path"], p["member_query_ids"]) for p in parallel_patterns
    ]

    catalog_columns = {
        "main.sales.orders": {"region", "amount", "id"},
        "system.billing.usage": {"usage_quantity", "workspace_id", "workspace_name"},
    }
    catalog_column_types = {
        "main.sales.orders": {"amount": "double", "id": "bigint"},
        "system.billing.usage": {"usage_quantity": "double", "workspace_id": "bigint"},
    }
    catalog_table_types = {
        "main.sales.orders": "MANAGED",
        "system.billing.usage": "MANAGED",
    }

    baseline_groups = merge_patterns(
        baseline_patterns,
        catalog_columns=catalog_columns,
        catalog_column_types=catalog_column_types,
        catalog_table_types=catalog_table_types,
    )
    parallel_groups = merge_patterns(
        parallel_patterns,
        catalog_columns=catalog_columns,
        catalog_column_types=catalog_column_types,
        catalog_table_types=catalog_table_types,
    )

    assert [
        (
            group["group_id"],
            group["group_signature"],
            group["source_tables"],
            group["dimensions"],
            group["measures"],
            group["member_pattern_ids"],
        )
        for group in baseline_groups
    ] == [
        (
            group["group_id"],
            group["group_signature"],
            group["source_tables"],
            group["dimensions"],
            group["measures"],
            group["member_pattern_ids"],
        )
        for group in parallel_groups
    ]


def test_parallel_merge_remains_deterministic_with_adaptive_support():
    records = _make_ranked_records()
    single_trie, _ = build_trie_from_ranked_records(records)
    parallel_trie, _ = build_parallel_trie_from_shards(
        _shard_by_first_feature(records),
        max_workers=2,
    )

    baseline_patterns = _patterns_for_stability(single_trie)
    parallel_patterns = _patterns_for_stability(parallel_trie)

    catalog_columns = {
        "main.sales.orders": {"region", "amount", "id"},
        "system.billing.usage": {"usage_quantity", "workspace_id", "workspace_name"},
    }
    catalog_column_types = {
        "main.sales.orders": {"amount": "double", "id": "bigint"},
        "system.billing.usage": {"usage_quantity": "double", "workspace_id": "bigint"},
    }
    catalog_table_types = {
        "main.sales.orders": "MANAGED",
        "system.billing.usage": "MANAGED",
    }

    baseline_groups = merge_patterns(
        baseline_patterns,
        catalog_columns=catalog_columns,
        catalog_column_types=catalog_column_types,
        catalog_table_types=catalog_table_types,
        feature_support_bootstrap_n=128,
        feature_support_stability_weight=0.2,
        feature_support_adaptive_types=("G", "A"),
    )
    parallel_groups = merge_patterns(
        parallel_patterns,
        catalog_columns=catalog_columns,
        catalog_column_types=catalog_column_types,
        catalog_table_types=catalog_table_types,
        feature_support_bootstrap_n=128,
        feature_support_stability_weight=0.2,
        feature_support_adaptive_types=("G", "A"),
    )

    assert [
        (
            group["group_id"],
            group["group_signature"],
            group["source_tables"],
            group["dimensions"],
            group["measures"],
            group["member_pattern_ids"],
            group["dimension_support"],
            group["measure_support"],
        )
        for group in baseline_groups
    ] == [
        (
            group["group_id"],
            group["group_signature"],
            group["source_tables"],
            group["dimensions"],
            group["measures"],
            group["member_pattern_ids"],
            group["dimension_support"],
            group["measure_support"],
        )
        for group in parallel_groups
    ]


def test_zero_dim_classification_is_stable_for_parallel_and_single_merge_outputs():
    records = _make_ranked_records()
    single_trie, _ = build_trie_from_ranked_records(records)
    parallel_trie, _ = build_parallel_trie_from_shards(
        _shard_by_first_feature(records),
        max_workers=2,
    )

    baseline_patterns = _patterns_for_stability(single_trie)
    parallel_patterns = _patterns_for_stability(parallel_trie)
    catalog_columns = {
        "main.sales.orders": {"region", "amount", "id"},
        "system.billing.usage": {"usage_quantity", "workspace_id", "workspace_name"},
    }
    catalog_column_types = {
        "main.sales.orders": {"amount": "double", "id": "bigint"},
        "system.billing.usage": {"usage_quantity": "double", "workspace_id": "bigint"},
    }
    catalog_table_types = {
        "main.sales.orders": "MANAGED",
        "system.billing.usage": "MANAGED",
    }

    baseline_groups = merge_patterns(
        baseline_patterns,
        catalog_columns=catalog_columns,
        catalog_column_types=catalog_column_types,
        catalog_table_types=catalog_table_types,
    )
    parallel_groups = merge_patterns(
        parallel_patterns,
        catalog_columns=catalog_columns,
        catalog_column_types=catalog_column_types,
        catalog_table_types=catalog_table_types,
    )

    assert baseline_groups and parallel_groups
    baseline_group = deepcopy(baseline_groups[0])
    parallel_group = deepcopy(parallel_groups[0])
    baseline_member_patterns = [
        pattern for pattern in baseline_patterns if pattern["pattern_id"] in baseline_group["member_pattern_ids"]
    ]
    parallel_member_patterns = [
        pattern for pattern in parallel_patterns if pattern["pattern_id"] in parallel_group["member_pattern_ids"]
    ]
    for group in (baseline_group, parallel_group):
        group["dimensions"] = []
        group["dimension_support"] = {
            "G:dim(nonexistent_dimension)": {
                "selected": False,
                "weighted_support": 10.0,
                "support_ratio": 1.0,
                "feature_type": "G",
            }
        }
        group["derived_expressions"] = {}

    baseline_classification = classify_zero_dimension_group(
        baseline_group,
        member_patterns=baseline_member_patterns,
        cached_columns=catalog_columns,
    )
    parallel_classification = classify_zero_dimension_group(
        parallel_group,
        member_patterns=parallel_member_patterns,
        cached_columns=catalog_columns,
    )

    assert baseline_classification["category"] == SCHEMA_COMPAT_STRIPPED
    assert parallel_classification["category"] == SCHEMA_COMPAT_STRIPPED
    assert baseline_classification["evidence"] == parallel_classification["evidence"]


def test_source_table_recovery_is_deterministic_under_pattern_reordering():
    patterns = [
        {
            "pattern_id": "recover-a",
            "full_features": [
                "J:table(tpcds.sf_10000.customer)",
                "J:table(tpcds.sf_10000.store_sales)",
                "G:dim(cd_gender)",
                "A:func(SUM,ss_net_profit)",
            ],
            "frequency": 30,
            "impact_score": 300.0,
            "compute_waste_sec": 300.0,
            "example_sql": (
                "SELECT cd_gender, SUM(ss_net_profit) "
                "FROM tpcds.sf_10000.customer c, tpcds.sf_10000.customer_demographics cd, "
                "tpcds.sf_10000.store_sales ss "
                "WHERE c.c_customer_sk = ss.ss_customer_sk "
                "AND c.c_current_cdemo_sk = cd.cd_demo_sk "
                "GROUP BY cd_gender"
            ),
        },
        {
            "pattern_id": "recover-b",
            "full_features": [
                "J:table(tpcds.sf_10000.customer)",
                "J:table(tpcds.sf_10000.store_sales)",
                "G:dim(cd_gender)",
                "A:func(COUNT,*)",
            ],
            "frequency": 10,
            "impact_score": 100.0,
            "compute_waste_sec": 100.0,
            "example_sql": (
                "SELECT cd_gender, COUNT(*) "
                "FROM tpcds.sf_10000.customer c, tpcds.sf_10000.customer_demographics cd, "
                "tpcds.sf_10000.store_sales ss "
                "WHERE c.c_customer_sk = ss.ss_customer_sk "
                "AND c.c_current_cdemo_sk = cd.cd_demo_sk "
                "GROUP BY cd_gender"
            ),
        },
    ]

    kwargs = dict(
        catalog_columns={
            "tpcds.sf_10000.customer": {"c_customer_sk", "c_current_cdemo_sk"},
            "tpcds.sf_10000.customer_demographics": {"cd_demo_sk", "cd_gender"},
            "tpcds.sf_10000.store_sales": {"ss_customer_sk", "ss_net_profit"},
        },
        catalog_column_types={
            "tpcds.sf_10000.store_sales": {"ss_net_profit": "double"},
        },
        catalog_table_types={
            "tpcds.sf_10000.customer": "MANAGED",
            "tpcds.sf_10000.customer_demographics": "MANAGED",
            "tpcds.sf_10000.store_sales": "MANAGED",
        },
    )

    forward = merge_patterns(patterns, **kwargs)
    reverse = merge_patterns(list(reversed(patterns)), **kwargs)

    assert [
        (
            group["group_id"],
            group["source_tables"],
            group["dimensions"],
            group["measures"],
            group.get("group_state"),
            group.get("suppression_reason"),
        )
        for group in forward
    ] == [
        (
            group["group_id"],
            group["source_tables"],
            group["dimensions"],
            group["measures"],
            group.get("group_state"),
            group.get("suppression_reason"),
        )
        for group in reverse
    ]
