"""Pure-Python discovery pipeline over an in-memory list of queries (no Spark).

Test harness: it chains parse_query, extract_spjg, rank_profiles and PatternTrie so tests can run the shared
modules together on a small corpus.
"""

import logging
import time
from collections import Counter, namedtuple
from dataclasses import dataclass, field
from typing import Any, Dict, List

from src.ast_parser import ParsedQuery, parse_query
from src.config import PipelineConfig
from src.feature_ranker import build_feature_rank, reorder_feature_vector
from src.pattern_trie import PatternTrie
from src.spjg_extractor import SPJGProfile, extract_spjg

logger = logging.getLogger(__name__)


@dataclass
class QueryRecord:
    """A query extracted from system.query.history with its metadata."""

    statement_text: str
    total_duration_ms: float
    execution_duration_ms: float = 0.0


@dataclass
class PipelineResult:
    """Output of a pipeline run."""

    trie: PatternTrie
    top_patterns: List[Dict[str, Any]]
    stats: Dict[str, Any] = field(default_factory=dict)


def run_pipeline_local(
    queries: List[QueryRecord],
    config: PipelineConfig,
) -> PipelineResult:
    """Run the parse, SPJG, ranking and trie stages on a local list of QueryRecords."""
    t0 = time.time()
    input_query_count = len(queries)

    # Stage 1: Parse
    logger.info("Stage 1: Parsing %d queries...", input_query_count)
    parsed: List[ParsedQuery] = [parse_query(q.statement_text) for q in queries]
    sqlglot_count = sum(1 for p in parsed if p.parse_method == "sqlglot")
    logger.info(
        "  Parsed: %d sqlglot, %d regex fallback",
        sqlglot_count,
        len(parsed) - sqlglot_count,
    )

    # Stage 2: SPJG feature extraction
    logger.info("Stage 2: Extracting SPJG features...")
    profiles: List[SPJGProfile] = [extract_spjg(p) for p in parsed]
    unsupported_union_queries = sum(1 for p in profiles if not p.metric_view_compatible)
    supported_pairs = [(profile, query) for profile, query in zip(profiles, queries) if profile.metric_view_compatible]
    profiles = [profile for profile, _ in supported_pairs]
    queries = [query for _, query in supported_pairs]
    total_features = sum(len(p.features) for p in profiles)
    logger.info(
        "  Extracted %d features across %d supported queries",
        total_features,
        len(profiles),
    )
    if unsupported_union_queries:
        logger.info(
            "  Skipped %d query row(s) during mining because UNION queries are not supported yet",
            unsupported_union_queries,
        )

    # Stage 3: Deduplicate by fingerprint, aggregate stats
    logger.info("Stage 3: Deduplicating by query fingerprint...")
    deduped = _deduplicate_profiles(profiles, queries)
    logger.info("  %d unique patterns from %d queries", len(deduped), len(queries))

    # Stage 4: Filter by frequency and duration thresholds
    logger.info("Stage 4: Filtering by impact thresholds...")
    filtered = _filter_by_impact(deduped, config)
    logger.info("  %d patterns pass thresholds", len(filtered))

    if not filtered:
        logger.warning("No patterns pass filtering. Returning empty result.")
        trie = PatternTrie()
        return PipelineResult(
            trie=trie,
            top_patterns=[],
            stats={
                "total_queries": input_query_count,
                "supported_queries": len(queries),
                "unsupported_union_queries": unsupported_union_queries,
                "patterns_found": 0,
            },
        )

    # Stage 5: Rank features globally
    logger.info("Stage 5: Ranking features globally by frequency...")
    ranking = rank_profiles(
        [entry["profile"] for entry in filtered],
        min_support=config.min_support,
    )
    logger.info(
        "  %d frequent features, %d pruned",
        len(ranking.feature_rank),
        len(ranking.feature_frequencies) - len(ranking.feature_rank),
    )

    # Stage 6: Build Pattern Trie
    logger.info("Stage 6: Building Pattern Trie...")
    trie = PatternTrie()
    for entry, ranked_vector in zip(filtered, ranking.ranked_vectors):
        trie.insert(
            feature_vector=ranked_vector,
            query_id=entry["fingerprint"],
            duration_ms=entry["avg_duration_ms"],
            complexity=entry["profile"].complexity_score,
        )

    trie.prune(min_support=config.min_support)
    summary = trie.summary()
    logger.info(
        "  Trie built: %d nodes, %d leaves, max depth %d",
        summary["total_nodes"],
        summary["leaf_count"],
        summary["max_depth"],
    )

    # Stage 7: Extract top patterns
    logger.info("Stage 7: Extracting top patterns...")
    top_patterns = trie.top_patterns(k=50, min_depth=1)
    logger.info("  Found %d patterns", len(top_patterns))

    elapsed = time.time() - t0
    stats = {
        "total_queries": input_query_count,
        "supported_queries": len(queries),
        "unsupported_union_queries": unsupported_union_queries,
        "unique_patterns": len(deduped),
        "patterns_after_filter": len(filtered),
        "frequent_features": len(ranking.feature_rank),
        "trie_nodes": summary["total_nodes"],
        "trie_max_depth": summary["max_depth"],
        "top_patterns_count": len(top_patterns),
        "elapsed_seconds": round(elapsed, 2),
    }
    logger.info("Pipeline complete in %.1fs", elapsed)

    return PipelineResult(
        trie=trie,
        top_patterns=top_patterns,
        stats=stats,
    )


# ---------------------------------------------------------------------------
# Deduplication and aggregation
# ---------------------------------------------------------------------------


@dataclass
class _AggEntry:
    profile: SPJGProfile
    fingerprint: str
    count: int = 0
    total_duration_ms: float = 0.0
    total_execution_ms: float = 0.0
    example_sql: str = ""


RankResult = namedtuple("RankResult", "feature_frequencies feature_rank ranked_vectors")


def rank_profiles(profiles, min_support: int = 2, weights=None) -> RankResult:
    """Global feature rank as the discovery notebook computes it.

    A feature's weighted frequency is the sum over profiles of weight x distinct feature count. Features below
    min_support are dropped, and each profile's vector is reordered by the global rank. weights defaults to 1.
    """
    weights = [1] * len(profiles) if weights is None else weights
    frequencies: Counter = Counter()
    for profile, weight in zip(profiles, weights):
        unique = set(profile.feature_vector)
        for feature in unique:
            frequencies[feature] += int(weight) * len(unique)
    _frequent, feature_rank = build_feature_rank(dict(frequencies), min_support=min_support)
    return RankResult(
        feature_frequencies=dict(frequencies),
        feature_rank=feature_rank,
        ranked_vectors=[reorder_feature_vector(p.feature_vector, feature_rank) for p in profiles],
    )


def _deduplicate_profiles(
    profiles: List[SPJGProfile],
    queries: List[QueryRecord],
) -> List[Dict[str, Any]]:
    """Group identical query patterns (same fingerprint), aggregate stats."""
    agg: Dict[str, _AggEntry] = {}

    for profile, query in zip(profiles, queries):
        fp = profile.parsed_query.fingerprint
        if fp not in agg:
            agg[fp] = _AggEntry(
                profile=profile,
                fingerprint=fp,
                example_sql=query.statement_text[:2000],
            )
        entry = agg[fp]
        entry.count += 1
        entry.total_duration_ms += query.total_duration_ms
        entry.total_execution_ms += query.execution_duration_ms

    return [
        {
            "profile": e.profile,
            "fingerprint": e.fingerprint,
            "frequency": e.count,
            "total_duration_ms": e.total_duration_ms,
            "avg_duration_ms": e.total_duration_ms / e.count if e.count else 0,
            "avg_execution_ms": e.total_execution_ms / e.count if e.count else 0,
            "example_sql": e.example_sql,
        }
        for e in agg.values()
    ]


def _filter_by_impact(
    entries: List[Dict[str, Any]],
    config: PipelineConfig,
) -> List[Dict[str, Any]]:
    """Filter patterns by frequency, duration, complexity, and compute waste."""
    result = []
    for entry in entries:
        freq = entry["frequency"]
        avg_sec = entry["avg_duration_ms"] / 1000.0
        complexity = entry["profile"].complexity_score
        daily_waste = freq * avg_sec

        if freq < config.min_frequency:
            continue
        if complexity < config.min_complexity:
            continue
        if daily_waste < config.min_daily_compute_waste_sec:
            continue

        result.append(entry)

    return result
