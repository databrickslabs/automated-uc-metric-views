"""Helpers for exact, deterministic parallel trie construction."""

from __future__ import annotations

import multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Dict, Mapping, Sequence

from .pattern_trie import PatternTrie


@dataclass(frozen=True, slots=True)
class RankedTrieRecord:
    """Ranked trie input row after applying the global feature order."""

    feature_vector: tuple[str, ...]
    query_id: str
    duration_ms: float = 0.0
    complexity: float = 1.0
    weight: int = 1

    @property
    def shard_key(self) -> str:
        return self.feature_vector[0] if self.feature_vector else ""


def build_trie_from_ranked_records(
    records: Sequence[RankedTrieRecord],
) -> tuple[PatternTrie, dict]:
    """Build one trie from already-ranked records."""
    trie = PatternTrie()
    inserted_records = 0
    total_weight = 0
    for record in records:
        if not record.feature_vector:
            continue
        trie.insert(
            feature_vector=record.feature_vector,
            query_id=record.query_id,
            duration_ms=float(record.duration_ms or 0.0),
            complexity=float(record.complexity or 1.0),
            weight=max(1, int(record.weight or 1)),
        )
        inserted_records += 1
        total_weight += max(1, int(record.weight or 1))
    return trie, {
        "records": inserted_records,
        "total_weight": total_weight,
        "root_children": len(trie.root.children),
    }


def merge_tries_deterministically(
    tries_by_shard: Mapping[str, PatternTrie],
) -> PatternTrie:
    """Merge sub-tries in deterministic shard-key order."""
    merged = PatternTrie()
    for shard_key in sorted(tries_by_shard):
        merged.merge_from(tries_by_shard[shard_key])
    return merged


def _build_trie_worker(
    payload: tuple[str, Sequence[RankedTrieRecord]],
) -> tuple[str, PatternTrie, dict]:
    shard_key, records = payload
    trie, stats = build_trie_from_ranked_records(records)
    stats["shard_key"] = shard_key
    return shard_key, trie, stats


def _mp_context():
    try:
        return mp.get_context("fork")
    except ValueError:
        return mp.get_context("spawn")


def build_parallel_trie_from_shards(
    records_by_shard: Mapping[str, Sequence[RankedTrieRecord]],
    *,
    max_workers: int,
) -> tuple[PatternTrie, dict]:
    """Build sub-tries in parallel, then merge them exactly."""
    non_empty = {shard_key: tuple(records) for shard_key, records in records_by_shard.items() if records}
    if not non_empty:
        trie = PatternTrie()
        return trie, {
            "workers_used": 0,
            "non_empty_shards": 0,
            "max_shard_size": 0,
            "total_records": 0,
            "total_weight": 0,
            "shard_stats": [],
        }

    workers_used = max(1, min(int(max_workers or 1), len(non_empty)))
    if workers_used == 1:
        shard_tries: Dict[str, PatternTrie] = {}
        shard_stats = []
        for shard_key, records in non_empty.items():
            trie, stats = build_trie_from_ranked_records(records)
            shard_tries[shard_key] = trie
            stats["shard_key"] = shard_key
            shard_stats.append(stats)
        merged = merge_tries_deterministically(shard_tries)
        return merged, {
            "workers_used": 1,
            "non_empty_shards": len(non_empty),
            "max_shard_size": max(len(records) for records in non_empty.values()),
            "total_records": sum(len(records) for records in non_empty.values()),
            "total_weight": sum(int(stat["total_weight"]) for stat in shard_stats),
            "shard_stats": sorted(shard_stats, key=lambda stat: stat["shard_key"]),
        }

    shard_tries = {}
    shard_stats = []
    with ProcessPoolExecutor(max_workers=workers_used, mp_context=_mp_context()) as pool:
        futures = {
            pool.submit(_build_trie_worker, (shard_key, records)): shard_key for shard_key, records in non_empty.items()
        }
        for future in as_completed(futures):
            shard_key, trie, stats = future.result()
            shard_tries[shard_key] = trie
            shard_stats.append(stats)

    merged = merge_tries_deterministically(shard_tries)
    return merged, {
        "workers_used": workers_used,
        "non_empty_shards": len(non_empty),
        "max_shard_size": max(len(records) for records in non_empty.values()),
        "total_records": sum(len(records) for records in non_empty.values()),
        "total_weight": sum(int(stat["total_weight"]) for stat in shard_stats),
        "shard_stats": sorted(shard_stats, key=lambda stat: stat["shard_key"]),
    }
