"""
Pattern Trie (FP-Tree) for frequent SQL pattern mining.

Stores frequency-ranked feature vectors in a prefix tree. Common prefixes
merge automatically, so high-frequency structural patterns (same tables,
same joins) form shared roots while query-specific details (filters,
aggregations) branch out deeper in the tree.

Each node aggregates:
  - frequency: how many queries share this prefix path
  - total_duration_ms: cumulative execution time
  - total_compute_waste_sec: frequency * avg_duration (cost-based impact)
  - complexity_score: average complexity of member queries (informational; not used in impact_score)
  - member_query_ids: fingerprints of queries passing through this node

The tree can be:
  - pruned by minimum support
  - serialized to JSON for the frontend app
  - traversed to extract top-K patterns
"""

import logging
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class TrieNode:
    feature: Optional[str] = None
    frequency: int = 0
    total_duration_ms: float = 0.0
    total_complexity: float = 0.0
    member_query_ids: List[str] = field(default_factory=list)
    children: Dict[str, "TrieNode"] = field(default_factory=dict)

    @property
    def avg_duration_sec(self) -> float:
        if self.frequency == 0:
            return 0.0
        return (self.total_duration_ms / self.frequency) / 1000.0

    @property
    def avg_complexity(self) -> float:
        if self.frequency == 0:
            return 0.0
        return self.total_complexity / self.frequency

    @property
    def compute_waste_sec(self) -> float:
        return self.frequency * self.avg_duration_sec

    @property
    def impact_score(self) -> float:
        """Cost-based impact: cumulative frequency × avg duration (compute-seconds).

        Ranking follows real query history cost (Redshift AutoMV / BQ recommender style),
        not AST heuristics.
        """
        return self.compute_waste_sec


class PatternTrie:
    """FP-Tree-style prefix trie for SQL query patterns."""

    def __init__(self):
        self.root = TrieNode(feature="(root)")
        self._size = 0

    @property
    def size(self) -> int:
        return self._size

    def insert(
        self,
        feature_vector: Sequence[str],
        query_id: str,
        duration_ms: float = 0.0,
        complexity: float = 1.0,
        weight: int = 1,
    ) -> None:
        """Insert a query pattern's feature vector into the trie.

        Args:
            weight: Real workload frequency for this fingerprint so trie
                    support reflects actual query volume, not just unique
                    fingerprint count.
        """
        if not feature_vector:
            return

        node = self.root
        node.frequency += weight
        node.total_duration_ms += duration_ms * weight
        node.total_complexity += complexity * weight

        for feature in feature_vector:
            child = node.children.get(feature)
            if child is None:
                child = TrieNode(feature=feature)
                node.children[feature] = child
            node = child
            node.frequency += weight
            node.total_duration_ms += duration_ms * weight
            node.total_complexity += complexity * weight
            node.member_query_ids.append(query_id)

        self._size += weight

    def merge_from(self, other: "PatternTrie") -> "PatternTrie":
        """Exactly merge another trie built with the same global feature rank."""
        if other is self:
            return self
        self._merge_nodes(self.root, other.root)
        self._size += other._size
        return self

    @classmethod
    def _clone_node(cls, node: TrieNode) -> TrieNode:
        clone = TrieNode(
            feature=node.feature,
            frequency=node.frequency,
            total_duration_ms=node.total_duration_ms,
            total_complexity=node.total_complexity,
            member_query_ids=list(node.member_query_ids),
        )
        clone.children = {feature: cls._clone_node(child) for feature, child in node.children.items()}
        return clone

    @classmethod
    def _merge_nodes(cls, target: TrieNode, source: TrieNode) -> None:
        target.frequency += source.frequency
        target.total_duration_ms += source.total_duration_ms
        target.total_complexity += source.total_complexity
        if source.member_query_ids:
            target.member_query_ids.extend(source.member_query_ids)
        for feature, source_child in source.children.items():
            target_child = target.children.get(feature)
            if target_child is None:
                target.children[feature] = cls._clone_node(source_child)
            else:
                cls._merge_nodes(target_child, source_child)

    def prune(self, min_support: int) -> None:
        """Remove all nodes with frequency below min_support."""
        self._prune_node(self.root, min_support)

    def _prune_node(self, node: TrieNode, min_support: int) -> None:
        to_remove = [feat for feat, child in node.children.items() if child.frequency < min_support]
        for feat in to_remove:
            del node.children[feat]
        for child in node.children.values():
            self._prune_node(child, min_support)

    # -----------------------------------------------------------------------
    # Pattern extraction
    # -----------------------------------------------------------------------

    def top_patterns(
        self,
        k: Optional[int] = 20,
        min_depth: int = 1,
        sort_by: str = "impact_score",
    ) -> List[Dict[str, Any]]:
        """Extract top-K patterns ranked by impact score.

        A pattern is a root-to-leaf (or root-to-branch-point) path in the trie.
        """
        raw_patterns: List[Dict[str, Any]] = []
        self._collect_patterns(self.root, [], raw_patterns, min_depth)

        patterns = self._dedup_prefix_patterns(raw_patterns)
        patterns.sort(key=lambda p: self._pattern_sort_key(p, sort_by))
        return patterns if k is None else patterns[:k]

    @staticmethod
    def _dedup_prefix_patterns(patterns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Remove patterns that are strict prefixes of longer patterns with the same member queries."""
        patterns_by_depth = sorted(
            patterns,
            key=lambda p: (-p["depth"], tuple(p["path"])),
        )
        kept = []
        prefix_descendant_members: Dict[Tuple[str, ...], List[frozenset[str]]] = {}

        for p in patterns_by_depth:
            p_members = frozenset(p.get("member_query_ids", []))
            p_path = tuple(p["path"])
            is_redundant = False

            for longer_members in prefix_descendant_members.get(p_path, ()):
                if p_members.issubset(longer_members):
                    is_redundant = True
                    break

            if not is_redundant:
                kept.append(p)
                for prefix_len in range(1, len(p_path)):
                    prefix_descendant_members.setdefault(
                        p_path[:prefix_len],
                        [],
                    ).append(p_members)

        return kept

    @staticmethod
    def _pattern_sort_key(pattern: Dict[str, Any], sort_by: str) -> Tuple[Any, ...]:
        primary = {
            "impact_score": float(pattern.get("impact_score", 0.0)),
            "frequency": float(pattern.get("frequency", 0)),
            "compute_waste": float(pattern.get("compute_waste_sec", 0.0)),
            "complexity": float(pattern.get("avg_complexity", 0.0)),
        }.get(sort_by, float(pattern.get("impact_score", 0.0)))
        return (
            -primary,
            -float(pattern.get("frequency", 0)),
            -float(pattern.get("compute_waste_sec", 0.0)),
            -float(pattern.get("avg_complexity", 0.0)),
            -int(pattern.get("depth", 0)),
            tuple(pattern.get("path", [])),
        )

    def _collect_patterns(
        self,
        node: TrieNode,
        path: List[str],
        results: List[Dict[str, Any]],
        min_depth: int,
    ) -> None:
        is_leaf = len(node.children) == 0
        is_branch = len(node.children) > 1

        if len(path) >= min_depth and (is_leaf or is_branch):
            member_query_ids = sorted(set(node.member_query_ids))
            results.append(
                {
                    "path": list(path),
                    "depth": len(path),
                    "frequency": node.frequency,
                    "avg_duration_sec": node.avg_duration_sec,
                    "compute_waste_sec": node.compute_waste_sec,
                    "avg_complexity": node.avg_complexity,
                    "impact_score": node.impact_score,
                    "num_member_queries": len(member_query_ids),
                    "member_query_ids": member_query_ids,
                }
            )

        for feat, child in sorted(node.children.items()):
            self._collect_patterns(child, path + [feat], results, min_depth)

    # -----------------------------------------------------------------------
    # Traversal / iteration
    # -----------------------------------------------------------------------

    def walk(self) -> Iterator[Tuple[List[str], TrieNode]]:
        """Depth-first traversal yielding (path, node) pairs."""
        yield from self._walk_node(self.root, [])

    def _walk_node(self, node: TrieNode, path: List[str]) -> Iterator[Tuple[List[str], TrieNode]]:
        yield path, node
        for feat, child in sorted(node.children.items()):
            yield from self._walk_node(child, path + [feat])

    # -----------------------------------------------------------------------
    # Serialization
    # -----------------------------------------------------------------------

    def to_json(self, max_depth: Optional[int] = None) -> Dict[str, Any]:
        """Export the trie as a nested JSON structure for the frontend."""
        return self._node_to_json(self.root, 0, max_depth)

    def _node_to_json(self, node: TrieNode, depth: int, max_depth: Optional[int]) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "feature": node.feature,
            "frequency": node.frequency,
            "avg_duration_sec": round(node.avg_duration_sec, 2),
            "compute_waste_sec": round(node.compute_waste_sec, 2),
            "avg_complexity": round(node.avg_complexity, 2),
            "impact_score": round(node.impact_score, 2),
            "num_queries": len(set(node.member_query_ids)),
        }

        if max_depth is not None and depth >= max_depth:
            result["children_count"] = len(node.children)
            result["children"] = []
        else:
            result["children"] = [
                self._node_to_json(child, depth + 1, max_depth)
                for _, child in sorted(
                    node.children.items(),
                    key=lambda x: (-x[1].impact_score, -x[1].frequency, x[0]),
                )
            ]

        return result

    # -----------------------------------------------------------------------
    # Display
    # -----------------------------------------------------------------------

    def _print_node(
        self,
        node: TrieNode,
        prefix: str,
        is_last: bool,
        lines: List[str],
        depth: int,
        max_depth: int,
        min_freq: int,
    ) -> None:
        if depth > max_depth:
            return

        connector = "└─ " if is_last else "├─ "
        freq_info = (
            f"[freq:{node.frequency} | "
            f"avg:{node.avg_duration_sec:.1f}s | "
            f"waste:{node.compute_waste_sec:.0f}s | "
            f"impact:{node.impact_score:.0f}]"
        )

        if depth == 0:
            lines.append(f"(root) {freq_info}")
        else:
            lines.append(f"{prefix}{connector}{node.feature}  {freq_info}")

        child_prefix = prefix + ("   " if is_last else "│  ")
        visible_children = [
            (feat, child) for feat, child in sorted(node.children.items()) if child.frequency >= min_freq
        ]

        for i, (feat, child) in enumerate(visible_children):
            self._print_node(
                child,
                child_prefix,
                i == len(visible_children) - 1,
                lines,
                depth + 1,
                max_depth,
                min_freq,
            )

    def summary(self) -> Dict[str, Any]:
        """Quick summary stats."""
        node_count = 0
        max_depth = 0
        leaf_count = 0

        for path, node in self.walk():
            node_count += 1
            max_depth = max(max_depth, len(path))
            if not node.children:
                leaf_count += 1

        return {
            "total_queries_inserted": self._size,
            "total_nodes": node_count,
            "max_depth": max_depth,
            "leaf_count": leaf_count,
            "root_children": len(self.root.children),
            "member_query_id_refs": sum(len(node.member_query_ids) for _, node in self.walk()),
        }
