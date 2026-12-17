"""
Global feature ranking and vector reordering.

Implements FP-Growth principle: rank features by weighted frequency across
all query patterns, then reorder each query's feature vector so the most
frequent features appear first for maximum prefix sharing in the FP-Tree.

Weights reflect actual workload frequency so high-volume patterns contribute
proportionally more to feature support than rare ones. Each distinct feature
also inherits the width of its source vector, so features that repeatedly
co-occur with richer query structure rank ahead of singleton-heavy features.
"""

from typing import Dict, List, Tuple


def build_feature_rank(
    feature_frequencies: Dict[str, int],
    min_support: int = 2,
) -> Tuple[Dict[str, int], Dict[str, int]]:
    """Build a deterministic feature rank from weighted feature counts."""
    frequent_features = {feat: count for feat, count in feature_frequencies.items() if count >= min_support}
    sorted_features = sorted(
        frequent_features.keys(),
        key=lambda f: (-frequent_features[f], f),
    )
    feature_rank = {feat: rank for rank, feat in enumerate(sorted_features)}
    return frequent_features, feature_rank


def reorder_feature_vector(feature_vector: List[str], feature_rank: Dict[str, int]) -> List[str]:
    """Filter a feature vector to frequent features and sort by global rank."""
    filtered = {f for f in feature_vector if f in feature_rank}
    return sorted(filtered, key=lambda f: feature_rank[f])
