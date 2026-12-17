"""
Weighted feature support helpers for mining consensus and merge selection.

These helpers keep join features relatively strict while allowing dimensions and
measures to survive broader workload clusters when they are still common enough
by weighted workload frequency.
"""

from __future__ import annotations

import random
import re
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from .spine_extractor import is_expression_dimension

FEATURE_ORDER = {"J": 0, "G": 1, "A": 2, "W": 3, "P": 4}
FEATURE_SUPPORT_THRESHOLDS: Dict[str, float] = {
    "J": 0.55,
    "G": 0.20,
    "A": 0.20,
    "C": 0.20,  # composed measure: same support bar as the measures it is built from
    "W": 0.35,
    "P": 0.35,
}
FEATURE_FALLBACK_LIMITS: Dict[str, int] = {
    "G": 4,
    "A": 3,
}
ADAPTIVE_FEATURE_TYPES = frozenset({"G", "A"})

_ATOMIC_MEASURE_RE = re.compile(
    r"^(SUM|COUNT|COUNTIF|AVG|MIN|MAX|APPROX_COUNT_DISTINCT),([A-Za-z_][A-Za-z0-9_.]*|\*|1)$"
)


def feature_type(feature: str) -> str:
    return str(feature or "").split(":", 1)[0].upper()


def feature_sort_key(feature: str) -> Tuple[int, str]:
    return (FEATURE_ORDER.get(feature_type(feature), 99), str(feature or ""))


def support_weight(*values: Any) -> float:
    """Best-effort positive workload weight from a candidate tuple of values."""
    for value in values:
        try:
            numeric = float(value or 0.0)
        except (TypeError, ValueError):
            continue
        if numeric > 0:
            return numeric
    return 1.0


def _normalize_adaptive_types(
    adaptive_types: Optional[Sequence[str] | str],
) -> frozenset[str]:
    if adaptive_types is None:
        return ADAPTIVE_FEATURE_TYPES
    if isinstance(adaptive_types, str):
        parts: Sequence[str] = adaptive_types.split(",")
    else:
        parts = adaptive_types
    normalized = {str(part or "").strip().upper() for part in parts if str(part or "").strip()}
    return frozenset(normalized) if normalized else ADAPTIVE_FEATURE_TYPES


def build_weighted_item_support(
    item_vectors: Iterable[Tuple[Sequence[str], float]],
) -> Tuple[Dict[str, float], float]:
    weights: Dict[str, float] = defaultdict(float)
    total_weight = 0.0
    for items, weight in item_vectors:
        w = support_weight(weight)
        total_weight += w
        for item in {str(value or "").strip() for value in (items or []) if str(value or "").strip()}:
            weights[item] += w
    return dict(weights), total_weight


def build_weighted_feature_support(
    feature_vectors: Iterable[Tuple[Sequence[str], float]],
) -> Tuple[Dict[str, float], float]:
    return build_weighted_item_support(feature_vectors)


def _support_threshold(item_type: str, total_weight: float) -> float:
    if total_weight <= 1.0:
        return 1.0
    return max(1.0, total_weight * FEATURE_SUPPORT_THRESHOLDS.get(item_type, 0.5))


def _support_ratio(weight: float, total_weight: float) -> float:
    denom = total_weight if total_weight > 0 else 1.0
    return float(weight or 0.0) / denom


def _support_threshold_ratio(item_type: str, total_weight: float) -> float:
    denom = total_weight if total_weight > 0 else 1.0
    return _support_threshold(item_type, total_weight) / denom


def _quality_sort_key(item_type: str, item: str) -> Tuple[int, int, str]:
    text = str(item or "")
    if item_type == "A":
        atomic = 1 if _ATOMIC_MEASURE_RE.match(text) else 0
        return (-atomic, text.count("+"), text)
    if item_type == "G":
        looks_like_expr = 1 if is_expression_dimension(text) else 0
        single_dot_leak = 1 if text.count(".") == 1 else 0
        return (looks_like_expr, single_dot_leak, text)
    return (0, 0, text)


def _adaptive_selection_enabled(
    item_type: str,
    *,
    stability_by_item: Optional[Mapping[str, float]] = None,
    stability_weight: float = 0.0,
    adaptive_types: Optional[Sequence[str] | str] = None,
) -> bool:
    if not stability_by_item or stability_weight <= 0:
        return False
    return str(item_type or "").upper() in _normalize_adaptive_types(adaptive_types)


def _selection_score(
    weight: float,
    total_weight: float,
    *,
    item_type: str,
    item: str,
    stability_by_item: Optional[Mapping[str, float]] = None,
    stability_weight: float = 0.0,
    adaptive_types: Optional[Sequence[str] | str] = None,
) -> float:
    support_ratio = _support_ratio(weight, total_weight)
    if not _adaptive_selection_enabled(
        item_type,
        stability_by_item=stability_by_item,
        stability_weight=stability_weight,
        adaptive_types=adaptive_types,
    ):
        return support_ratio
    stability = float((stability_by_item or {}).get(item, 0.5) or 0.0)
    return support_ratio + (float(stability_weight or 0.0) * (stability - 0.5))


def build_bootstrap_feature_stability(
    feature_vectors: Iterable[Tuple[Sequence[str], float]],
    item_type: str,
    *,
    bootstrap_n: int = 0,
    seed: int = 0,
    adaptive_types: Optional[Sequence[str] | str] = None,
) -> Dict[str, float]:
    if bootstrap_n <= 0:
        return {}
    if str(item_type or "").upper() not in _normalize_adaptive_types(adaptive_types):
        return {}

    normalized_vectors: List[Tuple[List[str], float]] = []
    for items, weight in feature_vectors:
        normalized_items = sorted({str(item or "").strip() for item in (items or []) if str(item or "").strip()})
        if not normalized_items:
            continue
        normalized_vectors.append((normalized_items, support_weight(weight)))

    if len(normalized_vectors) < 2:
        return {}

    universe = sorted({item for items, _weight in normalized_vectors for item in items})
    if not universe:
        return {}

    sample_size = len(normalized_vectors)
    population = list(range(sample_size))
    sample_weights = [weight for _items, weight in normalized_vectors]
    rng = random.Random(int(seed))
    selection_counts: Dict[str, int] = defaultdict(int)

    for _ in range(int(bootstrap_n)):
        sample_idx = rng.choices(population, weights=sample_weights, k=sample_size)
        sampled_vectors = [normalized_vectors[idx] for idx in sample_idx]
        sampled_weights, sampled_total = build_weighted_item_support(sampled_vectors)
        selected = select_weighted_items(sampled_weights, item_type, sampled_total)
        for item in selected:
            selection_counts[item] += 1

    denom = float(bootstrap_n)
    return {item: round(selection_counts.get(item, 0) / denom, 6) for item in universe}


def select_weighted_items(
    item_weights: Mapping[str, float],
    item_type: str,
    total_weight: float,
    *,
    stability_by_item: Optional[Mapping[str, float]] = None,
    stability_weight: float = 0.0,
    adaptive_types: Optional[Sequence[str] | str] = None,
) -> List[str]:
    if not item_weights:
        return []

    adaptive_enabled = _adaptive_selection_enabled(
        item_type,
        stability_by_item=stability_by_item,
        stability_weight=stability_weight,
        adaptive_types=adaptive_types,
    )

    ordered = sorted(
        ((str(item or ""), float(weight or 0.0)) for item, weight in item_weights.items() if str(item or "")),
        key=(
            lambda pair: (
                (
                    -_selection_score(
                        pair[1],
                        total_weight,
                        item_type=item_type,
                        item=pair[0],
                        stability_by_item=stability_by_item,
                        stability_weight=stability_weight,
                        adaptive_types=adaptive_types,
                    ),
                    -pair[1],
                )
                + _quality_sort_key(item_type, pair[0])
            )
        )
        if adaptive_enabled
        else (lambda pair: (-pair[1],) + _quality_sort_key(item_type, pair[0])),
    )
    threshold = _support_threshold(item_type, total_weight)
    threshold_ratio = _support_threshold_ratio(item_type, total_weight)
    if adaptive_enabled:
        selected = [
            item
            for item, weight in ordered
            if _selection_score(
                weight,
                total_weight,
                item_type=item_type,
                item=item,
                stability_by_item=stability_by_item,
                stability_weight=stability_weight,
                adaptive_types=adaptive_types,
            )
            >= threshold_ratio
        ]
    else:
        selected = [item for item, weight in ordered if weight >= threshold]
    if selected:
        if item_type == "A" and not any(_ATOMIC_MEASURE_RE.match(item) for item in selected):
            atomic_fallback = [item for item, _weight in ordered if _ATOMIC_MEASURE_RE.match(item)]
            selected.extend(atomic_fallback[: FEATURE_FALLBACK_LIMITS.get("A", 1)])
        if item_type == "G":
            clean_fallback = [
                item for item, _weight in ordered if not is_expression_dimension(item) and item.count(".") != 1
            ]
            if clean_fallback and not any(item in clean_fallback for item in selected):
                selected.extend(clean_fallback[: FEATURE_FALLBACK_LIMITS.get("G", 1)])
        return sorted(set(selected))

    fallback_limit = FEATURE_FALLBACK_LIMITS.get(item_type, 0)
    if fallback_limit <= 0:
        return []

    return sorted({item for item, _weight in ordered[:fallback_limit]})


def build_feature_support_payload(
    feature_weights: Mapping[str, float],
    total_weight: float,
    selected_features: Sequence[str] | None = None,
    *,
    stability_by_item: Optional[Mapping[str, float]] = None,
    stability_weight: float = 0.0,
    adaptive_types: Optional[Sequence[str] | str] = None,
) -> Dict[str, Dict[str, float | str | bool]]:
    selected = set(selected_features or [])
    denom = total_weight if total_weight > 0 else 1.0
    payload: Dict[str, Dict[str, float | str | bool]] = {}
    for feature in sorted(feature_weights, key=feature_sort_key):
        item_type = feature_type(feature)
        weight = float(feature_weights.get(feature) or 0.0)
        entry: Dict[str, float | str | bool] = {
            "feature_type": item_type,
            "weighted_support": round(weight, 6),
            "support_ratio": round(weight / denom, 6),
            "selected": feature in selected,
        }
        if _adaptive_selection_enabled(
            item_type,
            stability_by_item=stability_by_item,
            stability_weight=stability_weight,
            adaptive_types=adaptive_types,
        ):
            if stability_by_item and feature in stability_by_item:
                entry["bootstrap_stability"] = round(
                    float(stability_by_item.get(feature) or 0.0),
                    6,
                )
            entry["selection_score"] = round(
                _selection_score(
                    weight,
                    total_weight,
                    item_type=item_type,
                    item=feature,
                    stability_by_item=stability_by_item,
                    stability_weight=stability_weight,
                    adaptive_types=adaptive_types,
                ),
                6,
            )
            entry["threshold_used"] = round(
                _support_threshold_ratio(item_type, total_weight),
                6,
            )
        payload[feature] = entry
    return payload
