"""Pick the example query that represents a pattern's consensus features.

A pattern merges member fingerprints. Its consensus (``full_features``) is the majority feature set, and the example
query shown and validated for the pattern should be a member whose own features match that consensus, not one that
carries extra dimensions or joins. Pure functions: the discovery notebook builds the candidates from its member
entries and keeps the returned order.

Fit is the Jaccard overlap between a member's feature set and the consensus, minus a penalty for every join feature
(``J:table`` or ``J:join``) the member has that the consensus does not. Ties go to the member with the better
lineage resolution, then the shorter example, then the fingerprint (so the result is stable across runs).
A member without an example is never chosen as the example, whatever its fit.
"""

from __future__ import annotations

import re
from typing import Any, Iterable, List, Mapping, Sequence, Set, cast

from .pattern_merger import _normalize_identifier_token

JOIN_FEATURE_PREFIXES = ("J:table(", "J:join(")
JOIN_PENALTY = 0.25
DEFAULT_ALTERNATIVE_COUNT = 3


def _feature_set(features: Iterable[Any]) -> Set[str]:
    return {
        _normalize_identifier_token(str(feature or "")) for feature in (features or []) if str(feature or "").strip()
    }


def fit_score(consensus: Iterable[Any], features: Iterable[Any]) -> float:
    """Jaccard overlap of a member's features with the consensus, less the join penalty."""
    want = _feature_set(consensus)
    have = _feature_set(features)
    union = want | have
    if not union:
        return 0.0
    jaccard = len(want & have) / len(union)
    absent_joins = sum(1 for feature in have - want if feature.startswith(JOIN_FEATURE_PREFIXES))
    return jaccard - JOIN_PENALTY * absent_joins


def example_dedup_key(sql: str) -> str:
    """Whitespace collapsed, trailing semicolons dropped. Case and literals are kept."""
    return re.sub(r"\s+", " ", str(sql or "")).strip().rstrip(";").strip()


def rank_member_examples(consensus: Sequence[Any], candidates: Iterable[Mapping[str, Any]]) -> List[dict]:
    """Candidates ranked best first.

    Each candidate is a mapping with ``fingerprint``, ``features``, ``example_sql`` and optionally
    ``resolution_quality``. Any other keys (for example the notebook's entry) are carried through untouched.
    The returned dicts are copies with a ``fit`` value added.
    """
    ranked = []
    for candidate in candidates:
        item = dict(candidate)
        item["fit"] = round(fit_score(consensus, candidate.get("features") or []), 6)
        sql = str(candidate.get("example_sql") or "").strip()
        item["_has_sql"] = 1 if sql else 0
        item["_quality"] = float(candidate.get("resolution_quality") or 0.0)
        item["_length"] = len(sql)
        ranked.append(item)
    ranked.sort(
        key=lambda c: (
            -c["_has_sql"],
            -c["fit"],
            -c["_quality"],
            c["_length"],
            str(c.get("fingerprint") or ""),
        )
    )
    for item in ranked:
        for key in ("_has_sql", "_quality", "_length"):
            item.pop(key, None)
    return ranked


def alternative_example_sqls(ranked: Sequence[Mapping[str, Any]], count: int = DEFAULT_ALTERNATIVE_COUNT) -> List[str]:
    """The best ``count`` distinct example queries from a ranked list, best first."""
    out: List[str] = []
    seen: Set[str] = set()
    for item in ranked:
        sql = str(item.get("example_sql") or "").strip()
        key = example_dedup_key(sql)
        if not sql or key in seen:
            continue
        seen.add(key)
        out.append(sql)
        if len(out) >= count:
            break
    return out


def coverage_order(candidates: Sequence[Mapping[str, Any]], limit: int) -> List[int]:
    """Indexes of the candidates to execute, greedy by new coverage.

    Each candidate carries ``measures`` and ``dimensions`` (field names an example's rewrite uses) and ``fit``. At each
    step the candidate that adds the most unseen measures wins, then the most unseen dimensions, then the better fit,
    then the earlier candidate (the order the caller ranked them in). Once every field is seen, the remaining slots
    go to the best fit, so filter variants still run up to ``limit``.
    """
    remaining = list(range(len(candidates)))
    seen_measures: Set[str] = set()
    seen_dimensions: Set[str] = set()
    chosen: List[int] = []
    while remaining and len(chosen) < max(0, int(limit)):
        best_key = None
        best_idx = None
        for idx in remaining:
            cand = candidates[idx]
            new_measures = len(set(cand.get("measures") or []) - seen_measures)
            new_dimensions = len(set(cand.get("dimensions") or []) - seen_dimensions)
            key = (new_measures, new_dimensions, float(cand.get("fit") or 0.0), -idx)
            if best_key is None or key > best_key:
                best_key, best_idx = key, idx
        chosen.append(cast(int, best_idx))
        remaining.remove(cast(int, best_idx))
        seen_measures |= set(candidates[cast(int, best_idx)].get("measures") or [])
        seen_dimensions |= set(candidates[cast(int, best_idx)].get("dimensions") or [])
    return chosen
