"""
Spine extractor: separates the reusable aggregate layer from dashboard post-processing.

A UC Metric View materializes a **base aggregate spine**:
  - a fact table with optional star/snowflake joins to dimension tables
  - grouped by stable grain dimensions
  - with additive/semi-additive measures (SUM, COUNT, AVG, etc.)
  - optionally with window measures (trailing, cumulative, current semantics)

Dashboard queries often wrap that spine with unsupported post-processing:
  - RANK / DENSE_RANK / ROW_NUMBER for top-N
  - FIRST / LAST for pivot helpers
  - ARRAY_AGG / COLLECT_SET for presentation
  - GROUPING_ID for rollup scaffolding
  - CROSS JOIN to CTE parameter tables

This module classifies each feature as spine or downstream based on
the official Databricks metric view docs.

Future: optional compile-probe SQL (see metric_view_generator.build_compile_probe_sql)
can classify dims/measures by warehouse compilability instead of static function lists.

Docs-supported features that are retained in the spine:
  - joins to real catalog tables (star/snowflake)
  - window measures with trailing/cumulative/current semantics
  - MEASURE() composability patterns
"""

import logging
import re
from typing import Any, Dict, List, Set

from .measure_tokens import (
    ATOMIC_MEASURE_ARG_RE,
    PLAIN_ARG_RE,
    composed_token_from_measure,
    is_expression_skeleton_token,
)

logger = logging.getLogger(__name__)

# Eligible for metric-view spine; SQL emission for each must exist in
# ``databricks_sql_emit`` (COUNTIF → count_if, etc.).
SPINE_AGGREGATE_FUNCS: Set[str] = {
    "SUM",
    "COUNT",
    "COUNT_DISTINCT",
    "COUNTIF",
    "AVG",
    "MIN",
    "MAX",
    "APPROX_COUNT_DISTINCT",
}

DOWNSTREAM_ONLY_FUNCS: Set[str] = {
    "RANK",
    "DENSERANK",
    "DENSE_RANK",
    "ROW_NUMBER",
    "ROWNUMBER",
    "NTILE",
    "FIRST",
    "LAST",
    "FIRSTVALUE",
    "FIRST_VALUE",
    "LASTVALUE",
    "LAST_VALUE",
    "ANYVALUE",
    "ANY_VALUE",
    "ARRAYAGG",
    "ARRAY_AGG",
    "ARRAYUNIQUEAGG",
    "ARRAY_UNIQUE_AGG",
    "COLLECT_SET",
    "COLLECT_LIST",
    "APPROXTOPK",
    "APPROX_TOP_K",
    "ARGMAX",
    "ARGMIN",
    "ARG_MAX",
    "ARG_MIN",
    "GROUPINGID",
    "GROUPING_ID",
    "GROUPING",
}

MAYBE_WINDOW_FUNCS: Set[str] = {
    "LAG",
    "LEAD",
    "QUANTILE",
    "PERCENTILE",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
    "MEDIAN",
}

_JOIN_RE = re.compile(r"^J:join\(([^,]+),")
# Plain columns, plus canonical derived-expression tokens (``a+b#hash``) for the
# aggregates that accept them (see _is_metric_view_atomic_measure).
_ATOMIC_MEASURE_ARG_RE = ATOMIC_MEASURE_ARG_RE
_DERIVED_ELIGIBLE_FUNCS: Set[str] = {"SUM", "AVG", "MIN", "MAX", "COUNT", "COUNT_DISTINCT"}


def _measure_func(measure: str) -> str:
    """Extract the function name from a measure string like 'SUM,col'."""
    parts = measure.split(",", 1)
    return parts[0].strip().upper() if parts else ""


def _normalize_func(func: str) -> str:
    return func.replace("_", "")


def _measure_args(measure: str) -> List[str]:
    parts = measure.split(",", 1)
    if len(parts) < 2:
        return []
    return [p.strip() for p in parts[1].split(",") if p.strip()]


def _is_metric_view_atomic_measure(measure: str) -> bool:
    func = _measure_func(measure)
    args = _measure_args(measure)
    if not (func in SPINE_AGGREGATE_FUNCS or _normalize_func(func) in SPINE_AGGREGATE_FUNCS):
        return False

    def _atomic_arg(arg: str) -> bool:
        if func not in _DERIVED_ELIGIBLE_FUNCS:
            return bool(PLAIN_ARG_RE.match(arg or ""))
        return bool(_ATOMIC_MEASURE_ARG_RE.match(arg or ""))

    if func in {"SUM", "AVG", "MIN", "MAX", "APPROX_COUNT_DISTINCT", "COUNT_DISTINCT"}:
        return len(args) == 1 and _atomic_arg(args[0]) and args[0] not in {"*", "1"}
    if func == "COUNT":
        return len(args) == 1 and (args[0] in {"*", "1"} or _atomic_arg(args[0]))
    if func == "COUNTIF":
        # COUNTIF over a derived expression stays downstream (plain columns only).
        return len(args) == 1 and bool(PLAIN_ARG_RE.match(args[0])) and args[0] not in {"*", "1"}
    return False


def _is_spine_measure(measure: str) -> bool:
    return _is_metric_view_atomic_measure(measure)


def _is_downstream_only_measure(measure: str) -> bool:
    func = _measure_func(measure)
    return func in DOWNSTREAM_ONLY_FUNCS or _normalize_func(func) in DOWNSTREAM_ONLY_FUNCS


def _is_maybe_window_measure(measure: str) -> bool:
    func = _measure_func(measure)
    return func in MAYBE_WINDOW_FUNCS or _normalize_func(func) in MAYBE_WINDOW_FUNCS


def _is_cte_only_join(join_feat: str) -> bool:
    """CROSS joins and joins to unqualified CTE aliases are scaffolding."""
    m = _JOIN_RE.match(join_feat)
    if not m:
        return True
    kind = m.group(1).upper()
    if kind == "CROSS":
        return True
    right_table_match = re.search(r",([^,]+),ON:", join_feat)
    if right_table_match:
        right = right_table_match.group(1).strip()
        if "." not in right:
            return True
    return False


def _is_real_catalog_join(join_feat: str) -> bool:
    """Joins to real catalog tables with explicit ON columns are spine-eligible.

    Must have a dotted right table AND at least one real ON column (not just '?').
    """
    if _is_cte_only_join(join_feat):
        return False
    on_match = re.search(r"ON:(.*)\)$", join_feat)
    if not on_match:
        return False
    on_clause = on_match.group(1).strip()
    if not on_clause or on_clause == "?":
        return False
    return True


def is_expression_dimension(dim: str) -> bool:
    """True for a GROUP BY expression that has no keyed token (``EXPR(class)``): it stays downstream.

    A keyed token (``o_orderdate#1a2b3c4d``) is a deterministic scalar expression over the group's columns and is
    a spine dimension. feature_support uses this same test.
    """
    return is_expression_skeleton_token(dim)


def extract_spine(group: Dict[str, Any]) -> Dict[str, Any]:
    """
    Separate a merged group into spine and downstream.

    The spine includes:
      - all source tables
      - joins to real catalog tables (star/snowflake)
      - real column dimensions
      - additive aggregate measures

    Downstream includes:
      - CTE/CROSS joins
      - GROUP BY expressions with no keyed token (non-deterministic, aggregate, window, subquery)
      - ranking / presentation / pivot functions

    LAG/LEAD and statistical functions are classified as "maybe window" --
    noted for the LLM to decide if they fit trailing/cumulative semantics.
    """
    source_tables = group.get("source_tables", [])
    join_features = group.get("join_features", [])
    dimensions = group.get("dimensions", [])
    measures = group.get("measures", [])
    windows = group.get("windows", [])
    predicates = group.get("predicates", [])

    spine_measures: List[str] = []
    downstream_measures: List[str] = []
    window_candidate_measures: List[str] = []
    composed_candidates: List[str] = []
    for m in measures:
        if composed_token_from_measure(m) is not None:
            composed_candidates.append(m)
        elif _is_spine_measure(m):
            spine_measures.append(m)
        elif _is_maybe_window_measure(m):
            window_candidate_measures.append(m)
        elif _is_downstream_only_measure(m):
            downstream_measures.append(m)
        else:
            downstream_measures.append(m)

    # A composed (ratio) measure is spine only when every component is a spine measure.
    composed_components = group.get("composed_components") or {}
    spine_set = set(spine_measures)
    for m in composed_candidates:
        components = composed_components.get(composed_token_from_measure(m)) or []
        if components and all(component in spine_set for component in components):
            spine_measures.append(m)
        else:
            downstream_measures.append(m)

    spine_joins: List[str] = []
    downstream_joins: List[str] = []
    for j in join_features:
        if _is_real_catalog_join(j):
            spine_joins.append(j)
        else:
            downstream_joins.append(j)

    spine_dimensions: List[str] = []
    downstream_dimensions: List[str] = []
    for d in dimensions:
        if is_expression_dimension(d):
            downstream_dimensions.append(d)
        else:
            spine_dimensions.append(d)

    downstream_notes = _build_downstream_notes(
        downstream_measures, downstream_joins, downstream_dimensions, windows, window_candidate_measures
    )

    return {
        "spine_tables": source_tables,
        "spine_joins": spine_joins,
        "spine_dimensions": spine_dimensions,
        "spine_measures": spine_measures,
        "spine_predicates": predicates,
        "window_candidate_measures": window_candidate_measures,
        "downstream_measures": downstream_measures,
        "downstream_joins": downstream_joins,
        "downstream_dimensions": downstream_dimensions,
        "downstream_windows": windows,
        "downstream_notes": downstream_notes,
    }


def _build_downstream_notes(
    measures: List[str],
    joins: List[str],
    dimensions: List[str],
    windows: List[str],
    window_candidates: List[str],
) -> str:
    """Human-readable summary of excluded or conditional features."""
    parts: List[str] = []

    if measures:
        funcs = sorted({_measure_func(m) for m in measures})
        parts.append(f"Excluded dashboard measures: {', '.join(funcs)}")

    if window_candidates:
        funcs = sorted({_measure_func(m) for m in window_candidates})
        parts.append(
            f"Possible window measures (include only if they fit trailing/cumulative/current): {', '.join(funcs)}"
        )

    if joins:
        parts.append(f"{len(joins)} CTE/CROSS join(s) excluded")

    if dimensions:
        parts.append(
            f"{len(dimensions)} GROUP BY expression(s) excluded: only deterministic scalar expressions over the "
            f"group's columns are dimensions ({', '.join(sorted(dimensions))})"
        )

    if windows:
        parts.append(
            f"{len(windows)} raw window function(s) found in queries; "
            f"use YAML window: blocks only for supported semantics"
        )

    if not parts:
        return "All features are part of the reusable aggregate spine."

    return "; ".join(parts) + "."
