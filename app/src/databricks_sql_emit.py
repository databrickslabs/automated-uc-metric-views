"""
Databricks SQL emission for UC Metric Views built from mined measure tokens.

Mined tokens use sqlglot AST class names (e.g. COUNTIF) from SPJG; Databricks
SQL builtins may spell them differently (e.g. count_if). This module is the
single place that maps internal FUNC,col strings to warehouse-safe aggregate
expressions.

See: Databricks SQL aggregate functions (docs) - keep emitted names aligned
with what the SQL warehouse resolves on the builtin search path.

Spine-eligible aggregates are defined in ``spine_extractor.SPINE_AGGREGATE_FUNCS``;
every func in that set should have a defined behavior here.
"""

from __future__ import annotations

import logging
import re
from typing import List, Set

from .spine_extractor import SPINE_AGGREGATE_FUNCS

logger = logging.getLogger(__name__)

DATABRICKS_SQL_DIALECT = "databricks"

# Canonical SQL spellings for pass-through aggregates (Databricks accepts common UPPERCASE).
_PASS_THROUGH_UPPER: Set[str] = {
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "APPROX_COUNT_DISTINCT",
}


def _func_allowed(func_u: str) -> bool:
    n = func_u.replace("_", "")
    return func_u in SPINE_AGGREGATE_FUNCS or n in {x.replace("_", "") for x in SPINE_AGGREGATE_FUNCS}


def emit_aggregate_star(func_u: str) -> str:
    """Emit aggregate SQL when the mined measure uses * (no column list), e.g. COUNT,* or SUM,*.

    Never emits raw ``FUNC(*)`` for non-COUNT aggregates - uses ``FUNC(1)`` for
    spine pass-through funcs so Databricks can resolve builtins (see SPJG col_str).
    """
    u = func_u.upper()
    if u == "COUNT":
        return "COUNT(1)"
    if u == "COUNTIF":
        return "count_if(TRUE)"
    if u in _PASS_THROUGH_UPPER:
        return f"{u}(1)"
    if _func_allowed(u):
        logger.warning(
            "emit_aggregate_star: spine func %s with * - no explicit star rule; using COUNT(1)",
            func_u,
        )
        return "COUNT(1)"
    logger.warning(
        "emit_aggregate_star: unknown aggregate %s with * - emitting COUNT(1) as safe fallback",
        func_u,
    )
    return "COUNT(1)"


def emit_aggregate_with_args(func_u: str, cleaned_args: List[str]) -> str:
    """Emit aggregate SQL when column / expression arguments are present."""
    u = func_u.upper()
    cols = ", ".join(cleaned_args)
    if u == "COUNTIF":
        if len(cleaned_args) != 1:
            raise ValueError(f"{u} expects exactly 1 argument, got {len(cleaned_args)}")
        return f"count_if({cleaned_args[0]} IS NOT NULL)"
    if u == "COUNT" and len(cleaned_args) == 1 and cleaned_args[0].strip() == "*":
        return "COUNT(1)"
    if u == "COUNT" and len(cleaned_args) > 1:
        raise ValueError(f"{u} expects at most 1 argument, got {len(cleaned_args)}")
    if not _func_allowed(u):
        logger.warning(
            "emit_aggregate_with_args: non-spine aggregate %s - emitting as-is; may fail in warehouse",
            func_u,
        )
    if u == "COUNT_DISTINCT":
        if len(cleaned_args) != 1:
            raise ValueError(f"{u} expects exactly 1 argument, got {len(cleaned_args)}")
        return f"COUNT(DISTINCT {cleaned_args[0]})"
    if u in _PASS_THROUGH_UPPER or u == "COUNT":
        if len(cleaned_args) != 1:
            raise ValueError(f"{u} expects exactly 1 argument, got {len(cleaned_args)}")
        return f"{u}({cols})"
    if u.replace("_", "") == "APPROXCOUNTDISTINCT" or u == "APPROX_COUNT_DISTINCT":
        if len(cleaned_args) != 1:
            raise ValueError(f"{u} expects exactly 1 argument, got {len(cleaned_args)}")
        return f"APPROX_COUNT_DISTINCT({cols})"
    return f"{u}({cols})"


_LEGACY_COUNTIF = re.compile(r"\bCOUNTIF\s*\(", re.IGNORECASE)


def validate_no_legacy_countif_in_expr(expr: str, context: str = "measure") -> None:
    """Log a warning if emitted SQL still contains COUNTIF( - should use count_if."""
    if _LEGACY_COUNTIF.search(expr):
        logger.warning(
            "Databricks emit: %s expr still contains COUNTIF( - expected count_if: %s",
            context,
            expr[:200],
        )


def validate_emitted_measure_exprs(exprs: List[str]) -> None:
    """Run after building skeleton measures; catches regressions in aggregate emission."""
    for e in exprs:
        validate_no_legacy_countif_in_expr(e, context="measure")
