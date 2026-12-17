"""Diagnostics helpers for merged groups that persisted with zero dimensions."""

from __future__ import annotations

import json
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from .measure_tokens import is_keyed_expression_token
from .pattern_merger import (
    _column_exists_on_tables,
    _normalize_identifier_token,
    _parse_features,
)
from .source_object_metadata import normalize_source_object_fqn
from .spine_extractor import is_expression_dimension

NO_MINED_GRAIN = "NO_MINED_GRAIN"
SOURCE_TABLE_OR_SCOPE_MISMATCH = "SOURCE_TABLE_OR_SCOPE_MISMATCH"
SCHEMA_COMPAT_STRIPPED = "SCHEMA_COMPAT_STRIPPED"
EXPRESSION_OR_DOWNSTREAM_ONLY = "EXPRESSION_OR_DOWNSTREAM_ONLY"
THRESHOLD_OR_SELECTION_EDGE = "THRESHOLD_OR_SELECTION_EDGE"


def _json_list(value: Any) -> List[Any]:
    if isinstance(value, str):
        return json.loads(value or "[]")
    return value if isinstance(value, list) else []


def _json_dict(value: Any) -> Dict[str, Any]:
    if isinstance(value, str):
        return json.loads(value or "{}")
    return value if isinstance(value, dict) else {}


def _dimension_support_entries(dimension_support: Mapping[str, Any]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for feature, meta in dimension_support.items():
        if not str(feature or "").startswith("G:dim("):
            continue
        token = str(feature)[len("G:dim(") : -1] if str(feature).endswith(")") else str(feature)
        token = _normalize_identifier_token(token)
        payload = meta if isinstance(meta, dict) else {}
        entries.append(
            {
                "feature": str(feature),
                "token": token,
                "selected": bool(payload.get("selected")),
                "weighted_support": float(payload.get("weighted_support") or 0.0),
                "support_ratio": float(payload.get("support_ratio") or 0.0),
                "threshold_used": payload.get("threshold_used"),
                "bootstrap_stability": payload.get("bootstrap_stability"),
            }
        )
    return entries


def _is_expression_like_token(token: str, derived_expressions: Mapping[str, Any]) -> bool:
    norm = _normalize_identifier_token(token)
    if not norm:
        return False
    if is_keyed_expression_token(norm) or is_expression_dimension(norm):
        return True

    expr = derived_expressions.get(token) or derived_expressions.get(norm) or derived_expressions.get(norm.lower())
    if expr is None:
        for key, value in derived_expressions.items():
            if _normalize_identifier_token(key).lower() == norm.lower():
                expr = value
                break
    expr_text = str(expr or "").strip()
    return bool(expr_text and ("(" in expr_text or ")" in expr_text))


def _member_pattern_stats(member_patterns: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    source_tables: set[str] = set()
    dimensions: set[str] = set()
    expression_like_dims: set[str] = set()

    for pattern in member_patterns or ():
        features = pattern.get("full_features") or pattern.get("path") or []
        if isinstance(features, str):
            try:
                features = json.loads(features or "[]")
            except (TypeError, ValueError):
                features = []
        parsed = _parse_features(list(features or []))
        source_tables.update(normalize_source_object_fqn(t) for t in parsed["tables"])
        dimensions.update(parsed["dimensions"])
        expression_like_dims.update(dim for dim in parsed["dimensions"] if _is_expression_like_token(dim, {}))

    return {
        "source_tables": sorted(t for t in source_tables if t),
        "dimensions": sorted(dimensions),
        "expression_like_dimensions": sorted(expression_like_dims),
    }


def classify_zero_dimension_group(
    group: Mapping[str, Any],
    *,
    member_patterns: Optional[Sequence[Mapping[str, Any]]] = None,
    cached_columns: Optional[Dict[str, set]] = None,
    latest_generation_diagnostic: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Classify a persisted merged group that has `dimensions = []`."""
    dimensions = _json_list(group.get("dimensions"))
    source_tables = sorted(
        {
            normalize_source_object_fqn(table)
            for table in _json_list(group.get("source_tables"))
            if normalize_source_object_fqn(table)
        }
    )
    derived_expressions = _json_dict(group.get("derived_expressions"))
    dimension_support = _json_dict(group.get("dimension_support"))
    dim_entries = [entry for entry in _dimension_support_entries(dimension_support) if entry["weighted_support"] > 0]
    support_tokens = sorted({entry["token"] for entry in dim_entries if entry["token"]})
    selected_tokens = sorted({entry["token"] for entry in dim_entries if entry["selected"]})

    member_stats = _member_pattern_stats(member_patterns or [])
    member_tables = set(member_stats["source_tables"])
    member_dims = set(member_stats["dimensions"])
    member_table_gap = sorted(member_tables - set(source_tables))

    expression_like_tokens = sorted(
        {token for token in set(support_tokens) | member_dims if _is_expression_like_token(token, derived_expressions)}
    )

    cache_available = bool(cached_columns)
    schema_compatible_tokens = sorted(
        {
            token
            for token in support_tokens
            if cache_available
            and _column_exists_on_tables(
                token,
                source_tables,
                cached_columns,
                derived_expressions,
            )
        }
    )

    group_state = str(group.get("group_state") or "").strip().upper()
    suppression_reason = str(group.get("suppression_reason") or "").strip()

    if dimensions:
        category = ""
    elif not support_tokens and not member_dims:
        category = NO_MINED_GRAIN
    elif group_state == "INVALID" or member_table_gap:
        category = SOURCE_TABLE_OR_SCOPE_MISMATCH
    elif support_tokens and expression_like_tokens and set(expression_like_tokens) >= set(support_tokens):
        category = EXPRESSION_OR_DOWNSTREAM_ONLY
    elif schema_compatible_tokens:
        category = THRESHOLD_OR_SELECTION_EDGE
    elif support_tokens:
        category = SCHEMA_COMPAT_STRIPPED
    else:
        category = NO_MINED_GRAIN

    evidence = {
        "dimension_support_count": len(dim_entries),
        "dimension_support_tokens": support_tokens,
        "selected_dimension_tokens": selected_tokens,
        "member_pattern_dimension_count": len(member_dims),
        "member_pattern_dimensions": sorted(member_dims),
        "member_pattern_table_gap": member_table_gap,
        "expression_like_dimension_tokens": expression_like_tokens,
        "schema_compatible_dimension_tokens": schema_compatible_tokens,
        "source_tables": source_tables,
        "cache_tables_resolved": sorted(cached_columns.keys()) if cached_columns else [],
        "group_state": group_state or None,
        "suppression_reason": suppression_reason or None,
        "generation_failure_code": (
            str(latest_generation_diagnostic.get("failure_code"))
            if latest_generation_diagnostic and latest_generation_diagnostic.get("failure_code")
            else None
        ),
    }

    return {
        "group_id": group.get("group_id"),
        "display_name": group.get("display_name") or "",
        "category": category,
        "evidence": evidence,
    }
