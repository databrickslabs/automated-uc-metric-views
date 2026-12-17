"""
Cross-pattern merge for UC Metric View generation.

Groups FP-Tree patterns by shared source tables, then computes the union
of all dimensions and measures within each group. This produces wide
metric view candidates that the Databricks query optimizer can use to
automatically rewrite any matching incoming query.

Algorithm:
  1. Parse SPJG features from each pattern's full_features (or path fallback)
  2. Filter out CTE/subquery aliases (single-segment names like "q")
  3. Group by frozenset(source_tables)
  4. Per group: union dimensions, union measures, collect join features
  5. Generate human-readable display_name and description
  6. Score by cumulative impact
  7. Return sorted merged groups
"""

import hashlib
import logging
import re
from collections import defaultdict
from typing import Any, Dict, List, Optional, Sequence, Set

from .feature_support import (
    build_bootstrap_feature_stability,
    build_feature_support_payload,
    select_weighted_items,
    support_weight,
)
from .measure_tokens import (
    ATOMIC_MEASURE_ARG_RE,
    composed_measure_key,
    composed_token_from_measure,
    display_measure_arg,
    is_derived_measure_arg,
    is_expression_skeleton_token,
    is_keyed_expression_token,
    measure_arg_leaves,
    parse_composed_feature,
)
from .source_object_metadata import (
    classify_source_objects,
    is_trusted_system_source_object,
    normalize_source_object_fqn,
    source_object_matches_scope,
    source_status_supported,
)

logger = logging.getLogger(__name__)

_TABLE_LABELS: Dict[str, str] = {
    "usage": "Billing Usage",
    "list_prices": "Pricing",
    "workspaces_latest": "Workspaces",
    "workspaces": "Workspaces",
    "columns": "Schema Metadata",
    "tables": "Table Metadata",
    "catalogs": "Catalog Metadata",
    "schemas": "Schema Info",
    "jobs": "Job Runs",
    "job_run_timeline": "Job Timeline",
    "audit": "Audit Log",
    "access": "Access Log",
    "clusters": "Clusters",
    "warehouses": "Warehouses",
    "queries": "Query History",
    "endpoints": "Serving Endpoints",
    "table_lineage": "Table Lineage",
    "column_lineage": "Column Lineage",
}

_AGG_VERBS: Dict[str, str] = {
    "SUM": "Total",
    "COUNT": "Count of",
    "AVG": "Average",
    "MIN": "Minimum",
    "MAX": "Maximum",
    "ANYVALUE": "",
    "APPROX_COUNT_DISTINCT": "Distinct count of",
    "COUNT_DISTINCT": "Distinct count of",
    "COLLECT_SET": "Unique values of",
}


MAX_GROUP_TABLES = 12
_ATOMIC_MEASURE_ARG_RE = ATOMIC_MEASURE_ARG_RE
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")
_SQL_KEYWORDS = frozenset(
    {
        "AND",
        "AS",
        "BETWEEN",
        "BY",
        "CASE",
        "CAST",
        "COALESCE",
        "CURRENT_DATE",
        "CURRENT_TIMESTAMP",
        "DATE",
        "DATEADD",
        "DATEDIFF",
        "DATE_DIFF",
        "DATE_FORMAT",
        "DATE_TRUNC",
        "DISTINCT",
        "ELSE",
        "END",
        "FALSE",
        "FROM",
        "IF",
        "IN",
        "IS",
        "LIKE",
        "LOWER",
        "MEASURE",
        "NOT",
        "NULL",
        "OR",
        "ORDER",
        "QUARTER",
        "SELECT",
        "STRING",
        "THEN",
        "TIMESTAMP_TRUNC",
        "TRUE",
        "TRY_CAST",
        "UPPER",
        "WEEKOFYEAR",
        "WHEN",
        "WHERE",
        "YEAR",
    }
)


def _is_real_table(name: str) -> bool:
    """UC-style physical table FQN: catalog.schema.table (at least two dots)."""
    return name.count(".") >= 2


def _strip_identifier_quotes(text: str) -> str:
    return str(text or "").replace("`", "").replace('"', "").strip()


def _normalize_identifier_token(token: str) -> str:
    """Normalize mined identifier tokens so quoted columns survive merge filtering."""
    return re.sub(r"\s+", "", _strip_identifier_quotes(token))


def _normalize_measure_arg(arg: str) -> str:
    raw = str(arg or "").strip()
    if raw in {"*", "1"}:
        return raw
    return _normalize_identifier_token(raw)


def _normalize_measure_inner(inner: str) -> str:
    parts = str(inner or "").split(",", 1)
    if len(parts) < 2:
        return str(inner or "").strip()
    func = parts[0].strip().upper()
    args = [_normalize_measure_arg(arg) for arg in parts[1].split(",") if str(arg or "").strip()]
    return ",".join([func] + args) if args else func


def _is_single_dot_cte_leak_token(name: str) -> bool:
    """True for `alias.col` patterns that are typically CTE leaks, not UC FQNs."""
    return _normalize_identifier_token(name).count(".") == 1


def _measure_inner_has_no_cte_leak(inner: str) -> bool:
    """Reject A:func measures whose column args look like `cte.col` (single-dot).

    Derived tokens are checked leaf by leaf (hash stripped, `+` split).
    """
    parts = inner.split(",", 1)
    if len(parts) < 2:
        return True
    rest = parts[1]
    for col in rest.split(","):
        for leaf in measure_arg_leaves(_normalize_measure_arg(col)):
            if leaf != "*" and _is_single_dot_cte_leak_token(leaf):
                return False
    return True


def _measure_inner_is_atomic(inner: str) -> bool:
    parts = inner.split(",", 1)
    if len(parts) < 2:
        return False
    func = parts[0].strip().upper()
    args = [_normalize_measure_arg(a) for a in parts[1].split(",") if a.strip()]

    def _atomic(arg: str) -> bool:
        return bool(_ATOMIC_MEASURE_ARG_RE.match(arg or ""))

    if func in {"SUM", "AVG", "MIN", "MAX", "APPROX_COUNT_DISTINCT", "COUNT_DISTINCT"}:
        return len(args) == 1 and _atomic(args[0]) and args[0] not in {"*", "1"}
    if func == "COUNT":
        return len(args) == 1 and (args[0] in {"*", "1"} or _atomic(args[0]))
    if func == "COUNTIF":
        return len(args) == 1 and _atomic(args[0]) and args[0] not in {"*", "1"}
    return False


def _is_numeric_type(data_type: str) -> bool:
    dt = (data_type or "").strip().lower()
    return dt.startswith(
        (
            "tinyint",
            "smallint",
            "int",
            "integer",
            "bigint",
            "float",
            "double",
            "decimal",
            "numeric",
            "real",
        )
    )


def _candidate_column_names(col_ref: str, source_tables: List[str]) -> Set[str]:
    ref = _normalize_identifier_token(col_ref).lower()
    if not ref or ref in {"*", "1"}:
        return set()
    if "+" in ref or "#" in ref:
        # Derived token: candidates come from its base columns (hash stripped).
        candidates_from_leaves: Set[str] = set()
        for leaf in measure_arg_leaves(ref):
            candidates_from_leaves |= _candidate_column_names(leaf, source_tables)
        return candidates_from_leaves
    parts = [p for p in ref.split(".") if p]
    candidates = {parts[-1]}
    for table in source_tables:
        norm_table = str(table or "").strip().lower()
        if norm_table and ref.startswith(norm_table + "."):
            remainder = ref[len(norm_table) + 1 :]
            if remainder:
                candidates.add(remainder.split(".")[0])
    if len(parts) >= 3:
        candidates.add(parts[1])
    if len(parts) >= 5:
        candidates.add(parts[3])
    return {c for c in candidates if c and not c.isdigit()}


def _identifier_refs(expr: str) -> List[str]:
    refs: List[str] = []
    for match in _IDENTIFIER_RE.finditer(_strip_identifier_quotes(expr or "")):
        token = match.group(0)
        if token.upper() in _SQL_KEYWORDS:
            continue
        refs.append(token)
    return refs


def _known_columns_for_tables(
    source_tables: List[str],
    catalog_columns: Optional[Dict[str, Set[str]]],
) -> Dict[str, Set[str]]:
    if not catalog_columns:
        return {}
    return {
        str(table or "").strip().lower(): set(catalog_columns.get(str(table or "").strip().lower(), set()))
        for table in source_tables
    }


def _allows_missing_system_metadata(
    source_tables: List[str],
    metadata: Optional[Dict[str, Any]],
) -> bool:
    if not metadata:
        return False
    metadata_keys = {str(k or "").strip().lower() for k in metadata}
    return any(
        is_trusted_system_source_object(table) and str(table or "").strip().lower() not in metadata_keys
        for table in source_tables
    )


def _column_exists_direct(
    col_ref: str,
    source_tables: List[str],
    catalog_columns: Optional[Dict[str, Set[str]]],
) -> bool:
    if not catalog_columns:
        return True
    ref = _normalize_identifier_token(col_ref).lower()
    if not ref or ref in {"*", "1"}:
        return True
    if is_derived_measure_arg(ref) or "+" in ref:
        return any(_column_exists_direct(leaf, source_tables, catalog_columns) for leaf in measure_arg_leaves(ref))
    candidates = _candidate_column_names(ref, source_tables)
    if not candidates:
        return False

    direct_table = ".".join(ref.split(".")[:-1]) if ref.count(".") >= 2 else ""
    if direct_table:
        table_columns = catalog_columns.get(direct_table, set())
        if any(candidate in table_columns for candidate in candidates):
            return True

    known_columns = _known_columns_for_tables(source_tables, catalog_columns)
    return any(candidate in table_columns for candidate in candidates for table_columns in known_columns.values())


def _lookup_derived_expression(
    col_ref: str,
    derived_expressions: Optional[Dict[str, str]],
) -> Optional[str]:
    if not derived_expressions:
        return None
    ref = str(col_ref or "").strip()
    norm_ref = _normalize_identifier_token(ref).lower()
    direct = derived_expressions.get(ref) or derived_expressions.get(ref.lower()) or derived_expressions.get(norm_ref)
    if direct:
        return direct
    for key, value in derived_expressions.items():
        if _normalize_identifier_token(key).lower() == norm_ref:
            return value
    return None


def _column_exists_on_tables(
    col_ref: str,
    source_tables: List[str],
    catalog_columns: Optional[Dict[str, Set[str]]],
    derived_expressions: Optional[Dict[str, str]] = None,
) -> bool:
    if not catalog_columns:
        return True
    ref = _normalize_identifier_token(col_ref).lower()
    if not ref or ref in {"*", "1"}:
        return True
    if _column_exists_direct(ref, source_tables, catalog_columns):
        return True

    expr = _lookup_derived_expression(col_ref, derived_expressions)
    if expr:
        for derived_ref in _identifier_refs(str(expr)):
            if _column_exists_direct(derived_ref, source_tables, catalog_columns):
                return True

    return _allows_missing_system_metadata(source_tables, catalog_columns)


def _candidate_types_for_ref(
    col_ref: str,
    source_tables: List[str],
    catalog_column_types: Optional[Dict[str, Dict[str, str]]],
) -> List[str]:
    if not catalog_column_types:
        return []
    ref = _normalize_identifier_token(col_ref).lower()
    if not ref or ref in {"*", "1"}:
        return []
    if is_derived_measure_arg(ref) or "+" in ref:
        out_leaves: List[str] = []
        for leaf in measure_arg_leaves(ref):
            out_leaves.extend(_candidate_types_for_ref(leaf, source_tables, catalog_column_types))
        return out_leaves

    candidates = _candidate_column_names(ref, source_tables)
    out: List[str] = []
    direct_table = ".".join(ref.split(".")[:-1]) if ref.count(".") >= 2 else ""
    if direct_table:
        for candidate in candidates:
            dt = (catalog_column_types.get(direct_table) or {}).get(candidate)
            if dt:
                out.append(dt)
    for table in source_tables:
        for candidate in candidates:
            dt = (catalog_column_types.get(str(table or "").strip().lower()) or {}).get(candidate)
            if dt:
                out.append(dt)
    return out


def _column_has_numeric_type(
    col_ref: str,
    source_tables: List[str],
    catalog_column_types: Optional[Dict[str, Dict[str, str]]],
    derived_expressions: Optional[Dict[str, str]] = None,
) -> bool:
    if not catalog_column_types:
        return True
    candidate_types = _candidate_types_for_ref(col_ref, source_tables, catalog_column_types)
    if any(_is_numeric_type(t) for t in candidate_types):
        return True

    expr = _lookup_derived_expression(col_ref, derived_expressions)
    if expr:
        for derived_ref in _identifier_refs(str(expr)):
            derived_types = _candidate_types_for_ref(derived_ref, source_tables, catalog_column_types)
            if any(_is_numeric_type(t) for t in derived_types):
                return True

    return _allows_missing_system_metadata(source_tables, catalog_column_types)


def _filter_group_schema_compat(
    source_tables: List[str],
    dimensions: List[str],
    measures: List[str],
    *,
    catalog_columns: Optional[Dict[str, Set[str]]] = None,
    catalog_column_types: Optional[Dict[str, Dict[str, str]]] = None,
    derived_expressions: Optional[Dict[str, str]] = None,
) -> tuple[List[str], List[str]]:
    """Early mining filter: keep only dims/measures compatible with known source tables."""
    filtered_dims: List[str] = []
    for dim in dimensions:
        token = _normalize_identifier_token(dim)
        if not token:
            continue
        if is_expression_skeleton_token(token):
            filtered_dims.append(token)  # downstream GROUP BY expression: the spine decides
            continue
        if not (re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", token) or is_keyed_expression_token(token)):
            continue
        if _column_exists_on_tables(token, source_tables, catalog_columns, derived_expressions):
            filtered_dims.append(token)

    filtered_measures: List[str] = []
    for measure in measures:
        if composed_token_from_measure(measure) is not None:
            filtered_measures.append(measure)  # kept only if its components survive (merge)
            continue
        normalized_measure = _normalize_measure_inner(measure)
        if not _measure_inner_has_no_cte_leak(normalized_measure):
            continue
        if not _measure_inner_is_atomic(normalized_measure):
            continue
        func, rest = normalized_measure.split(",", 1)
        arg = rest.strip()
        if not _column_exists_on_tables(arg, source_tables, catalog_columns, derived_expressions):
            continue
        if func.strip().upper() in {"SUM", "AVG"} and arg not in {"*", "1"}:
            if not _column_has_numeric_type(arg, source_tables, catalog_column_types, derived_expressions):
                continue
        filtered_measures.append(normalized_measure)

    return filtered_dims, filtered_measures


def _parse_features(path: List[str]) -> Dict[str, Any]:
    """Extract structured components from a pattern's SPJG feature path."""
    tables: Set[str] = set()
    joins: Set[str] = set()
    dimensions: Set[str] = set()
    measures: Set[str] = set()
    predicates: Set[str] = set()
    windows: Set[str] = set()
    composed: Dict[str, List[str]] = {}

    for feat in path:
        if feat.startswith("J:table("):
            table = feat[len("J:table(") : -1]
            if _is_real_table(table):
                tables.add(table)
        elif feat.startswith("J:join("):
            joins.add(feat)
        elif feat.startswith("G:dim("):
            dim = _normalize_identifier_token(feat[len("G:dim(") : -1])
            if not _is_single_dot_cte_leak_token(dim):
                dimensions.add(dim)
        elif feat.startswith("A:func("):
            inner = _normalize_measure_inner(feat[len("A:func(") : -1])
            if _measure_inner_has_no_cte_leak(inner) and _measure_inner_is_atomic(inner):
                measures.add(inner)
        elif feat.startswith("C:compose("):
            parsed_composed = parse_composed_feature(feat)
            if parsed_composed:
                token, components = parsed_composed
                composed[token] = [_normalize_measure_inner(component) for component in components]
                measures.add(composed_measure_key(token))
        elif feat.startswith("W:func("):
            windows.add(feat)
        elif feat.startswith("P:"):
            predicates.add(feat)

    return {
        "tables": tables,
        "joins": joins,
        "dimensions": dimensions,
        "measures": measures,
        "predicates": predicates,
        "windows": windows,
        "composed": composed,
    }


def _drop_orphan_composed(
    measures: List[str],
    composed_components: Dict[str, List[str]],
) -> List[str]:
    """Keep a composed measure only when every component measure is kept too."""
    atomic = {m for m in measures if composed_token_from_measure(m) is None}
    kept: List[str] = []
    for measure in measures:
        token = composed_token_from_measure(measure)
        if token is None:
            kept.append(measure)
            continue
        components = composed_components.get(token) or []
        if components and all(component in atomic for component in components):
            kept.append(measure)
    return kept


def _table_short_label(fqn: str) -> str:
    """Produce a human-friendly label for a fully-qualified table name."""
    short = fqn.rsplit(".", 1)[-1]
    return _TABLE_LABELS.get(short, short.replace("_", " ").title())


def _generate_display_name(g: Dict[str, Any]) -> str:
    """Build a concise business-friendly name from group structure."""
    tables = g.get("source_tables", [])
    dims = g.get("dimensions", [])
    measures = g.get("measures", [])

    if not tables:
        return "Unknown Pattern"

    primary_label = _table_short_label(tables[0])
    if len(tables) > 3:
        secondary = [_table_short_label(t) for t in tables[1:3]]
        table_part = f"{primary_label} + {', '.join(secondary)} +{len(tables) - 3} more"
    elif len(tables) > 1:
        secondary = [_table_short_label(t) for t in tables[1:]]
        table_part = f"{primary_label} + {', '.join(secondary)}"
    else:
        table_part = primary_label

    agg_part = ""
    if measures:
        first_measure = measures[0]
        parts = first_measure.split(",", 1)
        func = parts[0].upper() if parts else ""
        verb = _AGG_VERBS.get(func, func)
        if verb:
            col = parts[1] if len(parts) > 1 else ""
            col_label = display_measure_arg(col).replace("_", " ").strip() if col and col != "*" else ""
            agg_part = f"{verb} {col_label}".strip() if col_label else verb

    dim_part = ""
    if dims:
        dim_labels = [d.replace("_", " ").title() for d in dims[:2]]
        dim_part = "by " + ", ".join(dim_labels)
        if len(dims) > 2:
            dim_part += f" +{len(dims) - 2}"

    name_parts = [table_part]
    if agg_part:
        name_parts.append(agg_part)
    if dim_part:
        name_parts.append(dim_part)

    name = " - ".join(name_parts) if len(name_parts) > 1 else name_parts[0]
    if len(name) > 120:
        name = name[:117] + "..."
    return name


def _generate_description(g: Dict[str, Any]) -> str:
    """Build a one-liner description from group structure."""
    tables = g.get("source_tables", [])
    dims = g.get("dimensions", [])
    measures = g.get("measures", [])
    freq = g.get("total_frequency", 0)
    n_patterns = g.get("num_patterns_merged", 0)

    table_labels = [_table_short_label(t) for t in tables]

    if len(tables) > 1:
        action = f"Queries joining {', '.join(table_labels)}"
    else:
        action = f"Queries on {table_labels[0]}" if table_labels else "Queries"

    parts = [action]

    if measures:
        readable = []
        for m in measures[:3]:
            mp = m.split(",", 1)
            func = mp[0].upper()
            col = display_measure_arg(mp[1]) if len(mp) > 1 else "*"
            verb = _AGG_VERBS.get(func, func)
            readable.append(f"{verb}({col})".strip() if verb else f"{func}({col})")
        parts.append("computing " + ", ".join(readable))

    if dims:
        parts.append("grouped by " + ", ".join(dims[:4]))

    parts.append(f"seen {freq:,} times across {n_patterns} structural pattern{'s' if n_patterns != 1 else ''}")

    return ", ".join(parts) + "."


def _stable_bootstrap_seed(*parts: object) -> int:
    raw = "::".join(str(part or "") for part in parts)
    return int(hashlib.sha256(raw.encode()).hexdigest()[:16], 16)


def _group_member_item_vectors(
    member_patterns: List[Dict[str, Any]],
    item_type: str,
) -> List[tuple[List[str], float]]:
    item_vectors: List[tuple[List[str], float]] = []
    for pattern in member_patterns:
        features = pattern.get("full_features") or pattern.get("path", [])
        parsed = _parse_features(features)
        if item_type == "G":
            items = sorted(parsed["dimensions"])
        elif item_type == "A":
            items = sorted(parsed["measures"])
        else:
            items = []
        if not items:
            continue
        item_vectors.append(
            (
                items,
                support_weight(
                    pattern.get("effective_frequency"),
                    pattern.get("effective_freq"),
                    pattern.get("frequency"),
                ),
            )
        )
    return item_vectors


def _selected_feature_tokens(
    selected_dims: Sequence[str],
    selected_measures: Sequence[str],
) -> List[str]:
    tokens: set[str] = set()
    for dim in selected_dims or ():
        norm_dim = _normalize_identifier_token(dim)
        if norm_dim:
            tokens.add(norm_dim)

    for measure in selected_measures or ():
        if composed_token_from_measure(measure) is not None:
            continue  # components are selected as their own measures
        normalized_measure = _normalize_measure_inner(measure)
        if "," not in normalized_measure:
            continue
        _func, rest = normalized_measure.split(",", 1)
        for arg in (part.strip() for part in rest.split(",") if part.strip()):
            norm_arg = _normalize_measure_arg(arg)
            if norm_arg and norm_arg not in {"*", "1"}:
                tokens.add(norm_arg)
    return sorted(tokens)


def _table_fqn_from_ast_node(table_node: Any) -> str:
    parts = []
    for raw in (
        getattr(table_node, "catalog", None),
        getattr(table_node, "db", None),
        getattr(table_node, "name", None),
    ):
        text = str(raw or "").replace("`", "").replace('"', "").strip()
        if text:
            parts.append(text)
    fqn = ".".join(parts)
    return fqn if _is_real_table(fqn) else ""


def _recover_schema_stripped_sources(
    source_tables: List[str],
    selected_dims: Sequence[str],
    selected_measures: Sequence[str],
    example_sqls: Sequence[str],
    *,
    catalog_columns: Optional[Dict[str, Set[str]]] = None,
    derived_expressions: Optional[Dict[str, str]] = None,
    allowed_catalog: Optional[str] = None,
    allowed_schema: Optional[str] = None,
) -> tuple[List[str], Dict[str, str]]:
    """Recover missing source tables from representative SQL when dimensions were stripped."""
    if not catalog_columns:
        return list(source_tables), dict(derived_expressions or {})

    tokens = _selected_feature_tokens(selected_dims, selected_measures)
    if not tokens:
        return list(source_tables), dict(derived_expressions or {})

    recovered_tables = {str(table or "").strip().lower() for table in (source_tables or []) if str(table or "").strip()}
    merged_derived = dict(derived_expressions or {})
    candidate_tables: set[str] = set()

    from sqlglot import exp

    from .ast_parser import parse_query
    from .spjg_extractor import extract_spjg

    for sql in example_sqls or ():
        text = str(sql or "").strip()
        if not text:
            continue
        try:
            parsed = parse_query(text)
            profile = extract_spjg(parsed)
            for key, value in (profile.derived_expressions or {}).items():
                if key not in merged_derived:
                    merged_derived[key] = value
            if parsed.lineage_graph is not None:
                candidate_tables.update(
                    normalize_source_object_fqn(table)
                    for table in (parsed.lineage_graph.source_tables or ())
                    if _is_real_table(normalize_source_object_fqn(table))
                )
            if parsed.ast is not None:
                for table_node in parsed.ast.find_all(exp.Table):
                    fqn = normalize_source_object_fqn(_table_fqn_from_ast_node(table_node))
                    if _is_real_table(fqn):
                        candidate_tables.add(fqn)
        except Exception:  # noqa: BLE001 - an example that does not parse adds no table
            continue

    if allowed_catalog or allowed_schema:
        candidate_tables = {
            table
            for table in candidate_tables
            if source_object_matches_scope(
                table,
                default_catalog=allowed_catalog or "",
                default_schema=allowed_schema or "",
            )
        }

    for table in sorted(candidate_tables):
        if table in recovered_tables:
            continue
        owns_selected_token = False
        for token in tokens:
            if _column_exists_on_tables(token, [table], catalog_columns, merged_derived):
                owns_selected_token = True
                break
        if owns_selected_token:
            recovered_tables.add(table)

    return sorted(recovered_tables), merged_derived


def _semantic_group_key(parsed: Dict[str, Set[str]]) -> tuple:
    """Build a richer grouping key from the full semantic surface.

    Groups by: source tables + join graph + dimension grain.
    This prevents unrelated query shapes on the same tables from collapsing
    into one group, while still merging structurally compatible patterns.
    """
    tables = frozenset(parsed["tables"])
    joins = frozenset(parsed["joins"])
    dims = frozenset(parsed["dimensions"])
    return (tables, joins, dims)


def merge_patterns(
    top_patterns: List[Dict[str, Any]],
    *,
    catalog_columns: Optional[Dict[str, Set[str]]] = None,
    catalog_column_types: Optional[Dict[str, Dict[str, str]]] = None,
    catalog_table_types: Optional[Dict[str, str]] = None,
    allowed_catalog: Optional[str] = None,
    allowed_schema: Optional[str] = None,
    feature_support_bootstrap_n: int = 0,
    feature_support_stability_weight: float = 0.0,
    feature_support_adaptive_types: Optional[Sequence[str] | str] = None,
) -> List[Dict[str, Any]]:
    """Merge patterns sharing the same semantic surface into metric view groups.

    Groups by source tables + join graph + dimension grain, not just tables.
    Uses `full_features` (consensus SPJG) when available; falls back to `path`.
    """
    groups: Dict[tuple, Dict[str, Any]] = defaultdict(
        lambda: {
            "tables": set(),
            "joins": set(),
            "dimensions": set(),
            "measures": set(),
            "predicates": set(),
            "windows": set(),
            "member_patterns": [],
            "member_pattern_ids": [],
            "total_frequency": 0,
            "total_impact": 0.0,
            "total_compute_waste": 0.0,
            "example_sqls": [],
            "_derived_union": {},
            "_composed_union": {},
            "_best_lineage_q": -1.0,
            "_best_example_sql": "",
            "_support_weight_total": 0.0,
            "_join_weights": defaultdict(float),
            "_dimension_weights": defaultdict(float),
            "_measure_weights": defaultdict(float),
            "_predicate_weights": defaultdict(float),
            "_window_weights": defaultdict(float),
        }
    )

    for pattern in top_patterns:
        features = pattern.get("full_features") or pattern.get("path", [])
        parsed = _parse_features(features)
        table_key = frozenset(parsed["tables"])

        if not table_key:
            continue
        if allowed_catalog or allowed_schema:
            if any(
                not source_object_matches_scope(
                    table_name,
                    default_catalog=allowed_catalog or "",
                    default_schema=allowed_schema or "",
                )
                for table_name in table_key
            ):
                continue

        sem_key = _semantic_group_key(parsed)
        g = groups[sem_key]
        pattern_weight = support_weight(
            pattern.get("effective_frequency"),
            pattern.get("effective_freq"),
            pattern.get("frequency"),
        )
        g["tables"].update(parsed["tables"])
        g["joins"].update(parsed["joins"])
        g["dimensions"].update(parsed["dimensions"])
        g["measures"].update(parsed["measures"])
        for token, components in parsed["composed"].items():
            g["_composed_union"].setdefault(token, components)
        g["predicates"].update(parsed["predicates"])
        g["windows"].update(parsed["windows"])
        g["_support_weight_total"] += pattern_weight
        for join in parsed["joins"]:
            g["_join_weights"][join] += pattern_weight
        for dim in parsed["dimensions"]:
            g["_dimension_weights"][dim] += pattern_weight
        for measure in parsed["measures"]:
            g["_measure_weights"][measure] += pattern_weight
        for predicate in parsed["predicates"]:
            g["_predicate_weights"][predicate] += pattern_weight
        for window in parsed["windows"]:
            g["_window_weights"][window] += pattern_weight
        g["member_patterns"].append(pattern)

        pid = pattern.get("pattern_id") or pattern.get("id", "")
        if not pid:
            path = pattern.get("path", [])
            pid = hashlib.sha256("|".join(sorted(path)).encode()).hexdigest()[:16]
        g["member_pattern_ids"].append(pid)

        g["total_frequency"] += pattern.get("frequency", 0)
        g["total_impact"] += pattern.get("impact_score", 0)
        g["total_compute_waste"] += pattern.get("compute_waste_sec", 0)

        example = pattern.get("example_sql", "")
        if example and len(g["example_sqls"]) < 5:
            g["example_sqls"].append(example[:2000])

        du = g["_derived_union"]
        for k, v in (pattern.get("derived_expressions") or {}).items():
            if k not in du:
                du[k] = v

        pq = float(pattern.get("lineage_resolution_quality", 0.0))
        if example and pq >= g["_best_lineage_q"]:
            g["_best_lineage_q"] = pq
            g["_best_example_sql"] = example[:2000]

    results = []
    skipped_oversized = 0
    invalid_source_groups = 0
    invalid_no_grain_groups = 0
    for sem_key, g in groups.items():
        sorted_tables = sorted(g["tables"])
        if len(sorted_tables) > MAX_GROUP_TABLES:
            skipped_oversized += 1
            logger.warning(
                "Skipping oversized group with %d tables (max %d): %s",
                len(sorted_tables),
                MAX_GROUP_TABLES,
                ", ".join(sorted_tables[:5]) + "...",
            )
            continue
        support_total = float(g.get("_support_weight_total") or len(g["member_patterns"]) or 1.0)
        dimension_stability: Dict[str, float] = {}
        measure_stability: Dict[str, float] = {}
        if feature_support_bootstrap_n > 0:
            dimension_stability = build_bootstrap_feature_stability(
                _group_member_item_vectors(g["member_patterns"], "G"),
                "G",
                bootstrap_n=feature_support_bootstrap_n,
                seed=_stable_bootstrap_seed(*(sorted(g["member_pattern_ids"]) + ["G"])),
                adaptive_types=feature_support_adaptive_types,
            )
            measure_stability = build_bootstrap_feature_stability(
                _group_member_item_vectors(g["member_patterns"], "A"),
                "A",
                bootstrap_n=feature_support_bootstrap_n,
                seed=_stable_bootstrap_seed(*(sorted(g["member_pattern_ids"]) + ["A"])),
                adaptive_types=feature_support_adaptive_types,
            )
        selected_joins = select_weighted_items(g["_join_weights"], "J", support_total) or sorted(g["joins"])
        selected_dims = select_weighted_items(
            g["_dimension_weights"],
            "G",
            support_total,
            stability_by_item=dimension_stability or None,
            stability_weight=feature_support_stability_weight,
            adaptive_types=feature_support_adaptive_types,
        )
        selected_measures = select_weighted_items(
            g["_measure_weights"],
            "A",
            support_total,
            stability_by_item=measure_stability or None,
            stability_weight=feature_support_stability_weight,
            adaptive_types=feature_support_adaptive_types,
        )
        selected_predicates = select_weighted_items(g["_predicate_weights"], "P", support_total) or sorted(
            g["predicates"]
        )
        selected_windows = select_weighted_items(g["_window_weights"], "W", support_total) or sorted(g["windows"])
        source_validation = classify_source_objects(sorted_tables, catalog_table_types)

        best_sql = (g.get("_best_example_sql") or "").strip()
        exs = list(g["example_sqls"])
        if best_sql:
            exs = [best_sql] + [x for x in exs if x != best_sql][:4]
        elif not exs:
            exs = []

        derived_union = dict(g.get("_derived_union") or {})
        filtered_dims, filtered_measures = _filter_group_schema_compat(
            sorted_tables,
            selected_dims,
            selected_measures,
            catalog_columns=catalog_columns,
            catalog_column_types=catalog_column_types,
            derived_expressions=derived_union,
        )
        composed_components = dict(g.get("_composed_union") or {})
        filtered_measures = _drop_orphan_composed(filtered_measures, composed_components)
        if selected_dims and not filtered_dims:
            recovered_tables, recovered_derived = _recover_schema_stripped_sources(
                sorted_tables,
                selected_dims,
                selected_measures,
                exs,
                catalog_columns=catalog_columns,
                derived_expressions=derived_union,
                allowed_catalog=allowed_catalog,
                allowed_schema=allowed_schema,
            )
            if recovered_tables != sorted_tables or recovered_derived != derived_union:
                recovered_source_validation = classify_source_objects(recovered_tables, catalog_table_types)
                recovered_dims, recovered_measures = _filter_group_schema_compat(
                    recovered_tables,
                    selected_dims,
                    selected_measures,
                    catalog_columns=catalog_columns,
                    catalog_column_types=catalog_column_types,
                    derived_expressions=recovered_derived,
                )
                if recovered_dims:
                    sorted_tables = recovered_tables
                    derived_union = recovered_derived
                    source_validation = recovered_source_validation
                    filtered_dims = recovered_dims
                    filtered_measures = _drop_orphan_composed(recovered_measures, composed_components)

        group_signature = compute_group_signature(
            sorted_tables,
            selected_joins,
            filtered_dims,
            filtered_measures,
        )
        group_id = group_signature[:16]

        group_data = {
            "group_id": group_id,
            "group_signature": group_signature,
            "source_tables": sorted_tables,
            "join_features": selected_joins,
            "dimensions": filtered_dims,
            "measures": filtered_measures,
            "predicates": selected_predicates,
            "windows": selected_windows,
            "member_pattern_ids": g["member_pattern_ids"],
            "num_patterns_merged": len(g["member_patterns"]),
            "total_frequency": g["total_frequency"],
            "total_impact": g["total_impact"],
            "total_compute_waste": g["total_compute_waste"],
            "example_sqls": exs,
            "derived_expressions": derived_union,
            "composed_components": {
                token: components
                for token, components in composed_components.items()
                if composed_measure_key(token) in filtered_measures
            },
            "lineage_resolution_quality": float(g.get("_best_lineage_q", 0.0)),
            "dimension_support": build_feature_support_payload(
                {f"G:dim({dim})": float(weight or 0.0) for dim, weight in g["_dimension_weights"].items()},
                support_total,
                [f"G:dim({dim})" for dim in filtered_dims],
                stability_by_item=(
                    {f"G:dim({dim})": score for dim, score in dimension_stability.items()}
                    if dimension_stability
                    else None
                ),
                stability_weight=feature_support_stability_weight,
                adaptive_types=feature_support_adaptive_types,
            ),
            "measure_support": build_feature_support_payload(
                {f"A:func({measure})": float(weight or 0.0) for measure, weight in g["_measure_weights"].items()},
                support_total,
                [f"A:func({measure})" for measure in filtered_measures],
                stability_by_item=(
                    {f"A:func({measure})": score for measure, score in measure_stability.items()}
                    if measure_stability
                    else None
                ),
                stability_weight=feature_support_stability_weight,
                adaptive_types=feature_support_adaptive_types,
            ),
        }
        if not source_status_supported(source_validation["status"]):
            invalid_source_groups += 1
            invalid = source_validation["non_base_source_objects"] or source_validation["unknown_source_objects"]
            reason_prefix = (
                "foreign tables and metric views are not supported as sources"
                if source_validation["non_base_source_objects"]
                else "source objects could not be resolved in information_schema.tables"
            )
            group_data["group_state"] = "INVALID"
            group_data["suppression_reason"] = f"{reason_prefix}: {', '.join(invalid[:5])}"
        elif not filtered_dims and not g["dimensions"] and not g["_dimension_weights"]:
            invalid_no_grain_groups += 1
            group_data["group_state"] = "INVALID"
            group_data["suppression_reason"] = "no mined grouping dimensions for metric view candidate"

        group_data["window_measures"] = _parse_window_measures(sorted(g["windows"]))
        group_data["display_name"] = _generate_display_name(group_data)
        group_data["description"] = _generate_description(group_data)

        results.append(group_data)

    results.sort(key=lambda x: x["total_impact"], reverse=True)

    if skipped_oversized:
        logger.info("Skipped %d oversized groups (>%d tables)", skipped_oversized, MAX_GROUP_TABLES)
    if invalid_source_groups:
        logger.info("Marked %d merged groups INVALID due to non-base or unknown source objects", invalid_source_groups)
    if invalid_no_grain_groups:
        logger.info("Marked %d merged groups INVALID due to missing mined grouping dimensions", invalid_no_grain_groups)

    logger.info(
        "Merged %d patterns into %d metric view groups",
        len(top_patterns),
        len(results),
    )
    for i, g in enumerate(results[:10]):
        logger.info(
            "  Group %d: %s (dims=%d, measures=%d, patterns=%d, impact=%.0f)",
            i + 1,
            g.get("display_name", "?"),
            len(g["dimensions"]),
            len(g["measures"]),
            g["num_patterns_merged"],
            g["total_impact"],
        )

    return results


def _parse_window_measures(window_features: List[str]) -> List[Dict[str, str]]:
    """Convert W: feature strings into structured window measure descriptors."""
    results = []
    for feat in window_features:
        if not feat.startswith("W:func("):
            continue
        inner = feat[len("W:func(") : -1]
        parts = {}
        for segment in inner.split(","):
            if ":" in segment:
                key, val = segment.split(":", 1)
                parts[key.strip()] = val.strip()
            elif not parts:
                parts["func"] = segment.strip()

        func = parts.get("func", "UNKNOWN")
        agg_cols = parts.get("AGG", "")
        partition = parts.get("PARTITION", "?")
        order = parts.get("ORDER", "?")
        range_hint = parts.get("RANGE", "current")

        range_yaml = "current"
        if "cumulative" in range_hint:
            range_yaml = "cumulative"
        elif "trailing" in range_hint:
            range_yaml = range_hint.replace("_", " ")

        results.append(
            {
                "func": func,
                "agg_columns": agg_cols,
                "partition_by": partition,
                "order_by": order,
                "range": range_yaml,
            }
        )
    return results


def compute_group_signature(
    source_tables: List[str],
    join_features: List[str],
    dimensions: List[str],
    measures: List[str],
) -> str:
    """Deterministic signature from the full semantic surface of a group."""
    parts = [
        "T:" + "|".join(sorted(source_tables)),
        "J:" + "|".join(sorted(join_features)),
        "D:" + "|".join(sorted(dimensions)),
        "M:" + "|".join(sorted(measures)),
    ]
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()[:32]


def is_covered_by(
    candidate_tables: List[str],
    candidate_dims: List[str],
    candidate_measures: List[str],
    finalized_tables: List[str],
    finalized_dims: List[str],
    finalized_measures: List[str],
    candidate_joins: List[str] | None = None,
    finalized_joins: List[str] | None = None,
) -> bool:
    """Conservative coverage test: candidate is covered if its semantic
    surface is a subset of the finalized MV's surface.

    Checks tables (exact match), joins (subset if provided),
    dimensions (subset), and measures (subset).
    """
    if set(candidate_tables) != set(finalized_tables):
        return False
    if candidate_joins is not None and finalized_joins is not None:
        if not set(candidate_joins).issubset(set(finalized_joins)):
            return False
    if not set(candidate_dims).issubset(set(finalized_dims)):
        return False
    if not set(candidate_measures).issubset(set(finalized_measures)):
        return False
    return True
