"""
UC Metric View YAML generator - hybrid approach.

  1. Code builds a deterministic YAML skeleton from spine + derived_expressions
     (from lineage-aware SPJG / pattern merger).
  2. LLM only adds display_name labels and metric view comment - never changes expr.
  3. Optional batched compile-probe SQL for warehouse validation before CREATE.
"""

import json
import logging
import re
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, cast

import yaml as _yaml
from sqlglot import exp, parse_one

from .ast_parser import parse_query
from .config import DatabricksConfig, PipelineConfig
from .databricks_sql_emit import (
    DATABRICKS_SQL_DIALECT,
    emit_aggregate_star,
    emit_aggregate_with_args,
    validate_emitted_measure_exprs,
)
from .ddl_guard import quote_fqn
from .discovery_filters import APP_PROBE_COMMENT, with_probe_marker
from .field_map import build_field_map, build_view_scope
from .join_cardinality import (
    CODE_INNER_JOIN,
    MODE_OFF,
    MODE_STRICT,
    check_joins_against_warehouse,
    classify_joins_against_warehouse,
    normalize_cardinality_mode,
    probe_inner_orphans,
    timed_fetchall,
)
from .lineage_resolver import ColumnLineageGraph, ResolvedColumn
from .llm_client import LLMCancelled, LLMClient
from .measure_grain import (
    apply_grain_rules,
    has_one_to_many,
    servable_impact,
    warehouse_supports_one_to_many,
)
from .measure_tokens import (
    MeasureTokenKeyMissing,
    composed_token_from_measure,
    is_keyed_expression_token,
    measure_arg_leaves,
    strip_measure_hash,
)
from .mv_diagnostics import build_diagnostics_from_generate_result
from .source_object_metadata import (
    classify_source_objects,
    normalize_source_object_fqn,
    normalize_source_object_table_type,
    source_status_supported,
)
from .spine_extractor import extract_spine
from .spjg_extractor import extract_spjg, top_level_aggregates
from .sql_masking import contains_literal, literal_tokens, mask_sql

logger = logging.getLogger(__name__)


class BindingDropGenerationError(RuntimeError):
    """Generation rejected because binding validation dropped required fields."""

    def __init__(self, diagnostics: Dict[str, Any], *, example_sql_snapshot: str = ""):
        self.diagnostics = diagnostics
        self.example_sql_snapshot = example_sql_snapshot
        super().__init__(diagnostics.get("user_summary") or "Metric view generation rejected.")


UC_TAG_CONTRACT = {
    "generated_by": "automated_uc_metric_views",
    "semantic_asset_type": "metric_view",
    "origin": "query_history",
    "optimizer_generated": "true",
}

_JOIN_PARSE_RE = re.compile(r"^J:join\(([^,]+),([^,]+),ON:(.*)\)$")


# ---------------------------------------------------------------------------
# Catalog-backed column resolution
# ---------------------------------------------------------------------------


def resolve_spine_columns(
    executor: Any,
    spine_tables: List[str],
    on_progress: Optional[Callable[[str, str], None]] = None,
    cached_columns: Optional[Dict[str, set]] = None,
    cached_column_types: Optional[Dict[str, Dict[str, str]]] = None,
    column_types_out: Optional[Dict[str, Dict[str, str]]] = None,
) -> Dict[str, set]:
    """Resolve catalog columns for spine tables → {fqn: {col, ...}}.

    Uses *cached_columns* first (Discovery-persisted Lakebase cache), then falls
    back to live warehouse metadata per table via ``DESCRIBE``. Returns any
    successfully resolved subset on error (graceful fallback to lineage-only validation).

    *executor* is a ``SQLExecutor`` (duck-typed to avoid circular imports).
    Optional *on_progress* receives ``(stage, message)`` for long live metadata queries
    (wired to MV create NDJSON heartbeats).
    """
    resolved: Dict[str, set] = {}
    resolved_types: Dict[str, Dict[str, str]] = {}
    if cached_columns:
        for fqn, cols in cached_columns.items():
            norm_cols = {str(c).strip().lower() for c in (cols or set()) if str(c).strip()}
            if norm_cols:
                norm_fqn = str(fqn).strip().lower()
                resolved[norm_fqn] = norm_cols
                cached_types = {
                    str(k).strip().lower(): str(v).strip().lower()
                    for k, v in ((cached_column_types or {}).get(fqn) or {}).items()
                    if str(k).strip()
                }
                if cached_types:
                    resolved_types[norm_fqn] = cached_types

    if not spine_tables:
        if column_types_out is not None:
            column_types_out.clear()
            column_types_out.update(resolved_types)
        return resolved
    if executor is None:
        if column_types_out is not None:
            column_types_out.clear()
            column_types_out.update(resolved_types)
        return resolved

    missing_tables: List[Tuple[str, str, str]] = []
    for fqn in spine_tables:
        parts = fqn.replace("`", "").replace('"', "").strip().split(".")
        if len(parts) != 3:
            continue
        catalog, schema, table = [p.lower() for p in parts]
        norm_fqn = f"{catalog}.{schema}.{table}"
        if norm_fqn not in resolved:
            missing_tables.append((catalog, schema, table))

    for catalog, schema, table in missing_tables:
        sql = f"DESCRIBE {quote_fqn(f'{catalog}.{schema}.{table}')}"

        def _poll(
            sid: str,
            state: str,
            elapsed: float,
            fq_name: str = f"{catalog}.{schema}.{table}",
        ) -> None:
            if on_progress:
                short = sid[:12] if sid else "?"
                on_progress(
                    "catalog_sql",
                    f"`{fq_name}` DESCRIBE: {state} ({elapsed:.0f}s) {short}…",
                )

        try:
            result = executor.execute(
                sql,
                wait_timeout="30s",
                row_limit=50000,
                on_poll=_poll if on_progress else None,
            )
            data = result.get("result", {}).get("data_array", [])
            live_cols = set()
            for row in data:
                col_name = str((row[0] if row else "") or "").strip().lower()
                if not col_name or col_name.startswith("#"):
                    continue
                live_cols.add(col_name)
                if len(row) > 1:
                    dt = str((row[1] if row else "") or "").strip().lower()
                    if dt:
                        resolved_types.setdefault(f"{catalog}.{schema}.{table}", {})[col_name] = dt
            if live_cols:
                resolved[f"{catalog}.{schema}.{table}"] = live_cols
        except Exception as ex:  # noqa: BLE001 - a metadata lookup failure leaves the table unresolved; the warning names it
            logger.warning(
                "resolve_spine_columns: failed DESCRIBE for %s.%s.%s: %s",
                catalog,
                schema,
                table,
                ex,
            )
    if column_types_out is not None:
        column_types_out.clear()
        column_types_out.update(resolved_types)
    return resolved


def _sql_string_literal(value: str) -> str:
    return "'" + str(value or "").replace("\\", "\\\\").replace("'", "''") + "'"


def _ensure_resolution_trace_entry(
    trace: Dict[str, Dict[str, Any]],
    norm_fqn: str,
) -> Dict[str, Any]:
    return trace.setdefault(
        norm_fqn,
        {
            "cache_hit": False,
            "cache_table_type": None,
            "information_schema_hit": False,
            "information_schema_table_type": None,
            "fallback_probe_hit": False,
            "fallback_probe_table_type": None,
            "fallback_probe_error": None,
            "final_table_type": None,
        },
    )


def _resolve_table_type_via_describe_extended(
    executor: Any,
    catalog: str,
    schema: str,
    table: str,
    *,
    on_progress: Optional[Callable[[str, str], None]] = None,
) -> str:
    """Fallback probe for a single table when information_schema.tables misses."""
    sql = f"DESCRIBE TABLE EXTENDED {quote_fqn(f'{catalog}.{schema}.{table}')}"

    def _poll(sid: str, state: str, elapsed: float) -> None:
        if on_progress:
            short = sid[:12] if sid else "?"
            on_progress(
                "catalog_table_type_probe",
                f"`{catalog}.{schema}.{table}` DESCRIBE TABLE EXTENDED: {state} ({elapsed:.0f}s) {short}…",
            )

    result = executor.execute(
        sql,
        wait_timeout="30s",
        row_limit=5000,
        on_poll=_poll if on_progress else None,
    )
    for row in result.get("result", {}).get("data_array", []):
        if len(row) < 2:
            continue
        key = str(row[0] or "").strip().lower()
        if key == "type":
            return normalize_source_object_table_type(row[1] or "")
    return ""


def resolve_spine_table_types(
    executor: Any,
    spine_tables: List[str],
    on_progress: Optional[Callable[[str, str], None]] = None,
    cached_table_types: Optional[Dict[str, str]] = None,
    resolution_trace_out: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, str]:
    """Resolve source-object table types for spine tables via cache + information_schema."""
    resolved: Dict[str, str] = {}
    resolution_trace: Dict[str, Dict[str, Any]] = resolution_trace_out if resolution_trace_out is not None else {}
    if cached_table_types:
        for fqn, table_type in cached_table_types.items():
            norm_fqn = normalize_source_object_fqn(fqn)
            norm_type = normalize_source_object_table_type(table_type)
            if norm_fqn and norm_type:
                resolved[norm_fqn] = norm_type
                trace_row = _ensure_resolution_trace_entry(resolution_trace, norm_fqn)
                trace_row["cache_hit"] = True
                trace_row["cache_table_type"] = norm_type
                trace_row["final_table_type"] = norm_type

    if not spine_tables or executor is None:
        return resolved

    missing_tables: List[Tuple[str, str, str]] = []
    for fqn in spine_tables:
        parts = normalize_source_object_fqn(fqn).split(".")
        if len(parts) != 3:
            continue
        triple = cast(Tuple[str, str, str], tuple(parts))
        norm_fqn = ".".join(triple)
        if norm_fqn not in resolved:
            missing_tables.append(triple)

    if not missing_tables:
        return resolved

    predicates = [
        (
            f"(table_catalog = {_sql_string_literal(catalog)} "
            f"AND table_schema = {_sql_string_literal(schema)} "
            f"AND table_name = {_sql_string_literal(table)})"
        )
        for catalog, schema, table in missing_tables
    ]
    sql = (
        "SELECT table_catalog, table_schema, table_name, table_type "
        "FROM system.information_schema.tables "
        f"WHERE {' OR '.join(predicates)}"
    )

    def _poll(sid: str, state: str, elapsed: float) -> None:
        if on_progress:
            short = sid[:12] if sid else "?"
            on_progress(
                "catalog_table_types",
                f"source-object metadata: {state} ({elapsed:.0f}s) {short}…",
            )

    try:
        result = executor.execute(
            sql,
            wait_timeout="30s",
            row_limit=10000,
            on_poll=_poll if on_progress else None,
        )
        for row in result.get("result", {}).get("data_array", []):
            if len(row) < 4:
                continue
            norm_fqn = ".".join(
                [
                    str(row[0] or "").strip().lower(),
                    str(row[1] or "").strip().lower(),
                    str(row[2] or "").strip().lower(),
                ]
            )
            table_type = normalize_source_object_table_type(row[3] or "")
            if norm_fqn and table_type:
                resolved[norm_fqn] = table_type
                trace_row = _ensure_resolution_trace_entry(resolution_trace, norm_fqn)
                trace_row["information_schema_hit"] = True
                trace_row["information_schema_table_type"] = table_type
                trace_row["final_table_type"] = table_type
    except Exception as ex:  # noqa: BLE001 - a metadata lookup failure leaves the table unresolved; the warning names it
        logger.warning("resolve_spine_table_types failed: %s", ex)

    unresolved_after_is = [triple for triple in missing_tables if ".".join(triple) not in resolved]
    for catalog, schema, table in unresolved_after_is:
        norm_fqn = f"{catalog}.{schema}.{table}"
        trace_row = _ensure_resolution_trace_entry(resolution_trace, norm_fqn)
        try:
            table_type = _resolve_table_type_via_describe_extended(
                executor,
                catalog,
                schema,
                table,
                on_progress=on_progress,
            )
            if table_type:
                resolved[norm_fqn] = table_type
                trace_row["fallback_probe_hit"] = True
                trace_row["fallback_probe_table_type"] = table_type
                trace_row["final_table_type"] = table_type
        except Exception as ex:  # noqa: BLE001 - a metadata lookup failure leaves the table unresolved; the warning names it
            trace_row["fallback_probe_error"] = str(ex)[:500]
            logger.warning(
                "resolve_spine_table_types fallback probe failed for %s: %s",
                norm_fqn,
                ex,
            )

    return resolved


def _tables_appearing_as_join_rhs(spine_joins: List[str], spine_tables_set: set) -> set:
    """Physical right-hand table FQNs from mined J:join features (catalog.schema.table)."""
    rhs: set = set()
    for j in spine_joins:
        m = _JOIN_PARSE_RE.match(j)
        if not m:
            continue
        right = m.group(2).strip()
        if right in spine_tables_set:
            rhs.add(right)
    return rhs


def _score_tables_by_fqn_tokens(
    spine_tables: List[str],
    spine_measures: List[str],
    spine_dimensions: List[str],
) -> Dict[str, int]:
    """Count measure/dimension tokens that start with table FQN + '.' (lineage-qualified)."""
    tokens = _collect_spine_column_tokens(spine_measures, spine_dimensions)

    scores: Dict[str, int] = {t: 0 for t in spine_tables}
    by_len = sorted(spine_tables, key=lambda x: len(x), reverse=True)

    for tok in tokens:
        tl = tok.replace("`", "").lower()
        if not tl or tl == "*":
            continue
        for table in by_len:
            prefix = table.replace("`", "").lower() + "."
            if tl.startswith(prefix):
                scores[table] += 1
                break

    return scores


def _collect_spine_column_tokens(
    spine_measures: List[str],
    spine_dimensions: List[str],
) -> List[str]:
    """Column tokens from mined measures/dimensions (same shape as FQN scoring).

    Derived measure tokens contribute their base columns (hash stripped, ``+`` split).
    """
    tokens: List[str] = []
    for m in spine_measures:
        if "," in m:
            rest = m.split(",", 1)[1]
            for c in rest.split(","):
                tokens.extend(measure_arg_leaves(c))
        else:
            tokens.append(m.strip())
    for d in spine_dimensions:
        if d.strip():
            tokens.append(d.strip())
    return tokens


def _norm_spine_table(t: str) -> str:
    return t.replace("`", "").strip().lower()


def _match_spine_table(candidate: str, spine_tables: List[str]) -> Optional[str]:
    if not candidate:
        return None
    c = _norm_spine_table(candidate)
    for st in spine_tables:
        if _norm_spine_table(st) == c:
            return st
    return None


def _table_from_leaf_fqn(leaf: str) -> str:
    """catalog.schema.table.column -> catalog.schema.table"""
    s = leaf.replace("`", "").replace('"', "").strip()
    if "." not in s:
        return ""
    parts = s.split(".")
    if len(parts) < 2:
        return ""
    return ".".join(parts[:-1])


def _alias_to_physical_fqn(ast: exp.Expr, alias: str) -> Optional[str]:
    """Map a table alias (e.g. u) to catalog.schema.table using the query AST."""
    a = alias.strip('"`').lower()
    if not a:
        return None
    for table in ast.find_all(exp.Table):
        ta = (table.alias or "").strip('"`').lower()
        if ta != a:
            continue
        parts: List[str] = []
        if table.catalog:
            parts.append(str(table.catalog))
        if table.db:
            parts.append(str(table.db))
        if table.name:
            parts.append(str(table.name))
        return ".".join(parts) if parts else None
    return None


def _non_physical_relation_aliases(ast: Optional[exp.Expr]) -> Set[str]:
    """Aliases that refer to CTEs or subqueries, not physical tables."""
    if ast is None:
        return set()
    aliases: Set[str] = set()
    for with_node in ast.find_all(exp.With):
        for cte in with_node.expressions:
            alias = str(cte.alias or "").strip().lower()
            if alias:
                aliases.add(alias)
    for subquery in ast.find_all(exp.Subquery):
        alias = str(subquery.alias or "").strip().lower()
        if alias:
            aliases.add(alias)
    return aliases


def _is_non_physical_qualified_expr(expr_text: str, ast: Optional[exp.Expr]) -> bool:
    """True when an expression references a transient subquery/CTE alias like tmp1.col."""
    aliases = _non_physical_relation_aliases(ast)
    if not aliases:
        return False
    for ref in _extract_column_refs(expr_text or ""):
        clean = ref.replace("`", "").replace('"', "").strip().lower()
        if clean.count(".") == 1 and clean.rsplit(".", 1)[0] in aliases:
            return True
    return False


def _column_to_spine_ref(
    col: exp.Column,
    ast: Optional[exp.Expr],
    spine_tables: List[str],
    catalog_columns: Optional[Dict[str, set]] = None,
) -> Optional[Tuple[str, str]]:
    tbl = str(col.table or "").strip()
    nm = str(col.name or "").strip()
    if not nm:
        return None

    if tbl:
        matched = _match_spine_table(tbl, spine_tables)
        if matched:
            return matched, nm
        if ast is not None and "." not in tbl:
            fq = _alias_to_physical_fqn(ast, tbl)
            matched = _match_spine_table(fq or "", spine_tables)
            if matched:
                return matched, nm

    if catalog_columns:
        owners = _candidate_catalog_owner_tables(nm, spine_tables, catalog_columns)
        if len(owners) == 1:
            return owners[0], nm
    return None


def _recover_join_edges_from_ast(
    ast: Optional[exp.Expr],
    spine_tables: List[str],
    catalog_columns: Optional[Dict[str, set]] = None,
) -> List[Tuple[str, str, str, str]]:
    """Recover physical equi-join edges from representative SQL."""
    if ast is None:
        return []

    edges: List[Tuple[str, str, str, str]] = []
    seen: Set[Tuple[Tuple[str, str], Tuple[str, str]]] = set()
    for eq in ast.find_all(exp.EQ):
        left = eq.this
        right = eq.expression
        if not isinstance(left, exp.Column) or not isinstance(right, exp.Column):
            continue
        left_ref = _column_to_spine_ref(left, ast, spine_tables, catalog_columns)
        right_ref = _column_to_spine_ref(right, ast, spine_tables, catalog_columns)
        if not left_ref or not right_ref:
            continue
        if left_ref[0] == right_ref[0]:
            continue
        key = cast(Tuple[Tuple[str, str], Tuple[str, str]], tuple(sorted((left_ref, right_ref))))
        if key in seen:
            continue
        seen.add(key)
        edges.append((left_ref[0], left_ref[1], right_ref[0], right_ref[1]))
    return edges


def _alias_for_table(table: str, used_aliases: Set[str]) -> str:
    # Aliases are emitted unquoted into the view's SQL: keep letters, digits and underscores only.
    base = re.sub(r"[^A-Za-z0-9_]", "_", table.rsplit(".", 1)[-1].strip()) or "joined"
    if not re.match(r"[A-Za-z_]", base):
        base = f"t_{base}"
    alias = base
    i = 2
    while alias in used_aliases or alias == "source":
        alias = f"{base}_{i}"
        i += 1
    used_aliases.add(alias)
    return alias


def _join_dicts_from_edges(
    primary_source: str,
    edges: List[Tuple[str, str, str, str]],
    join_kinds: Optional[Dict[frozenset, str]] = None,
) -> List[Dict[str, str]]:
    """Orient recovered join edges from the chosen primary source.

    *join_kinds* maps a table pair to the join type the mined SQL used (from the attributions), so the INNER
    check can run on recovered joins too.
    """
    if not edges:
        return []

    def _kind(left: str, right: str) -> Dict[str, str]:
        kind = (join_kinds or {}).get(frozenset((left, right)))
        return {"_join_kind": kind} if kind else {}

    joins: List[Dict[str, str]] = []
    joined_tables = {primary_source}
    aliases: Dict[str, str] = {primary_source: "source"}
    used_aliases: Set[str] = {"source"}
    remaining = list(edges)

    progress = True
    while remaining and progress:
        progress = False
        next_remaining: List[Tuple[str, str, str, str]] = []
        for left_table, left_col, right_table, right_col in remaining:
            if left_table in joined_tables and right_table not in joined_tables:
                right_alias = _alias_for_table(right_table, used_aliases)
                aliases[right_table] = right_alias
                joins.append(
                    {
                        "name": right_alias,
                        "source": right_table,
                        "on": f"{aliases[left_table]}.{left_col} = {right_alias}.{right_col}",
                        **_kind(left_table, right_table),
                    }
                )
                joined_tables.add(right_table)
                progress = True
            elif right_table in joined_tables and left_table not in joined_tables:
                left_alias = _alias_for_table(left_table, used_aliases)
                aliases[left_table] = left_alias
                joins.append(
                    {
                        "name": left_alias,
                        "source": left_table,
                        "on": f"{aliases[right_table]}.{right_col} = {left_alias}.{left_col}",
                        **_kind(left_table, right_table),
                    }
                )
                joined_tables.add(left_table)
                progress = True
            else:
                next_remaining.append((left_table, left_col, right_table, right_col))
        remaining = next_remaining

    return joins


_JOIN_ALIAS_REF_RE = re.compile(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\.")


def _join_uses_non_source_alias(join: Dict[str, str]) -> bool:
    """True when a join predicate depends on an earlier join alias instead of `source`.

    Metric-view YAML join predicates must be source-centric to compile reliably.
    A predicate like `store_sales.ss_sold_date_sk = date_dim.d_date_sk` is a
    chained join and should be avoided when another source candidate can anchor
    both joins directly from `source`.
    """
    on_expr = str(join.get("on") or "")
    join_alias = str(join.get("name") or "").strip().lower()
    qualifiers = {m.group(1).strip().lower() for m in _JOIN_ALIAS_REF_RE.finditer(on_expr)}
    allowed = {"source"}
    if join_alias:
        allowed.add(join_alias)
    return bool(qualifiers - allowed)


def _dedupe_join_dicts(joins: List[Dict[str, str]]) -> List[Dict[str, str]]:
    seen: Set[Tuple[str, str]] = set()
    out: List[Dict[str, str]] = []
    for join in joins:
        key = (str(join.get("source") or ""), str(join.get("on") or ""))
        if not key[0] or not key[1] or key in seen:
            continue
        seen.add(key)
        out.append(join)
    return out


def _tables_voted_by_resolved_column(
    rc: ResolvedColumn,
    spine_tables: List[str],
    ast: Optional[exp.Expr] = None,
) -> List[str]:
    """Map a lineage resolution to one or more spine table FQNs."""
    out: List[str] = []

    def _try_table_ref(table_ref: str) -> None:
        if not table_ref:
            return
        tr = table_ref.replace("`", "").replace('"', "").strip()
        m = _match_spine_table(tr, spine_tables)
        if m and m not in out:
            out.append(m)
        elif ast is not None and tr and "." not in tr:
            fq = _alias_to_physical_fqn(ast, tr)
            if fq:
                m2 = _match_spine_table(fq, spine_tables)
                if m2 and m2 not in out:
                    out.append(m2)

    if rc.source_table:
        _try_table_ref(rc.source_table)

    for leaf in rc.source_columns:
        tab = _table_from_leaf_fqn(leaf)
        _try_table_ref(tab)
        if ast is not None and "." in leaf.replace('"', "").replace("`", ""):
            alias_part = leaf.replace('"', "").replace("`", "").split(".")[0]
            _try_table_ref(alias_part)

    if not out and rc.fqn and "." in rc.fqn:
        tab = _table_from_leaf_fqn(rc.fqn)
        _try_table_ref(tab)

    return out


def _score_tables_by_lineage(
    lineage_graph: Optional[ColumnLineageGraph],
    spine_tables: List[str],
    spine_measures: List[str],
    spine_dimensions: List[str],
    ast: Optional[exp.Expr] = None,
) -> Dict[str, int]:
    """Vote by resolving spine column tokens to physical tables via lineage."""
    scores: Dict[str, int] = {t: 0 for t in spine_tables}
    if lineage_graph is None:
        return scores

    for tok in _collect_spine_column_tokens(spine_measures, spine_dimensions):
        tl = tok.replace("`", "").strip()
        if not tl or tl == "*":
            continue
        resolved = lineage_graph.resolve(tl)
        if not resolved:
            continue
        for t in _tables_voted_by_resolved_column(resolved[0], spine_tables, ast):
            scores[t] += 1

    return scores


def _merge_score_dicts(a: Dict[str, int], b: Dict[str, int]) -> Dict[str, int]:
    keys = set(a) | set(b)
    return {k: a.get(k, 0) + b.get(k, 0) for k in keys}


def _score_tables_by_catalog_columns(
    spine_tables: List[str],
    spine_measures: List[str],
    spine_dimensions: List[str],
    catalog_columns: Dict[str, set],
) -> Dict[str, int]:
    """Score each spine table by how many measure/dim column tokens it actually owns."""
    tokens = _collect_spine_column_tokens(spine_measures, spine_dimensions)
    bare_tokens = set()
    for tok in tokens:
        t = tok.replace("`", "").strip().lower()
        if t and t != "*":
            bare_tokens.add(t.split(".")[-1] if "." in t else t)

    scores: Dict[str, int] = {t: 0 for t in spine_tables}
    for table in spine_tables:
        cols = catalog_columns.get(_norm_spine_table(table), set())
        for bt in bare_tokens:
            if bt in cols:
                scores[table] += 1
    return scores


def _candidate_catalog_owner_tables(
    col_token: str,
    spine_tables: List[str],
    catalog_columns: Dict[str, set],
) -> List[str]:
    """Resolve a column token to matching spine tables using catalog metadata."""
    token = col_token.replace("`", "").replace('"', "").strip().lower()
    if not token or token in {"*", "1"}:
        return []

    bare = token.split(".")[-1]
    matches: List[str] = []
    if "." in token:
        prefix = token.rsplit(".", 1)[0]
        for table in spine_tables:
            norm_table = _norm_spine_table(table)
            short_table = norm_table.rsplit(".", 1)[-1]
            if prefix not in {norm_table, short_table}:
                continue
            if bare in (catalog_columns.get(norm_table) or set()):
                matches.append(table)
        if matches:
            return sorted(set(matches))

    for table in spine_tables:
        if bare in (catalog_columns.get(_norm_spine_table(table)) or set()):
            matches.append(table)
    return sorted(set(matches))


def _qualify_expr_for_reachable_tables(
    expr_text: str,
    *,
    primary_source: str,
    joins: List[Dict[str, str]],
    catalog_columns: Dict[str, set],
) -> str:
    """Qualify non-source column refs to the join alias that owns them.

    Metric-view YAML does not reliably resolve bare columns from joined tables.
    When a column belongs uniquely to a reachable joined table, rewrite it to
    `<join_alias>.<column>` while leaving source-owned columns bare.
    """
    if not expr_text or not catalog_columns:
        return expr_text

    # Joins nest (orders -> customer -> nation). A nested alias is reached through its parent path
    # (orders.customer.c_mktsegment), so every level records the path from the source.
    alias_path_by_table: Dict[str, List[str]] = {_norm_spine_table(primary_source): []}
    alias_path_by_name: Dict[str, List[str]] = {}
    pending: List[Tuple[Any, List[Any]]] = [(join, []) for join in (joins or [])]
    while pending:
        join, parent_path = pending.pop(0)
        if not isinstance(join, dict):
            continue
        source = str(join.get("source") or "").strip()
        alias = str(join.get("name") or "").strip()
        path = parent_path + [alias] if alias else parent_path
        if source and alias:
            alias_path_by_table[_norm_spine_table(source)] = path
            alias_path_by_name[alias.lower()] = path
        pending.extend((child, path) for child in (join.get("joins") or []))
    alias_by_table: Dict[str, str] = {
        table: (path[-1] if path else "source") for table, path in alias_path_by_table.items()
    }
    if not alias_by_table:
        return expr_text

    source_norm = _norm_spine_table(primary_source)
    short_to_table = {norm_table.rsplit(".", 1)[-1]: norm_table for norm_table in alias_by_table}
    alias_names = {alias.lower() for alias in alias_by_table.values()}
    reachable_tables = list(alias_by_table.keys())

    try:
        parsed = parse_one(expr_text, read=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return expr_text

    def _path_column(path: List[str], col: str) -> exp.Expr:
        """`parent.child.col` for a nested alias (Unity Catalog resolves nested joins by their path)."""
        return exp.Dot.build([exp.to_identifier(part) for part in path] + [exp.to_identifier(col)])

    def _rewrite(node: exp.Expr) -> exp.Expr:
        if not isinstance(node, exp.Column):
            return node

        col_name = str(node.name or "").replace("`", "").replace('"', "").strip()
        table_name = str(node.table or "").replace("`", "").replace('"', "").strip().lower()
        if not col_name:
            return node

        if table_name:
            if table_name in alias_names:
                nested = alias_path_by_name.get(table_name) or []
                # Drop any catalog and schema parts: the YAML names a join alias, never a physical table.
                return _path_column(nested, col_name) if len(nested) > 1 else exp.column(col_name, table=node.table)
            owner_norm = ""
            matched = _match_spine_table(table_name, reachable_tables)
            if matched:
                owner_norm = _norm_spine_table(matched)
            elif table_name in short_to_table:
                owner_norm = short_to_table[table_name]
            if not owner_norm:
                return node
        else:
            owners = _candidate_catalog_owner_tables(col_name, reachable_tables, catalog_columns)
            if len(owners) != 1:
                return node
            owner_norm = _norm_spine_table(owners[0])

        if owner_norm == source_norm:
            return exp.column(col_name)
        path = alias_path_by_table.get(owner_norm) or []
        if not path:
            return node
        if len(path) > 1:
            return _path_column(path, col_name)
        return exp.column(col_name, table=path[-1])

    try:
        return parsed.transform(_rewrite).sql(dialect=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return expr_text


def _qualify_doc_columns_for_joins(
    doc: Dict[str, Any],
    *,
    primary_source: str,
    catalog_columns: Optional[Dict[str, set]],
) -> Dict[str, Any]:
    """Rewrite doc exprs so joined-table columns are alias-qualified."""
    if not catalog_columns:
        return doc
    # Qualify against the same nested tree _doc_to_yaml renders (orders.customer.nation.n_name).
    joins = _nest_joins_for_yaml(doc.get("joins") or [])
    for section in ("dimensions", "measures"):
        items = doc.get(section) or []
        for item in items:
            if not isinstance(item, dict):
                continue
            expr_text = str(item.get("expr") or "").strip()
            if not expr_text:
                continue
            item["expr"] = _qualify_expr_for_reachable_tables(
                expr_text,
                primary_source=primary_source,
                joins=joins,
                catalog_columns=catalog_columns,
            )
    return doc


def _measure_source_tables_from_catalog(
    spine_measures: List[str],
    spine_tables: List[str],
    catalog_columns: Dict[str, set],
) -> List[str]:
    """Unique source tables owning measure columns when catalog metadata is decisive."""
    resolved: List[str] = []
    for measure in spine_measures:
        if "," not in measure:
            continue
        rest = measure.split(",", 1)[1]
        for arg in [part.strip() for part in rest.split(",") if part.strip()]:
            for leaf in measure_arg_leaves(arg):
                owners = _candidate_catalog_owner_tables(leaf, spine_tables, catalog_columns)
                if len(owners) != 1:
                    continue
                owner = owners[0]
                if owner not in resolved:
                    resolved.append(owner)
    return resolved


def _slugify(text: str) -> str:
    slug = text.lower()
    slug = re.sub(r"[^a-z0-9]+", "_", slug)
    slug = slug.strip("_")
    slug = re.sub(r"_+", "_", slug)
    return slug[:60] if slug else "unnamed"


def _safe_name(raw: str) -> str:
    """Make a safe snake_case YAML name from a mined feature token."""
    cleaned = raw.replace(".", "_").replace(",", "_")
    return _slugify(cleaned) or "col"


def _expression_ast_sql(node: Any) -> str:
    """SQL of a mined expression AST. A dimension's SQL alias wraps the expression; it is not part of the SQL."""
    if isinstance(node, exp.Alias):
        node = node.this
    return node.sql(dialect=DATABRICKS_SQL_DIALECT)


def _expression_dimension_name(token: str, node: Any) -> Optional[str]:
    """Default name of a keyed expression dimension: its SQL alias, else ``<column>_<unit>`` for a truncation.

    Returns None when neither applies, and the caller names the field from its SQL (readable and deterministic).
    """
    if isinstance(node, exp.Alias) and node.alias:
        return node.alias
    inner = node.this if isinstance(node, exp.Alias) else node
    if isinstance(inner, (exp.TimestampTrunc, exp.DateTrunc)):
        unit = inner.args.get("unit")
        unit_text = unit.name.lower() if isinstance(unit, (exp.Var, exp.Literal)) and unit.name else ""
        columns = token.split("#", 1)[0].replace("+", "_")
        if unit_text and columns:
            return f"{columns}_{unit_text}"
    return None


def _is_safe_lineage_sql_expr(s: str) -> bool:
    """Allow only simple identifiers / dotted columns for MV expr (no subqueries, calls)."""
    s = s.strip()
    if not s or len(s) > 512:
        return False
    low = s.lower()
    if "select" in low or " from " in low:
        return False
    if "(" in s or ")" in s:
        return False
    if '"' in s:
        # A double-quoted token parses as a string literal in Databricks SQL, never as a column.
        return False
    return True


def _is_bare_literal_expr(expr: str) -> bool:
    """True when *expr* parses to a lone literal (e.g. 'col' or 1), which is never a usable dimension."""
    try:
        tree = parse_one(expr, read=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return False
    return isinstance(tree, exp.Literal)


def _is_plain_column_text(expr: str) -> bool:
    """True when *expr* is a single (optionally qualified) column reference."""
    try:
        return isinstance(parse_one(expr, read=DATABRICKS_SQL_DIALECT), exp.Column)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return False


FILTER_COLUMN_COMMENT = "Filter column observed in mined queries"


def _where_filter_columns(predicates: Any) -> List[str]:
    """Column tokens of mined ``P:where(...)`` skeletons; the column precedes the operator."""
    out: List[str] = []
    for feat in predicates or []:
        text = str(feat or "").strip()
        if not text.startswith("P:where(") or not text.endswith(")"):
            continue
        inner = text[len("P:where(") : -1].strip()
        while inner.startswith("NOT(") and inner.endswith(")"):
            inner = inner[len("NOT(") : -1].strip()
        match = re.match(r"^`?([A-Za-z_][A-Za-z0-9_.]*)`?", inner)
        if match:
            out.append(match.group(1).rsplit(".", 1)[-1].lower())
    return out


def _outer_where_columns(query_ast: Optional[exp.Expr]) -> List[str]:
    """Column names in the outer query's WHERE clause (the example the view is generated from)."""
    node = query_ast.this if isinstance(query_ast, exp.With) else query_ast
    if not isinstance(node, exp.Select):
        return []
    where = node.args.get("where")
    if where is None:
        return []
    return [col.name.lower() for col in where.this.find_all(exp.Column) if col.name]


def _filter_columns_reachable(
    columns: List[str],
    tables: List[str],
    catalog_columns: Optional[Dict[str, set]],
) -> List[str]:
    """Filter columns that a candidate source and its joins own (all of them when no catalog is known)."""
    if not catalog_columns:
        return list(columns)
    names: Set[str] = set()
    for table in tables:
        names |= {str(c).lower() for c in (catalog_columns.get(table) or ())}
    return [c for c in columns if c in names]


def _dim_to_expr(
    dim: str,
    derived_expressions: Dict[str, str],
    lineage_graph: Optional[ColumnLineageGraph] = None,
    expression_asts: Optional[Dict[str, Any]] = None,
    ast: Optional[exp.Expr] = None,
) -> str:
    """Map a mined dimension token to a source-safe MV expr.

    When *expression_asts* contains a sqlglot AST node for *dim*, generate
    the SQL string directly from the AST (always syntactically valid).
    Falls back to the string-based derived_expressions or lineage lookup.
    """
    if expression_asts and dim in expression_asts:
        try:
            candidate = _expression_ast_sql(expression_asts[dim])
            if not _is_non_physical_qualified_expr(candidate, ast) and not _is_bare_literal_expr(candidate):
                return candidate
        except Exception:  # noqa: BLE001 - falls through to the string-based path
            pass  # fall through to string-based path
    if lineage_graph is not None:
        sx = lineage_graph.source_expression(dim)
        if (
            sx
            and _is_safe_lineage_sql_expr(sx)
            and not _is_non_physical_qualified_expr(sx, ast)
            and not _is_bare_literal_expr(sx)
        ):
            return sx.strip()
    if dim in derived_expressions:
        candidate = derived_expressions[dim]
        if not _is_non_physical_qualified_expr(candidate, ast) and not _is_bare_literal_expr(candidate):
            return candidate
    if "." in dim:
        tail = dim.rsplit(".", 1)[-1]
        return tail.strip().strip('"')
    return dim


def _col_arg_expr(
    col_token: str,
    derived_expressions: Dict[str, str],
    lineage_graph: Optional[ColumnLineageGraph] = None,
    expression_asts: Optional[Dict[str, Any]] = None,
    ast: Optional[exp.Expr] = None,
) -> str:
    """Single aggregation argument token -> SQL expr."""
    if expression_asts and col_token in expression_asts:
        try:
            candidate = _expression_ast_sql(expression_asts[col_token])
            if not _is_non_physical_qualified_expr(candidate, ast) and not _is_bare_literal_expr(candidate):
                return candidate
        except Exception:  # noqa: BLE001 - falls through to the string-based path
            pass
    if lineage_graph is not None:
        sx = lineage_graph.source_expression(col_token)
        if (
            sx
            and _is_safe_lineage_sql_expr(sx)
            and not _is_non_physical_qualified_expr(sx, ast)
            and not _is_bare_literal_expr(sx)
        ):
            return sx.strip()
    if col_token in derived_expressions:
        candidate = derived_expressions[col_token]
        if not _is_non_physical_qualified_expr(candidate, ast) and not _is_bare_literal_expr(candidate):
            return candidate
    return _dim_to_expr(col_token, derived_expressions, lineage_graph, expression_asts, ast)


def _measure_to_expr(
    measure: str,
    derived_expressions: Dict[str, str],
    lineage_graph: Optional[ColumnLineageGraph] = None,
    expression_asts: Optional[Dict[str, Any]] = None,
    ast: Optional[exp.Expr] = None,
) -> str:
    """Convert a mined measure string like 'SUM,u.usage_quantity' to a SQL expr."""
    parts = measure.split(",", 1)
    func = parts[0].strip()
    func_u = func.upper()
    if len(parts) == 1 or parts[1].strip() == "*":
        return emit_aggregate_star(func_u)
    cols_raw = parts[1].strip()
    col_parts = [c.strip() for c in cols_raw.split(",")]
    cleaned = [_col_arg_expr(c, derived_expressions, lineage_graph, expression_asts, ast) for c in col_parts]
    expr = emit_aggregate_with_args(func_u, cleaned)
    _reject_nested_aggregate(expr, measure)
    return expr


def _reject_nested_aggregate(expr: str, measure: str) -> None:
    """Safety net: an aggregate inside an aggregate is never valid in a metric view measure."""
    try:
        tree = parse_one(expr, read=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return  # unparseable SQL is validated later by the compile probe
    for agg in tree.find_all(exp.AggFunc):
        if any(inner is not agg for inner in agg.find_all(exp.AggFunc)):
            raise ValueError(f"nested aggregate in {measure!r} emitted as {expr!r}; dropping the measure")


def _parse_join_feature(join_feat: str) -> Optional[Dict[str, str]]:
    """Parse a mined J:join(...) feature into a structured join dict."""
    m = _JOIN_PARSE_RE.match(join_feat)
    if not m:
        return None
    kind, right_table, on_clause = m.groups()
    right_table = right_table.strip()
    on_clause = on_clause.strip()
    if "." not in right_table or not on_clause or on_clause == "?":
        return None
    alias = right_table.rsplit(".", 1)[-1]
    on_cols = [c.strip() for c in on_clause.split(",") if c.strip() and c.strip() != "?"]
    if not on_cols:
        return None
    # The miner lists ON columns without saying which table owns each one. Emitting
    # `source.<col> = <alias>.<col>` is only valid when every listed column is the same
    # key on both sides. With differing names (e.g. ON:c_custkey,o_custkey) the pairing and
    # the owning side are unknown, so the feature is declined; the join is then recovered
    # from the representative SQL (see _recover_join_edges_from_ast), which carries the
    # real table qualifiers.
    if len(set(on_cols)) > 1:
        return None
    on_expr_parts = []
    for col in on_cols:
        on_expr_parts.append(f"source.{col} = {alias}.{col}")
    on_joined = " AND ".join(on_expr_parts)
    return {
        "name": alias,
        "source": right_table,
        "on": on_joined,
        # Internal (underscore) key: the join kind decides the INNER warning, never the YAML.
        "_join_kind": (kind.strip().upper() or "INNER"),
    }


def _count_resolved_tokens(
    lineage_graph: Optional[ColumnLineageGraph],
    ast: Optional[exp.Expr],
    spine_measures: List[str],
    spine_dims: List[str],
    spine_tables: List[str],
) -> int:
    """Count how many spine column tokens resolve to a physical table via lineage."""
    if lineage_graph is None:
        return 0
    score = 0
    for tok in _collect_spine_column_tokens(spine_measures, spine_dims):
        tl = tok.replace("`", "").strip()
        if not tl or tl == "*":
            continue
        resolved = lineage_graph.resolve(tl)
        if resolved:
            voted = _tables_voted_by_resolved_column(resolved[0], spine_tables, ast)
            if voted:
                score += 1
    return score


def _ranked_primary_source_candidates(
    spine_tables: List[str],
    spine_measures: List[str],
    spine_dimensions: List[str],
    spine_joins: List[str],
    lineage_graph: Optional[ColumnLineageGraph] = None,
    ast: Optional[exp.Expr] = None,
    catalog_columns: Optional[Dict[str, set]] = None,
) -> List[str]:
    """Return all spine tables ranked by primary-source preference (best first).

    The first entry is the primary source. Callers retry with the later entries when binding fails.
    """
    if not spine_tables:
        return ["(unknown)"]
    if len(spine_tables) == 1:
        return list(spine_tables)

    st_set = {t.strip() for t in spine_tables if t}
    scores = _merge_score_dicts(
        _score_tables_by_fqn_tokens(spine_tables, spine_measures, spine_dimensions),
        _score_tables_by_lineage(lineage_graph, spine_tables, spine_measures, spine_dimensions, ast),
    )
    if catalog_columns:
        scores = _merge_score_dicts(
            scores,
            _score_tables_by_catalog_columns(
                spine_tables,
                spine_measures,
                spine_dimensions,
                catalog_columns,
            ),
        )

    join_rhs = _tables_appearing_as_join_rhs(spine_joins, st_set)

    def _sort_key(t: str):
        s = scores.get(t, 0)
        is_rhs = 1 if t in join_rhs else 0
        return (-s, is_rhs, t)

    return sorted(spine_tables, key=_sort_key)


# ---- Column binding validation ------------------------------------------------

_PURE_FUNCTION_RE = re.compile(
    r"^(COUNT|SUM|AVG|MIN|MAX|APPROX_COUNT_DISTINCT|COUNTIF)\s*\(\s*[*1]\s*\)$",
    re.IGNORECASE,
)

_STANDALONE_LITERAL_RE = re.compile(
    r"^(CURRENT_TIMESTAMP\(\)|CURRENT_DATE\(\)|NOW\(\)|\d+(\.\d+)?|'[^']*')$",
    re.IGNORECASE,
)
_AGG_HEAD_RE = re.compile(r"^\s*([A-Z_]+)\s*\(", re.IGNORECASE)
_NUMERIC_TYPE_PREFIXES = (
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

_IDENTIFIER_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_.]*")


def _extract_column_refs(expr_str: str) -> List[str]:
    """Extract plausible column references from a measure/dimension expression string.

    Strips SQL function names and keywords, returning only bare or dotted identifiers
    that look like column references.
    """
    _SQL_KEYWORDS = {
        "SELECT",
        "FROM",
        "WHERE",
        "AND",
        "OR",
        "NOT",
        "AS",
        "ON",
        "IN",
        "IS",
        "NULL",
        "TRUE",
        "FALSE",
        "CASE",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
        "OVER",
        "PARTITION",
        "BY",
        "ORDER",
        "ASC",
        "DESC",
        "ROWS",
        "RANGE",
        "BETWEEN",
        "UNBOUNDED",
        "PRECEDING",
        "FOLLOWING",
        "CURRENT",
        "ROW",
        "INTERVAL",
        "LIKE",
        "DISTINCT",
        "IF",
        "COALESCE",
        "CAST",
        "TRY_CAST",
    }
    _AGGREGATE_FUNCS = {
        "SUM",
        "COUNT",
        "COUNTIF",
        "AVG",
        "MIN",
        "MAX",
        "APPROX_COUNT_DISTINCT",
        "LAG",
        "LEAD",
        "FIRST_VALUE",
        "LAST_VALUE",
        "RANK",
        "DENSE_RANK",
        "ROW_NUMBER",
        "NTILE",
        "PERCENTILE",
        "STDDEV",
        "VARIANCE",
        "DATE_TRUNC",
        "DATE_ADD",
        "DATE_DIFF",
        "DATEDIFF",
        "DATEADD",
        "TIMESTAMP_TRUNC",
        "CONCAT",
        "UPPER",
        "LOWER",
        "TRIM",
        "SUBSTRING",
        "REPLACE",
        "LENGTH",
        "ABS",
        "ROUND",
        "CEIL",
        "FLOOR",
        "POWER",
        "ARRAY_AGG",
        "COLLECT_SET",
        "COLLECT_LIST",
        "GROUPING_ID",
        "GROUPING",
        "MEASURE",
    }
    skip = _SQL_KEYWORDS | _AGGREGATE_FUNCS

    refs = []
    # String literals are not references, and a name followed by "(" is a function call (NULLIF, GREATEST, ...).
    text = _STRING_LITERAL_RE.sub("''", expr_str or "")
    for match in _IDENTIFIER_RE.finditer(text):
        tok = match.group(0)
        if tok.upper() in skip:
            continue
        if tok.isdigit():
            continue
        if text[match.end() :].lstrip().startswith("("):
            continue
        refs.append(tok)
    return refs


_MEASURE_REF_RE = re.compile(r"MEASURE\(\s*(`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)\s*\)")
# A SQL string literal ('MONTH', 'big'). Its text is not a column reference.
_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'")


def _iter_join_tree(joins: Any) -> List[Dict[str, Any]]:
    """Every join in a (possibly nested) join list, parents before their children (pre-order)."""
    out: List[Dict[str, Any]] = []
    stack = list(reversed(joins or [])) if isinstance(joins, list) else []
    while stack:
        join = stack.pop()
        if not isinstance(join, dict):
            continue
        out.append(join)
        stack.extend(reversed(join.get("joins") or []))
    return out


def _validate_column_bindings(
    doc: Dict[str, Any],
    lineage_graph: Optional[ColumnLineageGraph],
    ast: Optional[exp.Expr],
    spine_tables: List[str],
    catalog_columns: Optional[Dict[str, set]] = None,
    catalog_column_types: Optional[Dict[str, Dict[str, str]]] = None,
    *,
    allow_unresolved_without_catalog: bool = True,
) -> Tuple[Dict[str, Any], List[str]]:
    """Remove measures/dims whose column refs can't bind to source+joins.

    When *catalog_columns* (``{fqn: {col, ...}}``) is provided, column existence
    is checked **authoritatively** against the catalog.  Without it, the check
    falls back to lineage heuristics (conservative - keeps unresolvable refs).

    Returns (cleaned_doc, list_of_removed_field_descriptions).
    """
    source = doc.get("source", "")
    join_tables = set()
    join_aliases = set()
    for j in _iter_join_tree(doc.get("joins")):
        if isinstance(j, dict):
            jt = j.get("source", "")
            if jt:
                join_tables.add(_norm_spine_table(jt))
            ja = j.get("name", "")
            if ja:
                join_aliases.add(ja.lower())

    reachable_tables = {_norm_spine_table(source)} | join_tables

    # Build flat set of all columns across reachable tables (when catalog available)
    has_catalog = bool(catalog_columns)
    reachable_columns: set = set()
    if has_catalog:
        for rt in reachable_tables:
            cols = cast(Dict[str, Set[Any]], catalog_columns).get(rt, set())
            reachable_columns.update(cols)

    def _col_binds(col_ref: str) -> bool:
        """Check if a column reference can plausibly bind to the source graph."""
        cr = col_ref.replace("`", "").replace('"', "").strip().lower()
        if not cr or cr == "*" or cr.isdigit():
            return True

        # Dotted refs: check alias.column or table.column
        bare = cr.split(".")[-1] if "." in cr else cr
        if "." in cr:
            prefix = cr.rsplit(".", 1)[0]
            if prefix in join_aliases:
                if has_catalog:
                    return bare in reachable_columns
                return True
            for rt in reachable_tables:
                if rt.endswith("." + prefix) or rt == prefix:
                    if has_catalog:
                        return bare in reachable_columns
                    return True
            short_tables = {rt.rsplit(".", 1)[-1] for rt in reachable_tables}
            if prefix in short_tables:
                if has_catalog:
                    return bare in reachable_columns
                return True

        # Catalog check (authoritative): is the bare column name on any reachable table?
        if has_catalog:
            return bare in reachable_columns

        # Lineage check (heuristic fallback when no catalog)
        if lineage_graph is not None:
            resolved = lineage_graph.resolve(col_ref)
            if resolved:
                voted = _tables_voted_by_resolved_column(resolved[0], spine_tables, ast)
                for v in voted:
                    if _norm_spine_table(v) in reachable_tables:
                        return True
                # Lineage resolved it but to a table NOT in reachable set
                if voted:
                    return False

        # No catalog, lineage can't resolve - optionally fail fast in strict provenance mode.
        return allow_unresolved_without_catalog

    def _types_for_ref(col_ref: str) -> List[str]:
        if not catalog_column_types:
            return []
        cr = col_ref.replace("`", "").replace('"', "").strip().lower()
        if not cr or cr in {"*", "1"}:
            return []
        bare = cr.split(".")[-1]
        out: List[str] = []
        if cr.count(".") >= 2:
            table_ref = ".".join(cr.split(".")[:-1])
            dt = (catalog_column_types.get(table_ref) or {}).get(bare)
            if dt:
                out.append(dt)
            return out
        for rt in reachable_tables:
            dt = (catalog_column_types.get(rt) or {}).get(bare)
            if dt:
                out.append(dt)
        return out

    def _all_refs_bind(expr: str) -> bool:
        refs = _extract_column_refs(_STRING_LITERAL_RE.sub("NULL", _MEASURE_REF_RE.sub("1", expr)))
        if not refs:
            return True
        return all(_col_binds(r) for r in refs)

    def _measure_types_ok(expr: str) -> bool:
        if not catalog_column_types:
            return True
        m = _AGG_HEAD_RE.match(expr or "")
        if not m:
            return True
        func_u = m.group(1).upper()
        if func_u not in {"SUM", "AVG"}:
            return True
        refs = _extract_column_refs(expr)
        if not refs:
            return True
        for ref in refs:
            dtypes = _types_for_ref(ref)
            if dtypes and not any(str(dt).lower().startswith(_NUMERIC_TYPE_PREFIXES) for dt in dtypes):
                return False
        return True

    removed: List[str] = []

    clean_dims = []
    for d in doc.get("dimensions", []):
        expr = d.get("expr", "")
        if _STANDALONE_LITERAL_RE.match(expr.strip()):
            clean_dims.append(d)
            continue
        if not _all_refs_bind(expr):
            removed.append(f"dim:{d.get('name', '?')}={expr}")
            logger.info("Removed unbound dimension %s (expr=%s)", d.get("name"), expr)
        else:
            clean_dims.append(d)

    clean_measures = []
    for m in doc.get("measures", []):
        expr = m.get("expr", "")
        if _PURE_FUNCTION_RE.match(expr.strip()):
            clean_measures.append(m)
            continue
        if _STANDALONE_LITERAL_RE.match(expr.strip()):
            clean_measures.append(m)
            continue
        if (not _all_refs_bind(expr)) or (not _measure_types_ok(expr)):
            removed.append(f"measure:{m.get('name', '?')}={expr}")
            logger.info("Removed unbound measure %s (expr=%s)", m.get("name"), expr)
        else:
            clean_measures.append(m)

    # A composed measure stays only while every component it references is still a measure.
    names_kept = {str(m.get("name") or "").lower() for m in clean_measures}
    final_measures = []
    for m in clean_measures:
        expr = m.get("expr", "")
        if m.get("_composed") and any(
            ref.strip("`").lower() not in names_kept for ref in _MEASURE_REF_RE.findall(expr)
        ):
            removed.append(f"measure:{m.get('name', '?')}={expr} (component removed)")
            logger.info("Removed composed measure %s: a component was removed", m.get("name"))
            continue
        final_measures.append(m)
    clean_measures = final_measures

    doc["dimensions"] = clean_dims
    doc["measures"] = clean_measures
    return doc, removed


def _build_skeleton(
    primary_source: str,
    spine_joins: List[str],
    spine_dims: List[str],
    spine_measures: List[str],
    derived_expressions: Dict[str, str],
    comment: str,
    lineage_graph: Optional[ColumnLineageGraph] = None,
    expression_asts: Optional[Dict[str, Any]] = None,
    ast: Optional[exp.Expr] = None,
    extra_joins: Optional[List[Dict[str, str]]] = None,
    composed_expressions: Optional[Dict[str, Dict[str, Any]]] = None,
    filter_columns: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Build a deterministic YAML skeleton dict. No LLM involved.

    When *expression_asts* is provided, dimension/measure expressions are
    generated directly from sqlglot AST nodes (always syntactically valid),
    with fallback to string-based derived_expressions. Composed (ratio) measures are emitted
    after all atomic measures, as MEASURE() references to their component names.
    """
    doc: Dict[str, Any] = {
        "version": 1.1,
        "comment": comment or "Auto-generated metric view",
        "source": primary_source,
    }

    # Joins recovered from the SQL AST (extra_joins) carry real table qualifiers and win:
    # a mined feature for an already-joined table (or for the primary source itself) would
    # add a second, possibly wrong, join to the same table.
    joins = list(extra_joins or [])
    covered_tables = {str(j.get("source") or "") for j in joins} | {primary_source}
    for j in spine_joins:
        parsed = _parse_join_feature(j)
        if parsed and str(parsed.get("source") or "") not in covered_tables:
            joins.append(parsed)
            covered_tables.add(str(parsed.get("source") or ""))
    joins = _dedupe_join_dicts(joins)
    if joins:
        doc["joins"] = joins

    # Metric view names must be unique across fields and measures, ignoring case.
    used_names: Set[str] = set()

    def _claim_name(base_name: str) -> str:
        name = base_name
        suffix = 2
        while name.lower() in used_names:
            name = f"{base_name}_{suffix}"
            suffix += 1
        used_names.add(name.lower())
        return name

    dimensions: List[Dict[str, Any]] = []
    for d in spine_dims:
        keyed_node = (expression_asts or {}).get(d) if is_keyed_expression_token(d) else None
        if is_keyed_expression_token(d) and keyed_node is None:
            # No example SQL carries this expression, so there is no SQL to emit. The field stays out of the view.
            logger.warning("GROUP BY expression dimension %s has no example SQL; it is not emitted", d)
            continue
        clean_expr = _dim_to_expr(d, derived_expressions, lineage_graph, expression_asts, ast)
        if _is_bare_literal_expr(clean_expr):
            raise BindingDropGenerationError(
                {
                    "failure_code": "DIMENSION_IS_LITERAL",
                    "severity": "error",
                    "user_summary": "a dimension resolved to a string or numeric literal instead of a column",
                    "hints": ["Re-run discovery so the dimension is mined from its source column."],
                    "technical": {"dimension_token": d},
                }
            )
        default_name = _expression_dimension_name(d, keyed_node) if keyed_node is not None else None
        name = _claim_name(_safe_name(default_name or clean_expr))
        # _token links the entry to its mined token for the field map; stripped from the YAML.
        dimensions.append({"name": name, "expr": clean_expr, "_token": d})
    # Plain WHERE columns become dimensions too, so the rewriter can map a filter onto the view.
    seen_dim_tokens = {str(d).lower() for d in spine_dims}
    for col in filter_columns or []:
        if col in seen_dim_tokens:
            continue
        seen_dim_tokens.add(col)
        filter_expr = _dim_to_expr(col, derived_expressions, lineage_graph, expression_asts, ast)
        if not _is_plain_column_text(filter_expr):
            continue
        dimensions.append(
            {
                "name": _claim_name(_safe_name(col)),
                "expr": filter_expr,
                "comment": FILTER_COLUMN_COMMENT,
                "_token": col,
                "_filter_column": True,
            }
        )
    doc["dimensions"] = dimensions

    measures = []
    composed_measures: List[str] = []
    for m in spine_measures:
        if composed_token_from_measure(m) is not None:
            composed_measures.append(m)
            continue
        try:
            expr = _measure_to_expr(m, derived_expressions, lineage_graph, expression_asts, ast)
        except ValueError as ex:
            logger.warning("Skipping invalid mined measure %s: %s", m, ex)
            continue
        name = _claim_name(_safe_name(strip_measure_hash(m)))
        measures.append({"name": name, "expr": expr, "_token": m})
    doc["measures"] = measures
    component_names = {_composed_key(item["_token"]): item["name"] for item in measures}
    for m in composed_measures:
        item = _composed_measure_item(m, composed_expressions or {}, component_names, _claim_name)
        if item is not None:
            measures.append(item)
    doc["measures"] = measures
    validate_emitted_measure_exprs([x["expr"] for x in measures])

    # No materialization here: the planner (src/materialization_planner.py) decides grains and
    # schedule once the field map exists, and the route attaches the block via
    # apply_materialization_block.
    return doc


def _composed_key(text: str) -> str:
    """Comparable form of a measure key: no quoting, no whitespace."""
    return re.sub(r"[\s`\"]", "", str(text or ""))


def _composed_measure_item(
    measure: str,
    composed_expressions: Dict[str, Dict[str, Any]],
    component_names: Dict[str, str],
    claim_name: Callable[[str], str],
) -> Optional[Dict[str, Any]]:
    """YAML measure for a composed token: the original formula with MEASURE(component) refs.

    Returns None (with a warning) when the formula is not in any example SQL or a component
    measure was not emitted. The formula is kept as written; no NULLIF is added.
    """
    token = composed_token_from_measure(measure)
    entry = composed_expressions.get(token) if token else None
    if not entry:
        logger.warning("Skipping composed measure %s: formula not found in example SQL", token)
        return None
    formula = str(entry.get("formula") or "")
    try:
        tree = parse_one(formula, read=DATABRICKS_SQL_DIALECT)
    except Exception as ex:  # noqa: BLE001 - reported as a skipped measure
        logger.warning("Skipping composed measure %s: formula does not parse (%s)", token, ex)
        return None
    aggregates = {_composed_key(k): v for k, v in (entry.get("aggregates") or {}).items()}
    replacements = []
    for agg in top_level_aggregates(tree):
        component = aggregates.get(_composed_key(agg.sql(dialect=DATABRICKS_SQL_DIALECT)))
        name = component_names.get(_composed_key(component)) if component else None
        if not name:
            logger.warning("Skipping composed measure %s: component %s was not emitted", token, component)
            return None
        replacements.append((agg, name))
    for agg, name in replacements:
        agg.replace(exp.Anonymous(this="MEASURE", expressions=[exp.to_identifier(name)]))
    alias = str(entry.get("alias") or "").strip()
    base = alias or _safe_name(formula)
    return {
        "name": claim_name(_safe_name(base)),
        "expr": tree.sql(dialect=DATABRICKS_SQL_DIALECT),
        "_token": token,
        "_composed": True,
        "_ratio": bool(entry.get("ratio")),
    }


def _probe_text_ok(text: str) -> bool:
    """True when ``text`` parses as one scalar SQL expression (no statement, block or subquery)."""
    from .ddl_guard import DDLRejected, check_expression

    try:
        check_expression(text)
    except DDLRejected:
        return False
    return True


def _probe_table_ok(name: str) -> bool:
    """True when ``name`` is a dotted table name made only of plain identifier parts (one to three)."""
    from .ddl_guard import DDLRejected, split_identifier

    try:
        parts = split_identifier(name)
    except DDLRejected:
        return False
    return 1 <= len(parts) <= 3


def _flatten_join_paths_for_probe(expr: str, join_names: Set[str]) -> str:
    """Rewrite nested join paths to the alias of the last join, for the flat probe FROM clause.

    In the metric view YAML a column of a nested join is written as a path of join names
    (``orders.customer.c_mktsegment``). The probe lists every join flat with its own alias, so the
    same column is ``customer.c_mktsegment`` there. A reference whose qualifiers are not all join names
    is left unchanged.
    """
    lowered = {str(n).lower() for n in join_names if n}
    if not lowered:
        return expr
    try:
        tree = parse_one(expr, read=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return expr

    def _dotted_parts(node: exp.Expr) -> Optional[List[str]]:
        if isinstance(node, exp.Column):
            return [p.name for p in node.parts]
        if isinstance(node, exp.Dot):
            left = _dotted_parts(node.this)
            if left is None or not isinstance(node.expression, exp.Identifier):
                return None
            return left + [node.expression.name]
        return None

    def _rewrite(node: exp.Expr) -> exp.Expr:
        if not isinstance(node, (exp.Column, exp.Dot)) or isinstance(node.parent, exp.Dot):
            return node
        parts = _dotted_parts(node)
        if not parts or len(parts) < 3:
            return node
        qualifiers = parts[:-1]
        if not all(q.lower() in lowered for q in qualifiers):
            return node
        return exp.column(parts[-1], table=qualifiers[-1])

    try:
        return tree.transform(_rewrite).sql(dialect=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return expr


def build_compile_probe_sql(doc: Dict[str, Any]) -> Optional[str]:
    """Single warehouse statement to validate all dimension/measure exprs compile.

    Every join ``on``, source, and expression is checked as one scalar expression or a three-part name
    before it is written into the statement. Anything that fails returns None: no probe, and the DDL
    checks still refuse the view before it runs.
    """
    primary = doc.get("source")
    if not primary or not isinstance(primary, str) or "(" in primary or not _probe_table_ok(primary):
        return None
    joins = doc.get("joins") or []
    parts = [f"FROM {primary} AS source"]
    if isinstance(joins, list):
        from .ddl_guard import is_simple_identifier

        for j in _iter_join_tree(joins):
            # A join alias that is not a plain identifier never reaches the probe SQL.
            if isinstance(j, dict) and j.get("source") and j.get("on") and is_simple_identifier(j.get("name")):
                if not (_probe_table_ok(str(j["source"])) and _probe_text_ok(str(j["on"]))):
                    return None
                parts.append(f"LEFT JOIN {j['source']} AS {j['name']} ON {j['on']}")
    from_clause = " ".join(parts)
    join_names = {str(j.get("name")) for j in _iter_join_tree(joins) if isinstance(j, dict) and j.get("name")}
    dim_exprs: List[str] = []
    for d in doc.get("dimensions", []) or []:
        e = d.get("expr")
        if e and isinstance(e, str):
            if not _probe_text_ok(e) or _is_bare_literal_expr(e):
                return None
            dim_exprs.append(_flatten_join_paths_for_probe(e, join_names))
    measure_by_name = {
        str(m.get("name")): str(m.get("expr"))
        for m in doc.get("measures", []) or []
        if m.get("name") and isinstance(m.get("expr"), str) and "MEASURE(" not in m.get("expr")
    }

    def _inline_measure_refs(expr: str) -> str:
        """A plain SELECT cannot call MEASURE(): inline each referenced component expression."""

        def _sub(match: "re.Match[str]") -> str:
            name = match.group(1).strip("`")
            return f"({measure_by_name[name]})" if name in measure_by_name else match.group(0)

        return _MEASURE_REF_RE.sub(_sub, expr)

    measure_exprs: List[str] = []
    for m in doc.get("measures", []) or []:
        e = m.get("expr")
        if e and isinstance(e, str):
            inlined = _inline_measure_refs(e)
            if not _probe_text_ok(inlined):
                return None
            measure_exprs.append(_flatten_join_paths_for_probe(inlined, join_names))
    exprs = dim_exprs + measure_exprs
    if not exprs:
        return None
    projs = ", ".join(f"({e}) AS _c{i}" for i, e in enumerate(exprs))
    group_by = ""
    if dim_exprs and measure_exprs:
        group_by = " GROUP BY " + ", ".join(str(i) for i in range(1, len(dim_exprs) + 1))
    # The marker keeps this probe out of workload mining (discovery_filters.APP_PROBE_COMMENT).
    return f"{APP_PROBE_COMMENT} SELECT 1 FROM (SELECT {projs} {from_clause}{group_by}) AS _t WHERE 1=0"


LLM_LABEL_PROMPT = """You are labeling a Databricks UC Metric View.
The YAML structure and all expressions are already correct and validated.
Your ONLY job:
1. Provide human-friendly display_name for each dimension and measure (use the "name" field to match rows).
2. Provide a one-sentence "comment" for the metric view and for each dimension and measure.
3. Provide up to 5 "synonyms" for each dimension and measure: alternative business names a user
   might type when asking a question (Genie imports them). No duplicates, no technical column names.
4. Suggest a short snake_case "metric_view_name" for the view.

Return JSON with keys: "metric_view_name", "comment", "dimensions", "measures".
Each item in "dimensions" must have "name" (unchanged from input), "display_name", "comment", "synonyms".
Each item in "measures" must have "name" (unchanged), "display_name", "comment", "synonyms".
A measure whose expr divides two measures (MEASURE(a) / MEASURE(b)) is a ratio: it may also have
"format": {"type": "percentage"} when it reads as a rate. Omit "format" for every other measure.
Do NOT include "expr" fields. Do NOT change expressions."""

# Agent metadata limits (YAML specification 1.1): display_name and each synonym up to 255
# characters, at most 10 synonyms per field or measure.
_LABEL_MAX_CHARS = 255
_MAX_SYNONYMS = 10


def _clean_label(value: Any) -> Optional[str]:
    text = " ".join(str(value or "").split())
    return text[:_LABEL_MAX_CHARS] if text else None


def _clean_synonyms(values: Any, name: str) -> List[str]:
    if not isinstance(values, list):
        return []
    out: List[str] = []
    seen = {str(name or "").lower()}
    for value in values:
        text = _clean_label(value)
        if text and text.lower() not in seen:
            seen.add(text.lower())
            out.append(text)
        if len(out) >= _MAX_SYNONYMS:
            break
    return out


_FORMAT_TYPES = frozenset({"number", "currency", "percentage", "byte", "date", "date_time"})


def _clean_format(value: Any) -> Optional[Dict[str, str]]:
    """Spec ``format`` object (type, plus currency_code for currency), or None when invalid."""
    if not isinstance(value, dict):
        return None
    ftype = str(value.get("type") or "").strip().lower()
    if ftype not in _FORMAT_TYPES:
        return None
    if ftype == "currency":
        code = str(value.get("currency_code") or "").strip().upper()
        return {"type": ftype, "currency_code": code} if re.fullmatch(r"[A-Z]{3}", code) else None
    return {"type": ftype}


def _label_literals(skeleton: Dict[str, Any]) -> Set[str]:
    """Literal values in the view's own expressions: fields, measures, join conditions and the filter."""
    texts: List[str] = []
    for section in ("dimensions", "measures"):
        texts += [str(item.get("expr") or "") for item in skeleton.get(section) or [] if isinstance(item, dict)]
    texts.append(str(skeleton.get("filter") or ""))
    texts += [str(join.get("on") or "") for join in _iter_join_tree(skeleton.get("joins"))]
    tokens: Set[str] = set()
    for text in texts:
        tokens |= literal_tokens(text)
    return tokens


def _label_text(value: Any, literals: Set[str]) -> Optional[str]:
    """A cleaned label, or None when it is empty or repeats a literal from the view's expressions."""
    text = _clean_label(value)
    if text is None or contains_literal(text, literals):
        return None
    return text


def _llm_metric_name(value: Any, literals: Set[str]) -> Optional[str]:
    """The model's view name when it is a plain identifier that repeats no literal, else None."""
    from .ddl_guard import is_simple_identifier

    name = str(value or "").strip()
    if not is_simple_identifier(name) or contains_literal(name, literals):
        return None
    return name


def _merge_llm_labels(skeleton: Dict[str, Any], llm_result: Dict[str, Any]) -> Dict[str, Any]:
    """Merge LLM-provided labels only - never expr. A label that repeats a literal from the view's
    expressions is dropped, so the model cannot carry a customer value into a name or a comment."""
    literals = _label_literals(skeleton)
    comment = _label_text(llm_result.get("comment"), literals)
    if comment:
        skeleton["comment"] = comment

    for section in ("dimensions", "measures"):
        items = skeleton.get(section, [])
        llm_items = llm_result.get(section, [])
        if not isinstance(llm_items, list) or len(llm_items) != len(items):
            continue
        for item, labels in zip(items, llm_items):
            if not isinstance(labels, dict):
                continue
            display_name = _label_text(labels.get("display_name"), literals)
            if display_name:
                item["display_name"] = display_name
            comment = _label_text(labels.get("comment"), literals)
            if comment and not item.get("_filter_column"):
                item["comment"] = comment
            synonyms = [
                s
                for s in _clean_synonyms(labels.get("synonyms"), item.get("name"))
                if not contains_literal(s, literals)
            ]
            if synonyms:
                item["synonyms"] = synonyms
            # Format only on composed ratio measures (e.g. a fill rate shown as a percentage).
            if section == "measures" and item.get("_composed") and item.get("_ratio"):
                fmt = _clean_format(labels.get("format"))
                if fmt:
                    item["format"] = fmt

    return skeleton


# Expressions whose result depends on who runs the query cannot be materialized.
_INVOKER_DEPENDENT_RE = re.compile(
    r"\b(current_user|session_user|user|is_member|is_account_group_member|current_groups)\s*\(",
    re.IGNORECASE,
)


def materialization_blocked_reason(doc: Dict[str, Any]) -> Optional[str]:
    """Why a metric view definition cannot carry a materialization block, or None."""
    if doc.get("parameters"):
        return "the metric view defines parameters, which cannot be materialized"
    texts = [str(doc.get("filter") or ""), str(doc.get("source") or "")]
    for section in ("dimensions", "fields", "measures"):
        texts.extend(str(item.get("expr") or "") for item in doc.get(section) or [] if isinstance(item, dict))
    stack = list(doc.get("joins") or [])
    while stack:
        join = stack.pop()
        if isinstance(join, dict):
            texts.append(str(join.get("on") or ""))
            stack.extend(join.get("joins") or [])
    for text in texts:
        match = _INVOKER_DEPENDENT_RE.search(text)
        if match:
            return f"invoker-dependent expression {match.group(1)}() cannot be materialized"
    return None


def _drop_unallowed_function_members(doc: Dict[str, Any]) -> None:
    """Drop fields and measures that call a UDF or a function outside the Databricks built-in allowlist.

    Reason code UDF_OR_UNSUPPORTED_FUNCTION_NOT_ALLOWED. A measure composed through MEASURE() from a
    dropped measure is dropped too, and a materialization block is removed when anything was dropped
    (the view is then read directly). Filter and join conditions are not rewritten here: the DDL guard
    refuses them when the view is validated or created.
    """
    from sqlglot import parse_one

    from .ddl_guard import _measure_references, function_violations

    dropped: set = set()
    for section in ("dimensions", "fields", "measures"):
        if not isinstance(doc.get(section), list):
            continue
        kept = []
        for item in doc[section]:
            expr = item.get("expr") if isinstance(item, dict) else None
            bad: list = []
            if isinstance(expr, str) and expr.strip():
                try:
                    bad = function_violations(parse_one(expr, read="databricks"))
                except Exception:  # noqa: BLE001 - unparseable text is left for the DDL guard to refuse
                    bad = []
            if bad:
                name = str(item.get("name") or "")
                dropped.add(name)
                logger.warning("Dropped %s %s: %s (UDF_OR_UNSUPPORTED_FUNCTION_NOT_ALLOWED)", section, name, bad[0])
                continue
            kept.append(item)
        doc[section] = kept
    changed = bool(dropped)
    while changed:
        changed = False
        kept_measures = []
        for item in doc.get("measures") or []:
            refs = set(_measure_references(item.get("expr"))) if isinstance(item, dict) else set()
            if refs & dropped:
                dropped.add(str(item.get("name") or ""))
                logger.warning(
                    "Dropped measure %s: it composes a dropped measure (UDF_OR_UNSUPPORTED_FUNCTION_NOT_ALLOWED)",
                    item.get("name"),
                )
                changed = True
                continue
            kept_measures.append(item)
        if changed:
            doc["measures"] = kept_measures
    if dropped:
        doc.pop("materialization", None)


def _validate_yaml_doc(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Post-merge validation: ensure the YAML doc is structurally sound."""
    if "version" not in doc:
        doc["version"] = 1.1
    _drop_unallowed_function_members(doc)

    if not doc.get("source"):
        logger.warning("YAML doc missing source field")

    mat = doc.get("materialization")
    if isinstance(mat, dict):
        if not mat.get("materialized_views"):
            # A block without views refreshes nothing useful; drop it rather than invent a view.
            doc.pop("materialization", None)
        elif "mode" not in mat:
            mat["mode"] = "relaxed"

    for dim in doc.get("dimensions", []):
        expr = dim.get("expr", "")
        if "MEASURE(" in expr:
            dim["expr"] = re.sub(r"MEASURE\([^)]+\)", "1", expr)
            logger.warning("Stripped MEASURE() from dimension expr: %s", dim.get("name"))

    for meas in doc.get("measures", []):
        expr = meas.get("expr", "")
        m_refs = re.findall(r"MEASURE\(([^)]+)\)", expr)
        for ref in m_refs:
            if " " in ref and not ref.startswith("`"):
                expr = expr.replace(f"MEASURE({ref})", f"MEASURE(`{ref}`)")
        meas["expr"] = expr

    joins = doc.get("joins", [])
    if isinstance(joins, list):
        safe_joins = []
        for j in joins:
            if isinstance(j, dict) and j.get("source") and "." in str(j.get("source", "")):
                if "on" not in j and "'on'" in j:
                    j["on"] = j.pop("'on'")
                safe_joins.append(j)
        doc["joins"] = safe_joins if safe_joins else None
        if not safe_joins and "joins" in doc:
            del doc["joins"]

    return doc


ONE_TO_MANY_CARDINALITY = "one_to_many"

_ON_QUALIFIER_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\.[A-Za-z_]")


def _nest_joins_for_yaml(joins: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Nest snowflake hops under the join they hang off.

    Metric view joins cannot reference another join's alias from a sibling entry: in a flat
    list `nation ON customer.c_nationkey = nation.n_nationkey` fails with UNRESOLVED_COLUMN.
    A join whose ON references an earlier join alias becomes a nested `joins:` child of
    that join; joins that reference only `source` stay top-level.
    """
    top: List[Dict[str, Any]] = []
    alias_to_node: Dict[str, Dict[str, Any]] = {}
    for join in joins or []:
        node = {k: v for k, v in join.items() if k != "joins" and not str(k).startswith("_")}
        own = str(node.get("name") or "").lower()
        quals = {m.group(1).lower() for m in _ON_QUALIFIER_RE.finditer(str(node.get("on") or ""))}
        parent_alias = next((a for a in alias_to_node if a in quals and a != own), None)
        if parent_alias is None:
            top.append(node)
        else:
            alias_to_node[parent_alias].setdefault("joins", []).append(node)
        if own:
            alias_to_node[own] = node
    return top


def _prompt_items(items: Any) -> Any:
    """Dimension or measure entries for the label prompt: no internal keys, and every expr literal-masked."""
    out = []
    for item in _strip_internal_keys(items) or []:
        if isinstance(item, dict):
            item = dict(item)
            if isinstance(item.get("expr"), str) and item["expr"]:
                item["expr"] = mask_sql(item["expr"])
        out.append(item)
    return out


def _strip_internal_keys(items: Any) -> Any:
    """Drop ``_``-prefixed bookkeeping keys (e.g. ``_token``) from dimension/measure entries."""
    if not isinstance(items, list):
        return items
    return [
        {k: v for k, v in item.items() if not str(k).startswith("_")} if isinstance(item, dict) else item
        for item in items
    ]


def _flatten_joins(joins: Any) -> List[Dict[str, Any]]:
    """A nested join list as a flat one (parents first), so it can be nested again from the ON clauses."""
    flat: List[Dict[str, Any]] = []
    for join in joins or []:
        if not isinstance(join, dict):
            continue
        flat.append({k: v for k, v in join.items() if k != "joins"})
        flat.extend(_flatten_joins(join.get("joins")))
    return flat


def _doc_to_yaml(doc: Dict[str, Any]) -> str:
    cleaned = {k: v for k, v in doc.items() if v is not None and not str(k).startswith("_")}
    for section in ("dimensions", "measures"):
        if section in cleaned:
            cleaned[section] = _strip_internal_keys(cleaned[section])
    if isinstance(cleaned.get("joins"), list):
        # Flatten first: a stored DDL reads back with nested joins, and nesting drops the children of a join node.
        cleaned["joins"] = _nest_joins_for_yaml(_flatten_joins(cleaned["joins"]))
    try:
        return _yaml.dump(cleaned, default_flow_style=False, sort_keys=False, allow_unicode=True)
    except _yaml.YAMLError:
        return str(cleaned)


def _build_create_sql(full_name: str, yaml_str: str) -> str:
    return f"CREATE OR REPLACE VIEW {full_name} WITH METRICS LANGUAGE YAML AS $$\n{yaml_str}$$"


_CREATE_BODY_MARKER = "AS $$\n"


def split_create_sql(create_sql: str) -> Tuple[str, str]:
    """Split a stored ``CREATE ... WITH METRICS LANGUAGE YAML AS $$ ... $$`` into (head, yaml)."""
    text = str(create_sql or "")
    idx = text.find(_CREATE_BODY_MARKER)
    if idx < 0 or not text.rstrip().endswith("$$"):
        raise ValueError("not a metric view CREATE statement")
    head = text[: idx + len(_CREATE_BODY_MARKER)]
    body = text[idx + len(_CREATE_BODY_MARKER) :].rstrip()
    return head, body[:-2]


def create_sql_with_materialization(
    create_sql: str,
    materialization: Optional[Dict[str, Any]],
    *,
    planner_config: Optional[Dict[str, Any]] = None,
) -> str:
    """Stored DDL with its ``materialization`` block replaced (or removed when None).

    The stored YAML is read with the strict DDL loader (a duplicate key is refused, and an unquoted
    ``on`` key stays text instead of becoming a boolean), and the rewritten DDL goes through the same
    document checks as an edit before anything runs.
    """
    from .ddl_guard import metric_view_doc_tables, parse_metric_view_ddl

    head, _ = split_create_sql(create_sql)
    doc = dict(parse_metric_view_ddl(create_sql).doc)
    if materialization and not materialization_blocked_reason(doc):
        doc["materialization"] = materialization
    else:
        doc.pop("materialization", None)
    out = head + _doc_to_yaml(doc) + "$$"
    metric_view_doc_tables(parse_metric_view_ddl(out).doc, planner_config=planner_config)
    return out


def ddl_has_one_to_many(create_sql: str) -> bool:
    """True when the stored metric view DDL declares a one_to_many join (any depth)."""
    from .ddl_guard import parse_metric_view_ddl

    try:
        doc = parse_metric_view_ddl(create_sql).doc
    except Exception:  # noqa: BLE001 - an unreadable DDL has nothing to drop
        return False
    return has_one_to_many(dict(doc))


def drop_one_to_many_from_create_sql(create_sql: str) -> Tuple[str, List[str]]:
    """Stored DDL without its one_to_many joins, the measures that read them and the materialization block.

    Used when CREATE rejects one_to_many (the warehouse does not run it). Composed measures that read a dropped
    measure go too. Returns (ddl, names of the dropped measures). The materialization block goes because its
    grains name the dropped measures. The result goes through the same document checks as an edit.
    """
    from .ddl_guard import metric_view_doc_tables, parse_metric_view_ddl

    head, _ = split_create_sql(create_sql)
    doc = dict(parse_metric_view_ddl(create_sql).doc)
    dropped_paths: List[str] = []

    def _keep(joins: List[Dict[str, Any]], prefix: str) -> List[Dict[str, Any]]:
        kept: List[Dict[str, Any]] = []
        for join in joins or []:
            if not isinstance(join, dict):
                continue
            path = f"{prefix}{join.get('name')}"
            if str(join.get("cardinality") or "").lower() == ONE_TO_MANY_CARDINALITY:
                dropped_paths.append(path)
                continue
            node = {k: v for k, v in join.items() if k != "joins"}
            children = _keep(join.get("joins") or [], f"{path}.")
            if children:
                node["joins"] = children
            kept.append(node)
        return kept

    if not ddl_has_one_to_many(create_sql):
        return create_sql, []
    doc["joins"] = _keep(doc.get("joins") or [], "")
    if not doc["joins"]:
        doc.pop("joins", None)
    doc.pop("materialization", None)

    def _reads_dropped(expr: str) -> bool:
        return any(re.search(rf"(?<![A-Za-z0-9_.]){re.escape(path)}\.", expr or "") for path in dropped_paths)

    dropped_names: List[str] = []
    measures = []
    for item in doc.get("measures") or []:
        if isinstance(item, dict) and _reads_dropped(str(item.get("expr") or "")):
            dropped_names.append(str(item.get("name") or ""))
            continue
        measures.append(item)
    changed = True
    while changed:  # a ratio of dropped measures is dropped too
        changed = False
        for item in list(measures):
            refs = re.findall(r"MEASURE\(\s*`?([^)`]+)`?\s*\)", str(item.get("expr") or ""))
            if any(ref.strip().lower() in {n.lower() for n in dropped_names} for ref in refs):
                dropped_names.append(str(item.get("name") or ""))
                measures.remove(item)
                changed = True
    doc["measures"] = measures
    out = head + _doc_to_yaml(doc) + "$$"
    metric_view_doc_tables(parse_metric_view_ddl(out).doc, planner_config=None)
    return out, dropped_names


def render_with_materialization(
    skeleton: Dict[str, Any],
    full_name: str,
    materialization: Optional[Dict[str, Any]],
) -> Tuple[str, str]:
    """(yaml, create_sql) for a finished skeleton with the planned materialization block."""
    doc = dict(skeleton)
    doc.pop("materialization", None)
    if materialization and not materialization_blocked_reason(doc):
        doc["materialization"] = materialization
    yaml_str = _doc_to_yaml(doc)
    return yaml_str, _build_create_sql(full_name, yaml_str)


def _resolve_best_example_sql_context(
    example_sqls_raw: List[str],
    spine_tables: List[str],
    spine_dims: List[str],
    spine_measures: List[str],
    derived_expressions_seed: Optional[Dict[str, str]] = None,
    composed_expressions_seed: Optional[Dict[str, Dict[str, Any]]] = None,
    keyed_ast_sqls: Optional[List[str]] = None,
) -> Dict[str, Any]:
    derived_expressions: Dict[str, str] = dict(derived_expressions_seed or {})
    # Composed formulas are keyed by a hash, so every example SQL can contribute them.
    composed_expressions: Dict[str, Dict[str, Any]] = dict(composed_expressions_seed or {})
    expression_asts: Dict[str, Any] = {}
    lineage_graph: Optional[ColumnLineageGraph] = None
    query_ast: Optional[exp.Expr] = None
    best_lineage_score = -1
    parse_errors: List[str] = []

    # Keyed expression dimensions are canonical (one expression, one token), so every example can supply their
    # ASTs. The first example wins; the best-lineage example below overrides.
    keyed_expression_asts: Dict[str, Any] = {}
    for position, sql in enumerate(example_sqls_raw):
        if not sql or not str(sql).strip():
            continue
        in_lineage_window = position < 5
        try:
            parsed = parse_query(str(sql))
            prof = extract_spjg(parsed)
            for token, node in prof.expression_asts.items():
                if is_keyed_expression_token(token):
                    keyed_expression_asts.setdefault(token, node)
            if not in_lineage_window:
                continue
            for token, entry in prof.composed_expressions.items():
                composed_expressions.setdefault(token, entry)
            lg = parsed.lineage_graph
            score = _count_resolved_tokens(
                lg,
                parsed.ast,
                spine_measures,
                spine_dims,
                spine_tables,
            )
            if score > best_lineage_score:
                best_lineage_score = score
                derived_expressions.update(prof.derived_expressions)
                expression_asts = prof.expression_asts
                lineage_graph = lg
                query_ast = parsed.ast
        except MeasureTokenKeyMissing:
            raise
        except Exception as ex:  # noqa: BLE001 - an example that does not parse is skipped; in the lineage window it is reported
            if in_lineage_window:
                parse_errors.append(str(ex))
    # Member pattern examples only fill keyed ASTs the group's examples lack; they never drive lineage.
    for sql in keyed_ast_sqls or []:
        if not sql or not str(sql).strip():
            continue
        try:
            for token, node in extract_spjg(parse_query(str(sql))).expression_asts.items():
                if is_keyed_expression_token(token):
                    keyed_expression_asts.setdefault(token, node)
        except MeasureTokenKeyMissing:
            raise
        except Exception:  # noqa: BLE001 - a member example that does not parse adds nothing
            continue
    expression_asts = {**keyed_expression_asts, **expression_asts}

    example_sql_snapshot = ""
    for sql in example_sqls_raw:
        if sql and str(sql).strip():
            example_sql_snapshot = str(sql).strip()[:8000]
            break

    return {
        "derived_expressions": derived_expressions,
        "composed_expressions": composed_expressions,
        "expression_asts": expression_asts,
        "lineage_graph": lineage_graph,
        "query_ast": query_ast,
        "best_lineage_score": best_lineage_score,
        "parse_errors": parse_errors,
        "example_sql_snapshot": example_sql_snapshot,
    }


def _measure_columns_owned(
    candidate: str,
    spine_measures: List[str],
    catalog_columns: Optional[Dict[str, set]],
    query_ast: Optional[exp.Expr] = None,
) -> int:
    """How many mined measure columns (e.g. `AVG,o_totalprice` or `SUM,u.usage_quantity`) the candidate owns.

    A qualified leaf counts when its alias names the candidate table (through the query AST), or when the
    qualifier is not an alias and the bare column is owned by the candidate.
    """
    if not catalog_columns:
        return 0
    candidate_norm = _norm_spine_table(candidate)
    owned_cols = {str(c).lower() for c in (catalog_columns.get(candidate_norm) or set())}
    if not owned_cols:
        return 0
    count = 0
    for measure in spine_measures or []:
        _, _, col = str(measure).partition(",")
        for leaf in measure_arg_leaves(col.strip().lower()):
            if leaf == "*":
                continue
            qualifier, _, bare = leaf.rpartition(".")
            if qualifier and query_ast is not None:
                fq = _alias_to_physical_fqn(query_ast, qualifier)
                if fq is not None and _norm_spine_table(fq) != candidate_norm:
                    continue
            if bare in owned_cols:
                count += 1
    return count


def normalize_join_attributions(value: Any) -> Optional[List[Dict[str, Any]]]:
    """Staged join attributions for a candidate (jsonb list or JSON text); None when absent."""
    if isinstance(value, str):
        try:
            value = json.loads(value or "null")
        except json.JSONDecodeError:
            return None
    if isinstance(value, list) and value:
        return [dict(item) for item in value if isinstance(item, dict)] or None
    return None


def _edges_from_attributions(
    join_attributions: List[Dict[str, Any]],
) -> List[Tuple[str, str, str, str]]:
    """Table-level join edges from alias-level attributions. Never guesses: any blocking key stops DDL."""
    from src.join_key_attribution import blocking_attributions

    blocking = blocking_attributions(join_attributions)
    if blocking:
        first = blocking[0]
        detail = first.get("detail") or f"unresolved join key {first.get('left_column')}"
        raise BindingDropGenerationError(
            {
                "failure_code": "AMBIGUOUS_JOIN_KEY"
                if first.get("resolution") == "ambiguous"
                else "UNRESOLVED_JOIN_KEY",
                "severity": "error",
                "user_summary": detail,
                "hints": [
                    "Qualify the join key with its table alias in the source query (for example o.custkey = c.custkey),"
                    " or use a column name that exists in only one joined table.",
                ],
                "technical": {"blocking_join_keys": blocking},
            }
        )
    edges: List[Tuple[str, str, str, str]] = []
    for row in join_attributions:
        left_table, right_table = row.get("left_table"), row.get("right_table")
        if not left_table or not right_table:
            continue
        if left_table == right_table:
            raise BindingDropGenerationError(
                {
                    "failure_code": "SELF_JOIN_NOT_SUPPORTED",
                    "severity": "error",
                    "user_summary": f"self-join on {left_table} is not supported by the metric view generator yet",
                    "hints": [
                        "Rewrite the self-join as a join to a distinct source table, or leave this candidate out."
                    ],
                    "technical": {"self_join": row},
                }
            )
        edges.append((left_table, row["left_column"], right_table, row["right_column"]))
    return edges


def _prepare_bindable_skeleton(
    *,
    spine_tables: List[str],
    spine_joins: List[str],
    spine_dims: List[str],
    spine_measures: List[str],
    derived_expressions: Dict[str, str],
    expression_asts: Optional[Dict[str, Any]],
    query_ast: Optional[exp.Expr],
    lineage_graph: Optional[ColumnLineageGraph],
    catalog_columns: Optional[Dict[str, set]],
    catalog_column_types: Optional[Dict[str, Dict[str, str]]],
    comment: str,
    allow_unresolved_without_catalog: bool,
    join_attributions: Optional[List[Dict[str, Any]]] = None,
    cardinality_check: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
    composed_expressions: Optional[Dict[str, Dict[str, Any]]] = None,
    filter_columns: Optional[List[str]] = None,
    hop_directions: Optional[Callable[[List[Dict[str, Any]], str], Dict[str, str]]] = None,
    one_to_many_supported: Optional[Callable[[], bool]] = None,
    member_grains: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[Dict[str, Any], List[str], str]:
    """Skeleton for the best candidate source, plus the removed bindings and the chosen source.

    Every candidate that passes the join guard is built and scored. The winner has the fewest unbound removals,
    then (when *member_grains* is given) the largest servable impact (member patterns whose fields it keeps),
    then the most kept measures and dimensions, then the existing order. Fields the grain rules refuse
    (src/measure_grain.py) are attached as ``_grain_refusals`` for the caller to report.
    """
    join_kinds: Dict[frozenset, str] = {}
    if join_attributions:
        # Only joins between the group's own tables: a row that names a table outside the group (a join the
        # group's member patterns never used) must not add a join or block the view. Rows with no table
        # (ambiguous or unresolved keys) stay, so they still refuse generation.
        in_group = set(spine_tables)
        join_attributions = [
            row
            for row in join_attributions
            if all(t in in_group for t in (row.get("left_table"), row.get("right_table")) if t)
        ]
        for row in join_attributions:
            if row.get("left_table") and row.get("right_table") and row.get("join_type"):
                join_kinds.setdefault(frozenset((row["left_table"], row["right_table"])), str(row["join_type"]))
        # Staged attributions (mining time) are authoritative: any ambiguous/unresolved key raises here.
        recovered_join_edges = _edges_from_attributions(join_attributions)
    else:
        # Candidates with no staged attribution: metadata/AST inference.
        recovered_join_edges = _recover_join_edges_from_ast(
            query_ast,
            spine_tables,
            catalog_columns or None,
        )
    wanted_filters = list(dict.fromkeys([*_outer_where_columns(query_ast), *(filter_columns or [])]))
    candidates = _ranked_primary_source_candidates(
        spine_tables,
        spine_measures,
        spine_dims,
        spine_joins,
        lineage_graph,
        query_ast,
        catalog_columns or None,
    )
    if recovered_join_edges and len(candidates) > 1:
        # Fact-table signal first: the table owning the most measure columns (catalog-backed),
        # then fewest chained joins, then most joins reachable from the source.
        ranked_candidates: List[Tuple[int, int, int, int, str]] = []
        for idx, candidate in enumerate(candidates):
            extra_joins = _join_dicts_from_edges(candidate, recovered_join_edges, join_kinds)
            chained_join_count = sum(1 for join in extra_joins if _join_uses_non_source_alias(join))
            owned_measures = _measure_columns_owned(candidate, spine_measures, catalog_columns, query_ast)
            ranked_candidates.append((-owned_measures, chained_join_count, -len(extra_joins), idx, candidate))
        candidates = [candidate for *_, candidate in sorted(ranked_candidates)]

    alias_to_fqn = (lambda alias: _alias_to_physical_fqn(query_ast, alias)) if query_ast is not None else None
    evaluated: List[Dict[str, Any]] = []
    cardinality_refusals: List[Tuple[str, Dict[str, Any]]] = []
    for idx, candidate in enumerate(candidates):
        extra_joins = _join_dicts_from_edges(candidate, recovered_join_edges, join_kinds)
        reachable = [candidate] + [str(j.get("source") or "") for j in _iter_join_tree(extra_joins)]
        skeleton = _build_skeleton(
            primary_source=candidate,
            spine_joins=spine_joins,
            spine_dims=spine_dims,
            spine_measures=spine_measures,
            derived_expressions=derived_expressions,
            comment=comment,
            lineage_graph=lineage_graph,
            expression_asts=expression_asts,
            ast=query_ast,
            extra_joins=extra_joins,
            composed_expressions=composed_expressions,
            filter_columns=_filter_columns_reachable(wanted_filters, reachable, catalog_columns),
        )
        skeleton, removed = _validate_column_bindings(
            skeleton,
            lineage_graph,
            query_ast,
            spine_tables,
            catalog_columns or None,
            catalog_column_types or None,
            allow_unresolved_without_catalog=allow_unresolved_without_catalog,
        )
        skeleton = _qualify_doc_columns_for_joins(
            skeleton,
            primary_source=candidate,
            catalog_columns=catalog_columns or None,
        )
        if cardinality_check is not None:
            refusal = cardinality_check(skeleton.get("joins") or [], candidate)
            if refusal is not None:
                cardinality_refusals.append((candidate, refusal))
                continue
        refusals: List[Dict[str, Any]] = []
        if hop_directions is not None:
            directions = hop_directions(skeleton.get("joins") or [], candidate)
            skeleton, refusals = apply_grain_rules(
                skeleton,
                primary_source=candidate,
                directions=directions,
                catalog_columns=catalog_columns or None,
                one_to_many_supported=one_to_many_supported or (lambda: False),
                alias_to_fqn=alias_to_fqn,
            )
        evaluated.append(
            {
                "index": idx,
                "candidate": candidate,
                "skeleton": skeleton,
                "removed": removed,
                "refusals": refusals,
                "servable": servable_impact(member_grains, skeleton) if member_grains else 0.0,
            }
        )

    if evaluated:

        def _rank(entry: Dict[str, Any]) -> Tuple:
            sk = entry["skeleton"]
            kept_measures = len(sk.get("measures") or [])
            kept_dims = len(sk.get("dimensions") or [])
            if member_grains:
                return (len(entry["removed"]), -entry["servable"], -kept_measures, -kept_dims, entry["index"])
            return (len(entry["removed"]), -kept_measures, -kept_dims, entry["index"])

        best = min(evaluated, key=_rank)
        best_skeleton = best["skeleton"]
        if best["refusals"]:
            best_skeleton["_grain_refusals"] = best["refusals"]
        return best_skeleton, best["removed"], best["candidate"]

    if cardinality_refusals:
        first_refusal = cardinality_refusals[0][1]
        raise BindingDropGenerationError(
            {
                "failure_code": first_refusal.get("code"),
                "severity": "error",
                "user_summary": first_refusal.get("detail"),
                "hints": ["No candidate source gives many-to-one or one-to-many joins for every hop."],
                "technical": {"refused_sources": [src for src, _ in cardinality_refusals]},
            }
        )
    chosen_source = candidates[0] if candidates else "(unknown)"
    extra_joins = _join_dicts_from_edges(chosen_source, recovered_join_edges, join_kinds)
    reachable = [chosen_source] + [str(j.get("source") or "") for j in _iter_join_tree(extra_joins)]
    best_skeleton = _build_skeleton(
        primary_source=chosen_source,
        spine_joins=spine_joins,
        spine_dims=spine_dims,
        spine_measures=spine_measures,
        derived_expressions=derived_expressions,
        comment=comment,
        lineage_graph=lineage_graph,
        expression_asts=expression_asts,
        ast=query_ast,
        extra_joins=extra_joins,
        composed_expressions=composed_expressions,
        filter_columns=_filter_columns_reachable(wanted_filters, reachable, catalog_columns),
    )
    return best_skeleton, [], chosen_source


class MetricViewGenerator:
    def __init__(
        self,
        databricks_config: DatabricksConfig,
        pipeline_config: PipelineConfig,
        executor: Any = None,
        require_catalog_provenance: bool = False,
        join_cardinality_mode: str = "strict",
        cancel_event: Any = None,
    ):
        self.llm = LLMClient(databricks_config, cancel_event=cancel_event)
        self.target_namespace = f"{pipeline_config.output_catalog}.{pipeline_config.output_schema}"
        self.executor = executor
        self.require_catalog_provenance = bool(require_catalog_provenance)
        self.join_cardinality_mode = normalize_cardinality_mode(join_cardinality_mode)
        self.last_cardinality_warnings: List[Dict[str, Any]] = []
        self._cardinality_cache: Dict[Any, Any] = {}
        # Warehouse facts read once per generator (today: current_version()), like _cardinality_cache.
        self._version_cache: Dict[str, Any] = {}

    def _cardinality_predicate(self):
        """Strict-mode source filter: the first refused hop for a candidate's joins, or None when all hops pass.

        many_to_many and unverified hops are refused. one_to_many hops pass: the grain rules decide them.
        """
        if self.join_cardinality_mode != MODE_STRICT or getattr(self.executor, "execute_fetchall", None) is None:
            return None

        def first_problem(joins, candidate=None):
            if not joins:
                return None
            problems = check_joins_against_warehouse(
                joins,
                timed_fetchall(self.executor),
                mode=MODE_STRICT,
                cache=self._cardinality_cache,
                primary_source=candidate,
            )
            return problems[0] if problems else None

        return first_problem

    def _hop_direction_predicate(self):
        """Per-candidate hop directions (alias -> many_to_one / one_to_many / many_to_many), or None offline or off."""
        execute_fetchall = getattr(self.executor, "execute_fetchall", None)
        if self.join_cardinality_mode == MODE_OFF or execute_fetchall is None:
            return None

        def directions(joins, candidate):
            if not joins:
                return {}
            records = classify_joins_against_warehouse(
                joins,
                timed_fetchall(self.executor),
                primary_source=candidate,
                cache=self._cardinality_cache,
            )
            return {str(r["join"]): r["direction"] for r in records if r["direction"]}

        return directions

    def _one_to_many_supported(self) -> bool:
        """True when the warehouse runs one_to_many joins (DBR 18.1+). Read once per generator; unreadable is False."""
        if "current_version" not in self._version_cache:
            raw = None
            execute_fetchall = getattr(self.executor, "execute_fetchall", None)
            if execute_fetchall is not None:
                try:
                    rows = execute_fetchall(with_probe_marker("SELECT current_version()"))
                    raw = rows[0][0] if rows and rows[0] else None
                except Exception as exc:  # noqa: BLE001 - an unreadable version turns one_to_many off
                    logger.warning("current_version() unreadable; one_to_many disabled: %s", exc)
            self._version_cache["current_version"] = warehouse_supports_one_to_many(raw)
        return bool(self._version_cache["current_version"])

    def _enforce_join_cardinality(self, joins: List[Dict[str, Any]], primary_source: Optional[str] = None) -> None:
        """Refuse (strict) or record (warn) many_to_many and unverified hops before any DDL is emitted."""
        self.last_cardinality_warnings = []
        if self.join_cardinality_mode == MODE_OFF or not joins:
            return
        execute_fetchall = getattr(self.executor, "execute_fetchall", None)
        if execute_fetchall is None:
            # Offline generation (no SQL warehouse configured): the guard has no evidence source and is
            # skipped. Every production generation path passes the warehouse executor.
            logger.info("join cardinality guard skipped: no SQL executor (offline generation)")
            return
        problems = check_joins_against_warehouse(
            joins,
            timed_fetchall(self.executor),
            mode=self.join_cardinality_mode,
            cache=self._cardinality_cache,
            primary_source=primary_source,
        )
        if not problems:
            return
        if self.join_cardinality_mode == MODE_STRICT:
            first = problems[0]
            raise BindingDropGenerationError(
                {
                    "failure_code": first["code"],
                    "severity": "error",
                    "user_summary": first["detail"],
                    "hints": [
                        "A metric view needs joins that are many-to-one, or one-to-many with the repeated table as the "
                        "fact source. Join on a key that is unique on one side (primary key), or set "
                        "join_cardinality_check to warn to accept the risk.",
                    ],
                    "technical": {"join_cardinality": problems, "mode": self.join_cardinality_mode},
                }
            )
        self.last_cardinality_warnings = problems

    def _inner_join_warnings(self, skeleton: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Warnings for INNER hops with source rows that have no match (the view keeps them, LEFT OUTER)."""
        execute_fetchall = getattr(self.executor, "execute_fetchall", None)
        if self.join_cardinality_mode == MODE_OFF or execute_fetchall is None:
            return []
        source = str(skeleton.get("source") or "")
        warnings: List[Dict[str, Any]] = []
        for join in skeleton.get("joins") or []:
            if str(join.get("_join_kind") or "").upper() != "INNER":
                continue
            try:
                orphans = probe_inner_orphans(execute_fetchall, source, join)
            except Exception as exc:  # noqa: BLE001 - an unverified hop is not reported as a problem
                logger.warning("INNER join orphan probe failed for %s: %s", join.get("name"), exc)
                continue
            if not orphans:
                continue
            name = str(join.get("name") or join.get("source") or "?")
            warnings.append(
                {
                    "code": CODE_INNER_JOIN,
                    "join": name,
                    "table": str(join.get("source") or ""),
                    "columns": [],
                    "detail": (
                        f"join {name} is an INNER join in the mined SQL, but the view uses LEFT OUTER joins: source rows "
                        f"with no match are kept, so totals include them under an empty (NULL) value of the joined "
                        f"dimensions"
                    ),
                }
            )
        return warnings

    def generate(
        self,
        group: Dict[str, Any],
        on_progress: Optional[Callable[[str, str], None]] = None,
        *,
        cached_columns: Optional[Dict[str, set]] = None,
        cached_column_types: Optional[Dict[str, Dict[str, str]]] = None,
        cached_table_types: Optional[Dict[str, str]] = None,
        join_attributions: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Hybrid generation: code builds skeleton, LLM fills semantics, code validates.

        *on_progress* (optional): ``(stage_id, message)`` called at real checkpoints for streaming UIs.
        """

        def pg(stage: str, message: str) -> None:
            if on_progress:
                on_progress(stage, message)

        display_name = group.get("display_name", "")
        business_description = group.get("description", "")
        group_id = group.get("group_id", "")

        # Collect all candidate example SQLs (merger provides up to 5).
        example_sqls_raw = group.get("example_sqls") or group.get("example_sql") or []
        if isinstance(example_sqls_raw, str):
            example_sqls_raw = [example_sqls_raw] if example_sqls_raw else []

        if not display_name:
            table_shorts = [t.rsplit(".", 1)[-1] for t in group.get("source_tables", [])]
            display_name = " + ".join(table_shorts) if table_shorts else "Unknown"
        if not business_description:
            business_description = f"Metric view over {', '.join(group.get('source_tables', []))}"

        pg(
            "extract_spine",
            "Extracting query spine from merged pattern (tables, joins, dimensions, measures)…",
        )
        spine = extract_spine(group)

        spine_tables = spine["spine_tables"]
        spine_joins = spine["spine_joins"]
        spine_dims = spine["spine_dimensions"]
        spine_measures = spine["spine_measures"]
        downstream_notes = spine["downstream_notes"]

        if not spine_measures:
            logger.warning(
                "Group %s has no metric-view-compatible spine measures after mining; proceeding without fallback to raw group measures",
                group_id,
            )

        pg(
            "spine",
            "Extracted query spine: tables, joins, dimensions, and measures.",
        )

        # --- Step 1: try multiple example SQLs, keep richest lineage --------
        seed_derived_expressions: Dict[str, str] = dict(group.get("derived_expressions") or {})
        seed_composed_expressions: Dict[str, Dict[str, Any]] = dict(group.get("composed_expressions") or {})
        to_parse = [s for s in example_sqls_raw[:5] if s and str(s).strip()]
        if to_parse:
            nq = len(to_parse)
            pg(
                "parse_sql",
                f"Parsing example SQL for lineage ({nq} quer{'y' if nq == 1 else 'ies'})…",
            )
        parse_ctx = _resolve_best_example_sql_context(
            example_sqls_raw,
            spine_tables,
            spine_dims,
            spine_measures,
            seed_derived_expressions,
            seed_composed_expressions,
            keyed_ast_sqls=list(group.get("member_example_sqls") or []),
        )
        composed_expressions = parse_ctx["composed_expressions"]
        derived_expressions = parse_ctx["derived_expressions"]
        expression_asts = parse_ctx["expression_asts"]
        lineage_graph = parse_ctx["lineage_graph"]
        query_ast = parse_ctx["query_ast"]
        best_lineage_score = parse_ctx["best_lineage_score"]
        parse_errors = parse_ctx["parse_errors"]

        if parse_errors and lineage_graph is None:
            logger.warning(
                "Group %s: all %d example_sqls failed to parse for lineage: %s",
                group_id,
                len(parse_errors),
                parse_errors[0],
            )

        pg(
            "lineage",
            "Parsed example SQL and resolved column lineage.",
        )

        example_sql_snapshot = parse_ctx["example_sql_snapshot"]

        # --- Step 2b: resolve source-object + column metadata -----------------
        source_object_resolution_trace: Dict[str, Dict[str, Any]] = {}
        source_object_types = resolve_spine_table_types(
            self.executor,
            spine_tables,
            on_progress=on_progress,
            cached_table_types=cached_table_types or None,
            resolution_trace_out=source_object_resolution_trace,
        )
        source_validation = classify_source_objects(spine_tables, source_object_types)
        if not source_status_supported(source_validation["status"]):
            unknown_source_objects = list(source_validation["unknown_source_objects"] or [])
            if source_validation["status"] == "NO_SOURCE_OBJECTS" and not unknown_source_objects:
                unknown_source_objects = ["(no source objects resolved)"]
            diagnostics = build_diagnostics_from_generate_result(
                example_sql_snapshot=example_sql_snapshot,
                lineage_graph_present=lineage_graph is not None,
                parse_errors=parse_errors,
                lineage_coverage=best_lineage_score,
                spine_measure_count=len(spine_measures),
                spine_dimension_count=len(spine_dims),
                non_base_source_objects=source_validation["non_base_source_objects"],
                unknown_source_objects=unknown_source_objects,
                source_object_types=source_object_types,
                source_object_resolution_trace=source_object_resolution_trace,
                catalog_required=self.require_catalog_provenance,
            )
            raise BindingDropGenerationError(
                diagnostics,
                example_sql_snapshot=example_sql_snapshot,
            )

        catalog_columns: Dict[str, set] = {}
        catalog_column_types: Dict[str, Dict[str, str]] = {}
        if self.executor is not None or cached_columns:
            try:
                catalog_columns = resolve_spine_columns(
                    self.executor,
                    spine_tables,
                    on_progress=on_progress,
                    cached_columns=cached_columns or None,
                    cached_column_types=cached_column_types or None,
                    column_types_out=catalog_column_types,
                )
            except Exception as ex:  # noqa: BLE001 - a metadata lookup failure leaves the table unresolved; the warning names it
                logger.warning("Catalog column resolution failed: %s", ex)
            pg("catalog", "Queried catalog column metadata for spine tables.")

        required_catalog_tables = sorted(
            {normalize_source_object_fqn(t) for t in spine_tables if normalize_source_object_fqn(t)}
        )
        missing_catalog_tables = [t for t in required_catalog_tables if t not in (catalog_columns or {})]
        if self.require_catalog_provenance and missing_catalog_tables:
            diagnostics = build_diagnostics_from_generate_result(
                example_sql_snapshot=example_sql_snapshot,
                lineage_graph_present=lineage_graph is not None,
                parse_errors=parse_errors,
                lineage_coverage=best_lineage_score,
                catalog_attempted=bool(self.executor or cached_columns),
                catalog_columns_non_empty=bool(catalog_columns),
                spine_measure_count=len(spine_measures),
                spine_dimension_count=len(spine_dims),
                source_object_types=source_object_types,
                source_object_resolution_trace=source_object_resolution_trace,
                missing_catalog_tables=missing_catalog_tables,
                catalog_required=True,
            )
            raise BindingDropGenerationError(
                diagnostics,
                example_sql_snapshot=example_sql_snapshot,
            )

        disconnected_measure_sources: List[str] = []
        if not spine_dims and catalog_columns:
            disconnected_measure_sources = _measure_source_tables_from_catalog(
                spine_measures,
                spine_tables,
                catalog_columns,
            )
        if not spine_dims and len(disconnected_measure_sources) > 1:
            diagnostics = build_diagnostics_from_generate_result(
                example_sql_snapshot=example_sql_snapshot,
                lineage_graph_present=lineage_graph is not None,
                parse_errors=parse_errors,
                lineage_coverage=best_lineage_score,
                catalog_attempted=bool(self.executor or cached_columns),
                catalog_columns_non_empty=bool(catalog_columns),
                measure_count=len(spine_measures),
                dimension_count=len(spine_dims),
                spine_measure_count=len(spine_measures),
                spine_dimension_count=len(spine_dims),
                disconnected_measure_sources=disconnected_measure_sources,
                source_object_types=source_object_types,
                source_object_resolution_trace=source_object_resolution_trace,
                catalog_required=self.require_catalog_provenance,
            )
            raise BindingDropGenerationError(
                diagnostics,
                example_sql_snapshot=example_sql_snapshot,
            )

        skeleton, best_removed, chosen_source = _prepare_bindable_skeleton(
            spine_tables=spine_tables,
            spine_joins=spine_joins,
            spine_dims=spine_dims,
            spine_measures=spine_measures,
            derived_expressions=derived_expressions,
            expression_asts=expression_asts,
            composed_expressions=composed_expressions,
            query_ast=query_ast,
            lineage_graph=lineage_graph,
            catalog_columns=catalog_columns or None,
            catalog_column_types=catalog_column_types or None,
            comment=business_description,
            allow_unresolved_without_catalog=not self.require_catalog_provenance,
            join_attributions=normalize_join_attributions(
                join_attributions if join_attributions is not None else group.get("join_attributions")
            ),
            cardinality_check=self._cardinality_predicate(),
            filter_columns=_where_filter_columns(group.get("predicates")),
            hop_directions=self._hop_direction_predicate(),
            one_to_many_supported=self._one_to_many_supported,
            member_grains=group.get("member_grains"),
        )
        grain_refusals = skeleton.pop("_grain_refusals", None) or []
        measure_refusals = [r for r in grain_refusals if r.get("kind") == "measure"]
        if measure_refusals and not skeleton.get("measures"):
            first = measure_refusals[0]
            raise BindingDropGenerationError(
                {
                    "failure_code": first["code"],
                    "severity": "error",
                    "user_summary": first["reason"],
                    "hints": [first["hint"]],
                    "technical": {"grain_refusals": grain_refusals},
                }
            )
        self._enforce_join_cardinality(skeleton.get("joins") or [], primary_source=skeleton.get("source"))
        # Warnings persisted next to the cardinality ones: refused fields, then INNER hops with orphan rows.
        self.last_cardinality_warnings.extend(
            {
                "code": r["code"],
                "join": r["field"],
                "table": "",
                "columns": [],
                "detail": f"{r['kind']} {r['field']} was left out of the view: {r['reason']} {r['hint']}",
                "field": r["field"],
                "kind": r["kind"],
            }
            for r in grain_refusals
        )
        self.last_cardinality_warnings.extend(self._inner_join_warnings(skeleton))

        if best_removed:
            logger.warning(
                "Group %s: removed %d unbound fields (source=%s): %s",
                group_id,
                len(best_removed),
                chosen_source,
                ", ".join(best_removed[:5]),
            )
            expr_ast_sql = {}
            for key, node in expression_asts.items():
                try:
                    expr_ast_sql[str(key)] = node.sql(dialect=DATABRICKS_SQL_DIALECT)
                except Exception:  # noqa: BLE001 - a key whose expression cannot be printed is left out of the diagnostics
                    continue
            diagnostics = build_diagnostics_from_generate_result(
                example_sql_snapshot=example_sql_snapshot,
                lineage_graph_present=lineage_graph is not None,
                parse_errors=parse_errors,
                lineage_coverage=best_lineage_score,
                removed_unbound_fields=best_removed,
                catalog_attempted=self.executor is not None,
                catalog_columns_non_empty=bool(catalog_columns),
                measure_count=len(skeleton.get("measures") or []),
                dimension_count=len(skeleton.get("dimensions") or []),
                spine_measure_count=len(spine_measures),
                spine_dimension_count=len(spine_dims),
                chosen_source=chosen_source,
                derived_expressions=derived_expressions,
                expression_ast_sql=expr_ast_sql,
                source_object_types=source_object_types,
                source_object_resolution_trace=source_object_resolution_trace,
                catalog_required=self.require_catalog_provenance,
                fail_on_removed_fields=True,
            )
            raise BindingDropGenerationError(
                diagnostics,
                example_sql_snapshot=example_sql_snapshot,
            )

        pg(
            "skeleton",
            "Built metric view skeleton and validated column bindings.",
        )

        try:
            prompt = (
                LLM_LABEL_PROMPT
                + f"""

--- BUSINESS CONTEXT ---
Display name: {display_name}
Description: {business_description}

--- DIMENSIONS (name + expr; do not change expr) ---
{json.dumps(_prompt_items(skeleton["dimensions"]), indent=2)}

--- MEASURES (name + expr; do not change expr) ---
{json.dumps(_prompt_items(skeleton["measures"]), indent=2)}
"""
            )
            pg(
                "llm",
                "Calling the model to name the view and label dimensions and measures…",
            )
            llm_result = self.llm.generate_json(prompt)
        except LLMCancelled:
            # The caller is gone: stop the generation rather than continue with a code-only skeleton.
            raise
        except Exception as e:  # noqa: BLE001 - the code-only skeleton is used without model labels
            logger.warning("LLM label call failed, using code-only skeleton: %s", e)
            llm_result = {}

        literals = _label_literals(skeleton)
        metric_name = _llm_metric_name(llm_result.get("metric_view_name"), literals) or _slugify(display_name)
        full_name = f"{self.target_namespace}.{metric_name}"

        skeleton = _merge_llm_labels(skeleton, llm_result)

        skeleton = _validate_yaml_doc(skeleton)

        pg(
            "assemble",
            "Building Unity Catalog metric view YAML and CREATE VIEW WITH METRICS SQL…",
        )

        yaml_str = _doc_to_yaml(skeleton)
        create_sql = _build_create_sql(full_name, yaml_str)
        compile_probe_sql = build_compile_probe_sql(skeleton)

        description = (
            _label_text(llm_result.get("comment"), literals) or _label_text(business_description, literals) or ""
        )

        uc_tags = {**UC_TAG_CONTRACT}
        if group_id:
            uc_tags["optimizer_group_id"] = group_id

        expr_ast_sql = {}
        for key, node in expression_asts.items():
            try:
                expr_ast_sql[str(key)] = node.sql(dialect=DATABRICKS_SQL_DIALECT)
            except Exception:  # noqa: BLE001 - a key whose expression cannot be printed is left out of the diagnostics
                continue

        diagnostics = build_diagnostics_from_generate_result(
            example_sql_snapshot=example_sql_snapshot,
            lineage_graph_present=lineage_graph is not None,
            parse_errors=parse_errors,
            lineage_coverage=best_lineage_score,
            removed_unbound_fields=best_removed,
            catalog_attempted=self.executor is not None,
            catalog_columns_non_empty=bool(catalog_columns),
            measure_count=len(skeleton.get("measures") or []),
            dimension_count=len(skeleton.get("dimensions") or []),
            spine_measure_count=len(spine_measures),
            spine_dimension_count=len(spine_dims),
            chosen_source=chosen_source,
            derived_expressions=derived_expressions,
            expression_ast_sql=expr_ast_sql,
            source_object_types=source_object_types,
            source_object_resolution_trace=source_object_resolution_trace,
            catalog_required=self.require_catalog_provenance,
        )

        return {
            "metric_view_name": metric_name,
            "full_name": full_name,
            "description": description,
            "display_name": display_name,
            "yaml": yaml_str,
            "create_sql": create_sql,
            "source_tables": spine_tables,
            "dimensions": spine_dims,
            "measures": spine_measures,
            "group_id": group_id,
            "num_patterns_merged": group.get("num_patterns_merged", 0),
            "total_impact": group.get("total_impact", 0),
            "total_frequency": group.get("total_frequency", 0),
            "uc_tags": uc_tags,
            "downstream_notes": _label_text(downstream_notes, literals) or "",
            "compile_probe_sql": compile_probe_sql,
            "skeleton": skeleton,
            "field_map": build_field_map(skeleton),
            "view_scope": build_view_scope(yaml_str),
            "grain_refusals": grain_refusals,
            "derived_expressions": derived_expressions,
            "lineage_coverage": best_lineage_score,
            "lineage_parse_failures": parse_errors if parse_errors else None,
            "removed_unbound_fields": best_removed if best_removed else None,
            "diagnostics": diagnostics,
            "example_sql_snapshot": example_sql_snapshot or None,
        }

    def generate_from_raw(
        self,
        pattern: Dict[str, Any],
        member_queries_sql: List[str],
        on_progress: Optional[Callable[[str, str], None]] = None,
        *,
        cached_columns: Optional[Dict[str, set]] = None,
        cached_column_types: Optional[Dict[str, Dict[str, str]]] = None,
        cached_table_types: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Generate from a single pattern."""
        from .pattern_merger import _generate_description, _generate_display_name, _parse_features

        path = pattern.get("path", [])
        if isinstance(path, str):
            path = json.loads(path)
        parsed = _parse_features(path)

        group = {
            "source_tables": sorted(parsed["tables"]),
            "join_features": sorted(parsed["joins"]),
            "dimensions": sorted(parsed["dimensions"]),
            "measures": sorted(parsed["measures"]),
            "predicates": sorted(parsed.get("predicates", set())),
            "windows": sorted(parsed.get("windows", set())),
            "example_sql": member_queries_sql[0] if member_queries_sql else "",
            "group_id": "",
            "num_patterns_merged": 1,
            "total_impact": pattern.get("impact_score", 0),
            "total_frequency": pattern.get("frequency", 0),
        }
        group["display_name"] = _generate_display_name(group)
        group["description"] = _generate_description(group)
        group.setdefault("derived_expressions", {})

        return self.generate(
            group,
            on_progress=on_progress,
            cached_columns=cached_columns,
            cached_column_types=cached_column_types,
            cached_table_types=cached_table_types,
        )
