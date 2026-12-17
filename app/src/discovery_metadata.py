"""Subset-aware UC metadata loading for discovery mining."""

from __future__ import annotations

import logging
import re
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Set, Tuple

from .schema_provider import (
    column_metadata_maps_from_information_schema_rows,
    table_type_map_from_information_schema_rows,
)
from .source_object_metadata import (
    normalize_source_object_fqn,
    source_object_matches_skip_scope,
)

logger = logging.getLogger(__name__)

_UC_IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")
_TABLE_REGEX = re.compile(r"(?:FROM|JOIN)\s+([`\"]?[\w.]+[`\"]?)", re.IGNORECASE)
_INFO_SCHEMA_BATCH_TABLES = 200
_INFO_SCHEMA_LIKE_FALLBACK_TABLES = 50


def validate_uc_ident(segment: str, label: str) -> str:
    s = (segment or "").strip()
    if not _UC_IDENT_RE.match(s):
        raise ValueError(f"Invalid Unity Catalog {label}: {segment!r} (use letters, digits, underscore only)")
    return s


def group_observed_fqns_by_catalog_schema(
    observed_fqns: Iterable[str],
) -> Dict[str, Dict[str, List[str]]]:
    """``{catalog: {schema: [table, ...]}}`` from normalized FQNs."""
    grouped: Dict[str, Dict[str, Set[str]]] = defaultdict(lambda: defaultdict(set))
    for raw in observed_fqns or ():
        fqn = normalize_source_object_fqn(raw)
        parts = fqn.split(".")
        if len(parts) != 3:
            continue
        cat, sch, tbl = parts
        if not (cat and sch and tbl):
            continue
        grouped[cat][sch].add(tbl)
    return {cat: {sch: sorted(tables) for sch, tables in schemas.items()} for cat, schemas in grouped.items()}


def filter_observed_fqns(
    observed_fqns: Iterable[str],
    *,
    default_catalog: str = "",
    default_schema: str = "",
    skip_catalog: str = "",
    skip_schema: str = "",
) -> List[str]:
    """Keep FQNs in optional default scope and not in skip namespace."""
    norm_cat = normalize_source_object_fqn(default_catalog)
    norm_sch = normalize_source_object_fqn(default_schema)
    out: List[str] = []
    seen: Set[str] = set()
    for raw in observed_fqns or ():
        fqn = normalize_source_object_fqn(raw)
        if not fqn or fqn in seen:
            continue
        parts = fqn.split(".")
        if len(parts) != 3:
            continue
        cat, sch, _tbl = parts
        if norm_cat and cat != norm_cat:
            continue
        if norm_sch and sch != norm_sch:
            continue
        if source_object_matches_skip_scope(fqn, skip_catalog=skip_catalog, skip_schema=skip_schema):
            continue
        seen.add(fqn)
        out.append(fqn)
    return sorted(out)


def _regex_table_names(sql: str) -> List[str]:
    names: Set[str] = set()
    for match in _TABLE_REGEX.findall(sql or ""):
        cleaned = match.replace("`", "").replace('"', "").strip().lower()
        if cleaned and cleaned.count(".") >= 2:
            names.add(cleaned)
    return sorted(names)


def extract_table_fqns_from_sql(
    sql: str,
    *,
    default_catalog: str = "",
    default_schema: str = "",
) -> List[str]:
    """Lightweight table extraction without sqlglot qualify (no nested schema)."""
    if not (sql or "").strip():
        return []
    norm_cat = normalize_source_object_fqn(default_catalog)
    norm_sch = normalize_source_object_fqn(default_schema)
    try:
        from sqlglot import exp, parse_one

        ast = parse_one(sql, read="databricks")
        out: Set[str] = set()
        for node in ast.find_all(exp.Table):
            cat = normalize_source_object_fqn(str(node.catalog or norm_cat or ""))
            sch = normalize_source_object_fqn(str(node.db or norm_sch or ""))
            name = normalize_source_object_fqn(str(node.name or ""))
            if not name:
                continue
            if cat and sch:
                out.add(f"{cat}.{sch}.{name}")
            elif norm_cat and norm_sch:
                out.add(f"{norm_cat}.{norm_sch}.{name}")
        if out:
            return sorted(out)
    except Exception as exc:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        logger.debug("lightweight sqlglot table extract failed: %s", exc)
    return _regex_table_names(sql)


def should_use_broad_metadata(
    *,
    metadata_scope_mode: str,
    observed_object_count: int,
    fallback_max_objects: int,
) -> bool:
    mode = (metadata_scope_mode or "observed").strip().lower()
    if mode == "broad":
        return True
    if observed_object_count <= 0:
        return True
    if fallback_max_objects > 0 and observed_object_count > fallback_max_objects:
        return True
    return False


def _append_skip_namespace_filter(
    sql_text: str,
    *,
    skip_catalog: str,
    skip_schema: str,
) -> str:
    if skip_catalog:
        validate_uc_ident(skip_catalog, "skip_catalog")
    if skip_schema:
        validate_uc_ident(skip_schema, "skip_schema")
    if skip_catalog and skip_schema:
        return f"{sql_text} AND NOT (table_catalog = '{skip_catalog}' AND table_schema = '{skip_schema}')"
    if skip_catalog:
        return f"{sql_text} AND table_catalog != '{skip_catalog}'"
    if skip_schema:
        return f"{sql_text} AND table_schema != '{skip_schema}'"
    return sql_text


def _sql_in_ident_list(identifiers: List[str]) -> str:
    return ", ".join(f"'{validate_uc_ident(i, 'table')}'" for i in identifiers)


def _merge_column_maps(
    target_cols: Dict[str, Set[str]],
    target_types: Dict[str, Dict[str, str]],
    batch_cols: Dict[str, Set[str]],
    batch_types: Dict[str, Dict[str, str]],
) -> None:
    for fqn, cols in batch_cols.items():
        target_cols.setdefault(fqn, set()).update(cols)
    for fqn, types in batch_types.items():
        target_types.setdefault(fqn, {}).update(types)


def _safe_like_literal(value: str) -> str:
    return validate_uc_ident(value, "table_like").lower().replace("'", "''")


def _collect_schema_rows_for_grouped_tables(
    spark: Any,
    grouped: Dict[str, Dict[str, List[str]]],
    *,
    skip_catalog: str = "",
    skip_schema: str = "",
) -> Tuple[Dict[str, Set[str]], Dict[str, Dict[str, str]], Dict[str, str]]:
    col_map: Dict[str, Set[str]] = {}
    col_types: Dict[str, Dict[str, str]] = {}
    table_types: Dict[str, str] = {}

    for catalog, schemas in grouped.items():
        validate_uc_ident(catalog, "catalog")
        columns_tbl = f"`{catalog}`.information_schema.columns"
        tables_tbl = f"`{catalog}`.information_schema.tables"
        for schema, tables in schemas.items():
            validate_uc_ident(schema, "schema")
            if not tables:
                continue
            for batch_start in range(0, len(tables), _INFO_SCHEMA_BATCH_TABLES):
                batch = tables[batch_start : batch_start + _INFO_SCHEMA_BATCH_TABLES]
                in_clause = _sql_in_ident_list(batch)
                columns_sql = (
                    f"SELECT table_catalog, table_schema, table_name, column_name, data_type "
                    f"FROM {columns_tbl} "
                    f"WHERE table_schema = '{schema}' AND table_name IN ({in_clause})"
                )
                tables_sql = (
                    f"SELECT table_catalog, table_schema, table_name, table_type "
                    f"FROM {tables_tbl} "
                    f"WHERE table_schema = '{schema}' AND table_name IN ({in_clause})"
                )
                columns_sql = _append_skip_namespace_filter(
                    columns_sql, skip_catalog=skip_catalog, skip_schema=skip_schema
                )
                tables_sql = _append_skip_namespace_filter(
                    tables_sql, skip_catalog=skip_catalog, skip_schema=skip_schema
                )
                batch_col_map, batch_col_types = column_metadata_maps_from_information_schema_rows(
                    spark.sql(columns_sql).collect()
                )
                batch_table_types = table_type_map_from_information_schema_rows(spark.sql(tables_sql).collect())
                _merge_column_maps(col_map, col_types, batch_col_map, batch_col_types)
                table_types.update(batch_table_types)

    return col_map, col_types, table_types


def _row_field(row: Any, key: str) -> Any:
    if isinstance(row, dict):
        return row.get(key)
    as_dict = getattr(row, "asDict", None)
    if callable(as_dict):
        try:
            return as_dict().get(key)
        except Exception:  # noqa: BLE001 - falls back to item and attribute access
            pass
    try:
        return row[key]
    except (KeyError, IndexError, TypeError, ValueError):
        return getattr(row, key, None)


def _table_name_fallback_group(
    spark: Any,
    catalog: str,
    table_names: Iterable[str],
    *,
    default_schema: str = "",
    skip_catalog: str = "",
    skip_schema: str = "",
    use_like: bool = False,
) -> Dict[str, Dict[str, List[str]]]:
    """Resolve table names to real schemas in a catalog, with a bounded LIKE fallback."""
    validate_uc_ident(catalog, "catalog")
    norm_default_schema = normalize_source_object_fqn(default_schema)
    if norm_default_schema:
        validate_uc_ident(norm_default_schema, "default_schema")

    valid_set: Set[str] = set()
    for table in table_names or ():
        try:
            valid_set.add(validate_uc_ident(table, "table"))
        except ValueError:
            logger.debug("Skipping non-UC table name for metadata fallback: %r", table)
    valid_names = sorted(valid_set)
    if not valid_names:
        return {}

    tables_tbl = f"`{catalog}`.information_schema.tables"
    matched: Dict[str, Set[str]] = defaultdict(set)
    exact_matched_names: Set[str] = set()

    for batch_start in range(0, len(valid_names), _INFO_SCHEMA_BATCH_TABLES):
        batch = valid_names[batch_start : batch_start + _INFO_SCHEMA_BATCH_TABLES]
        in_clause = _sql_in_ident_list(batch)
        tables_sql = (
            f"SELECT table_schema, table_name FROM {tables_tbl} "
            f"WHERE table_schema != 'information_schema' AND table_name IN ({in_clause})"
        )
        tables_sql = _append_skip_namespace_filter(tables_sql, skip_catalog=skip_catalog, skip_schema=skip_schema)
        rows = spark.sql(tables_sql).collect()
        by_name: Dict[str, List[str]] = defaultdict(list)
        for row in rows:
            schema = normalize_source_object_fqn(_row_field(row, "table_schema"))
            table = normalize_source_object_fqn(_row_field(row, "table_name"))
            if schema and table:
                by_name[table].append(schema)
        for table, schemas in by_name.items():
            exact_matched_names.add(table)
            if norm_default_schema and norm_default_schema in schemas:
                matched[norm_default_schema].add(table)
            else:
                for schema in schemas:
                    matched[schema].add(table)

    if use_like:
        unresolved = [name for name in valid_names if name.lower() not in exact_matched_names]
        for table in unresolved[:_INFO_SCHEMA_LIKE_FALLBACK_TABLES]:
            like_literal = _safe_like_literal(table)
            tables_sql = (
                f"SELECT table_schema, table_name FROM {tables_tbl} "
                f"WHERE table_schema != 'information_schema' "
                f"AND lower(table_name) LIKE '%{like_literal}%' "
                f"LIMIT {_INFO_SCHEMA_BATCH_TABLES}"
            )
            tables_sql = _append_skip_namespace_filter(tables_sql, skip_catalog=skip_catalog, skip_schema=skip_schema)
            rows = spark.sql(tables_sql).collect()
            schemas_by_table: Dict[str, List[str]] = defaultdict(list)
            for row in rows:
                schema = normalize_source_object_fqn(_row_field(row, "table_schema"))
                real_table = normalize_source_object_fqn(_row_field(row, "table_name"))
                if schema and real_table:
                    schemas_by_table[real_table].append(schema)
            for real_table, schemas in schemas_by_table.items():
                if norm_default_schema and norm_default_schema in schemas:
                    matched[norm_default_schema].add(real_table)
                else:
                    for schema in schemas:
                        matched[schema].add(real_table)

    return {catalog: {schema: sorted(tables) for schema, tables in matched.items()}} if matched else {}


def load_schema_maps_broad(
    spark: Any,
    *,
    default_catalog: str = "",
    default_schema: str = "",
    skip_catalog: str = "",
    skip_schema: str = "",
) -> Tuple[Dict[str, Set[str]], Dict[str, Dict[str, str]], Dict[str, str]]:
    """Load full information_schema for default catalog or system.information_schema."""
    if default_catalog:
        validate_uc_ident(default_catalog, "default_catalog")
        if default_schema:
            validate_uc_ident(default_schema, "default_schema")
        columns_tbl = f"`{default_catalog}`.information_schema.columns"
        tables_tbl = f"`{default_catalog}`.information_schema.tables"
        columns_sql = (
            f"SELECT table_catalog, table_schema, table_name, column_name, data_type FROM {columns_tbl} "
            f"WHERE table_schema != 'information_schema'"
        )
        tables_sql = (
            f"SELECT table_catalog, table_schema, table_name, table_type FROM {tables_tbl} "
            f"WHERE table_schema != 'information_schema'"
        )
        if default_schema:
            columns_sql += f" AND table_schema = '{default_schema}'"
            tables_sql += f" AND table_schema = '{default_schema}'"
        scope_label = default_catalog
    else:
        if default_schema:
            validate_uc_ident(default_schema, "default_schema")
        columns_sql = (
            "SELECT table_catalog, table_schema, table_name, column_name, data_type "
            "FROM system.information_schema.columns "
            "WHERE table_schema != 'information_schema'"
        )
        tables_sql = (
            "SELECT table_catalog, table_schema, table_name, table_type "
            "FROM system.information_schema.tables "
            "WHERE table_schema != 'information_schema'"
        )
        if default_schema:
            columns_sql += f" AND table_schema = '{default_schema}'"
            tables_sql += f" AND table_schema = '{default_schema}'"
        scope_label = "system"

    columns_sql = _append_skip_namespace_filter(columns_sql, skip_catalog=skip_catalog, skip_schema=skip_schema)
    tables_sql = _append_skip_namespace_filter(tables_sql, skip_catalog=skip_catalog, skip_schema=skip_schema)
    col_map, col_types = column_metadata_maps_from_information_schema_rows(spark.sql(columns_sql).collect())
    table_types = table_type_map_from_information_schema_rows(spark.sql(tables_sql).collect())
    logger.info(
        "UC qualify metadata (broad %s): objects=%d base_tables=%d",
        scope_label,
        len(col_map),
        sum(1 for tt in table_types.values() if tt == "BASE TABLE"),
    )
    return col_map, col_types, table_types


def load_schema_maps_for_observed(
    spark: Any,
    observed_fqns: Iterable[str],
    *,
    default_schema: str = "",
    skip_catalog: str = "",
    skip_schema: str = "",
) -> Tuple[Dict[str, Set[str]], Dict[str, Dict[str, str]], Dict[str, str]]:
    """Load information_schema only for observed catalog.schema.table names."""
    grouped = group_observed_fqns_by_catalog_schema(observed_fqns)
    col_map, col_types, table_types = _collect_schema_rows_for_grouped_tables(
        spark,
        grouped,
        skip_catalog=skip_catalog,
        skip_schema=skip_schema,
    )

    unresolved_by_catalog: Dict[str, Set[str]] = defaultdict(set)
    for catalog, schemas in grouped.items():
        for _schema, tables in schemas.items():
            for table in tables:
                if not any(fqn.endswith(f".{table}") for fqn in table_types):
                    unresolved_by_catalog[catalog].add(table)

    fallback_col_map: Dict[str, Set[str]] = {}
    fallback_col_types: Dict[str, Dict[str, str]] = {}
    fallback_table_types: Dict[str, str] = {}
    for catalog, unresolved_tables in unresolved_by_catalog.items():
        fallback_grouped = _table_name_fallback_group(
            spark,
            catalog,
            unresolved_tables,
            default_schema=default_schema,
            skip_catalog=skip_catalog,
            skip_schema=skip_schema,
            use_like=False,
        )
        if not fallback_grouped:
            continue
        batch_cols, batch_types, batch_table_types = _collect_schema_rows_for_grouped_tables(
            spark,
            fallback_grouped,
            skip_catalog=skip_catalog,
            skip_schema=skip_schema,
        )
        _merge_column_maps(fallback_col_map, fallback_col_types, batch_cols, batch_types)
        fallback_table_types.update(batch_table_types)

    _merge_column_maps(col_map, col_types, fallback_col_map, fallback_col_types)
    table_types.update(fallback_table_types)

    logger.info(
        "UC qualify metadata (observed subset): objects=%d base_tables=%d fallback_objects=%d",
        len(col_map),
        sum(1 for tt in table_types.values() if tt == "BASE TABLE"),
        len(fallback_table_types),
    )
    return col_map, col_types, table_types


def resolve_schema_maps(
    spark: Any,
    observed_fqns: Iterable[str],
    *,
    metadata_scope_mode: str = "observed",
    metadata_observed_fallback_max: int = 50000,
    default_catalog: str = "",
    default_schema: str = "",
    skip_catalog: str = "",
    skip_schema: str = "",
) -> Tuple[Dict[str, Set[str]], Dict[str, Dict[str, str]], Dict[str, str], str]:
    """Return (column_map, column_types, table_types, mode_used)."""
    filtered = filter_observed_fqns(
        observed_fqns,
        default_catalog=default_catalog,
        default_schema=default_schema,
        skip_catalog=skip_catalog,
        skip_schema=skip_schema,
    )
    mode = (metadata_scope_mode or "observed").strip().lower()
    if mode == "observed" and default_catalog:
        col_map, col_types, table_types = load_schema_maps_broad(
            spark,
            default_catalog=default_catalog,
            default_schema=default_schema,
            skip_catalog=skip_catalog,
            skip_schema=skip_schema,
        )
        return col_map, col_types, table_types, "broad_catalog_scope"
    use_broad = should_use_broad_metadata(
        metadata_scope_mode=metadata_scope_mode,
        observed_object_count=len(filtered),
        fallback_max_objects=metadata_observed_fallback_max,
    )
    if use_broad:
        col_map, col_types, table_types = load_schema_maps_broad(
            spark,
            default_catalog=default_catalog,
            default_schema=default_schema,
            skip_catalog=skip_catalog,
            skip_schema=skip_schema,
        )
        return col_map, col_types, table_types, "broad"
    col_map, col_types, table_types = load_schema_maps_for_observed(
        spark,
        filtered,
        default_schema=default_schema,
        skip_catalog=skip_catalog,
        skip_schema=skip_schema,
    )
    if not col_map and not table_types:
        logger.warning("Observed metadata scope resolved zero objects; falling back to broad metadata scope.")
        col_map, col_types, table_types = load_schema_maps_broad(
            spark,
            default_catalog=default_catalog,
            default_schema=default_schema,
            skip_catalog=skip_catalog,
            skip_schema=skip_schema,
        )
        return col_map, col_types, table_types, "broad_after_empty_observed"
    return col_map, col_types, table_types, "observed"
