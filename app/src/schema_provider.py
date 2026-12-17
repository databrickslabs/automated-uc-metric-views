"""
Optional UC schema for sqlglot qualify() - resolves ambiguous columns without heuristics.

Use MockSchemaProvider in tests; implement warehouse-backed providers by batching
information_schema.columns (catalog / schema filters) into the nested dict format
sqlglot expects.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, Iterable, Optional, Set, Tuple

from .source_object_metadata import normalize_source_object_table_type


def _row_field(row: Any, key: str) -> Any:
    """Read a column from a Spark Row, dict, or Connect row (no ``.get`` - not supported on all Row types)."""
    if isinstance(row, dict):
        return row.get(key)
    as_dict = getattr(row, "asDict", None)
    if callable(as_dict):
        try:
            d = as_dict()
            if isinstance(d, dict):
                return d.get(key)
        except Exception:  # noqa: BLE001 - falls back to item and attribute access
            pass
    try:
        return row[key]
    except (KeyError, IndexError, TypeError, ValueError):
        pass
    try:
        return getattr(row, key)
    except AttributeError:
        pass
    return None


def _normalized_uc_table_parts(row: Any) -> Tuple[str, str, str]:
    tc = str(_row_field(row, "table_catalog") or "").strip().lower()
    ts = str(_row_field(row, "table_schema") or "").strip().lower()
    tn = str(_row_field(row, "table_name") or "").strip().lower()
    return tc, ts, tn


def column_metadata_maps_from_information_schema_rows(
    rows: Iterable[Any],
) -> Tuple[Dict[str, Set[str]], Dict[str, Dict[str, str]]]:
    """Build column-name and column-type maps from information_schema rows."""
    out: Dict[str, Set[str]] = {}
    out_types: Dict[str, Dict[str, str]] = {}
    for r in rows:
        tc, ts, tn = _normalized_uc_table_parts(r)
        cn = str(_row_field(r, "column_name") or "").strip().lower()
        dt = str(_row_field(r, "data_type") or "").strip().lower()
        if not (tc and ts and tn and cn):
            continue
        if ts == "information_schema":
            continue
        fqn = f"{tc}.{ts}.{tn}"
        out.setdefault(fqn, set()).add(cn)
        if dt:
            out_types.setdefault(fqn, {})[cn] = dt
    return out, out_types


def table_type_map_from_information_schema_rows(
    rows: Iterable[Any],
) -> Dict[str, str]:
    """Build ``catalog.schema.table -> table_type`` from information_schema.tables rows."""
    out: Dict[str, str] = {}
    for r in rows:
        tc, ts, tn = _normalized_uc_table_parts(r)
        tt = normalize_source_object_table_type(_row_field(r, "table_type") or "")
        if not (tc and ts and tn):
            continue
        if ts == "information_schema":
            continue
        if tt:
            out[f"{tc}.{ts}.{tn}"] = tt
    return out


class SchemaProvider(ABC):
    """Maps fully-qualified table names to column name sets."""

    @abstractmethod
    def columns_for_table(self, fqn: str) -> Set[str]:
        """Return column names for ``fqn`` (``catalog.schema.table``)."""


class DictSchemaProvider(SchemaProvider):
    """In-memory provider from ``fqn -> {col, ...}``."""

    def __init__(self, tables: Dict[str, Set[str]]):
        self._tables = {k.lower(): v for k, v in tables.items()}

    def columns_for_table(self, fqn: str) -> Set[str]:
        return set(self._tables.get(fqn.lower(), ()))


def sqlglot_nested_schema(provider: DictSchemaProvider) -> dict:
    """Build ``{catalog: {schema: {table: {col: type}}}}`` for sqlglot qualify()."""
    nested: dict = {}
    for fqn_lower, cols in provider._tables.items():
        parts = fqn_lower.split(".")
        if len(parts) != 3:
            continue
        cat, sch, tbl = parts
        nested.setdefault(cat, {}).setdefault(sch, {})[tbl] = {c: "VARCHAR" for c in cols}
    return nested


def nested_schema_from_provider(provider: Optional[SchemaProvider]) -> dict:
    """Return sqlglot schema dict, or empty dict."""
    if provider is None:
        return {}
    if isinstance(provider, DictSchemaProvider):
        return sqlglot_nested_schema(provider)
    return {}
