"""Structured MV generation failure codes, user hints, and technical payloads."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

# --- Failure codes (API / Lakebase contract) --------------------------------

LINEAGE_PARSE_FAILED = "LINEAGE_PARSE_FAILED"
LINEAGE_LOW_COVERAGE = "LINEAGE_LOW_COVERAGE"
CATALOG_UNAVAILABLE = "CATALOG_UNAVAILABLE"
NON_BASE_SOURCE_OBJECT = "NON_BASE_SOURCE_OBJECT"
UNKNOWN_SOURCE_OBJECT = "UNKNOWN_SOURCE_OBJECT"
NO_FIELDS_AFTER_BINDING = "NO_FIELDS_AFTER_BINDING"
FIELDS_DROPPED_DURING_BINDING = "FIELDS_DROPPED_DURING_BINDING"
DDL_OR_PROBE_FAILED = "DDL_OR_PROBE_FAILED"
NO_EXAMPLE_SQL = "NO_EXAMPLE_SQL"
DISCONNECTED_MEASURE_SOURCES = "DISCONNECTED_MEASURE_SOURCES"

_SEVERITY_OK = "ok"
_SEVERITY_WARNING = "warning"
_SEVERITY_ERROR = "error"


def _hints_lineage_parse() -> List[str]:
    return [
        "Ensure the stored example query is valid SQL for your warehouse dialect.",
        "Include the same tables and columns in the SELECT list as appear in measures and dimensions.",
        "Prefer qualified aliases (e.g. u.usage_usd) so lineage can bind columns to tables.",
    ]


def _hints_catalog() -> List[str]:
    return [
        "Verify the SQL warehouse can read information_schema.columns for your catalogs and schemas.",
        "Verify the SQL warehouse can read system.information_schema.tables to classify source objects.",
        "Check grants: SELECT on system tables may be required for column metadata.",
        "Confirm table names use the correct catalog.schema.table form in discovery.",
    ]


def _hints_source_objects() -> List[str]:
    return [
        "Use base tables, views, materialized views or streaming tables as sources; foreign tables and metric views are not supported.",
        "Check system.information_schema.tables for the source object and its table_type.",
        "If the object is missing from information_schema.tables, verify Unity Catalog privileges and catalog/schema filters.",
        "Review the source-object resolution trace (cache, information_schema, fallback probe) to see which metadata source failed.",
    ]


def _hints_binding() -> List[str]:
    return [
        "Reference queries should expose the same columns as the merged measures and dimensions.",
        "Align example SQL with the merged group: same joins and column names as in the pattern.",
        "Reduce merged patterns to a single consistent grain if columns conflict across queries.",
    ]


def _hints_mining_quality() -> List[str]:
    return [
        "Split discovery groups so each candidate uses a single fact table or a consistent star-schema grain.",
        "Prefer representative example SQL from the member query that best matches the selected dimensions and measures.",
        "Review merge support thresholds if low-support dimensions are being dropped from otherwise coherent groups.",
    ]


def _hints_ddl() -> List[str]:
    return [
        "Review the DDL and compile-probe SQL for syntax or type errors.",
        "Check Unity Catalog permissions on the target schema for CREATE VIEW WITH METRICS.",
    ]


def build_diagnostics_from_generate_result(
    *,
    example_sql_snapshot: str = "",
    lineage_graph_present: bool = False,
    parse_errors: Optional[List[str]] = None,
    lineage_coverage: int = 0,
    removed_unbound_fields: Optional[List[str]] = None,
    catalog_attempted: bool = False,
    catalog_columns_non_empty: bool = False,
    measure_count: int = 0,
    dimension_count: int = 0,
    spine_measure_count: int = 0,
    spine_dimension_count: int = 0,
    chosen_source: str = "",
    derived_expressions: Optional[Dict[str, str]] = None,
    expression_ast_sql: Optional[Dict[str, str]] = None,
    non_base_source_objects: Optional[List[str]] = None,
    unknown_source_objects: Optional[List[str]] = None,
    source_object_types: Optional[Dict[str, str]] = None,
    source_object_resolution_trace: Optional[Dict[str, Dict[str, Any]]] = None,
    missing_catalog_tables: Optional[List[str]] = None,
    disconnected_measure_sources: Optional[List[str]] = None,
    catalog_required: bool = False,
    fail_on_removed_fields: bool = False,
) -> Dict[str, Any]:
    """Build diagnostics dict after MetricViewGenerator.generate() (additive API field)."""
    parse_errors = parse_errors or []
    removed_unbound_fields = removed_unbound_fields or []
    derived_expressions = derived_expressions or {}
    expression_ast_sql = expression_ast_sql or {}
    non_base_source_objects = non_base_source_objects or []
    unknown_source_objects = unknown_source_objects or []
    source_object_types = source_object_types or {}
    source_object_resolution_trace = source_object_resolution_trace or {}
    missing_catalog_tables = missing_catalog_tables or []
    disconnected_measure_sources = disconnected_measure_sources or []

    derived_preview = {str(k)[:200]: str(v)[:1000] for i, (k, v) in enumerate(derived_expressions.items()) if i < 50}
    ast_preview = {str(k)[:200]: str(v)[:1000] for i, (k, v) in enumerate(expression_ast_sql.items()) if i < 50}

    resolution_trace_preview = {
        str(k)[:200]: {
            "cache_hit": bool(v.get("cache_hit")),
            "cache_table_type": v.get("cache_table_type"),
            "information_schema_hit": bool(v.get("information_schema_hit")),
            "information_schema_table_type": v.get("information_schema_table_type"),
            "fallback_probe_hit": bool(v.get("fallback_probe_hit")),
            "fallback_probe_table_type": v.get("fallback_probe_table_type"),
            "fallback_probe_error": v.get("fallback_probe_error"),
            "final_table_type": v.get("final_table_type"),
        }
        for i, (k, v) in enumerate(source_object_resolution_trace.items())
        if i < 50
    }

    technical: Dict[str, Any] = {
        "lineage_coverage": lineage_coverage,
        "lineage_parse_failures": parse_errors[:10] if parse_errors else None,
        "removed_unbound_fields": removed_unbound_fields[:50] if removed_unbound_fields else None,
        "catalog_attempted": catalog_attempted,
        "catalog_columns_resolved": catalog_columns_non_empty,
        "measure_count": measure_count,
        "dimension_count": dimension_count,
        "spine_measure_count": spine_measure_count,
        "spine_dimension_count": spine_dimension_count,
        "chosen_source": chosen_source or None,
        "derived_expressions_preview": derived_preview or None,
        "expression_ast_sql_preview": ast_preview or None,
        "non_base_source_objects": non_base_source_objects[:50] if non_base_source_objects else None,
        "unknown_source_objects": unknown_source_objects[:50] if unknown_source_objects else None,
        "source_object_types": (
            {str(k)[:200]: str(v)[:100] for i, (k, v) in enumerate(source_object_types.items()) if i < 50} or None
        ),
        "source_object_resolution_trace": resolution_trace_preview or None,
        "missing_catalog_tables": missing_catalog_tables[:50] if missing_catalog_tables else None,
        "disconnected_measure_sources": disconnected_measure_sources[:50] if disconnected_measure_sources else None,
        "example_sql_preview": (example_sql_snapshot[:2000] if example_sql_snapshot else None),
    }

    failure_code: Optional[str] = None
    severity = _SEVERITY_OK
    user_summary = "Metric view YAML generated successfully."
    hints: List[str] = []

    if non_base_source_objects:
        failure_code = NON_BASE_SOURCE_OBJECT
        severity = _SEVERITY_ERROR
        user_summary = "One or more source objects are foreign tables or metric views; generation was rejected."
        hints = _hints_source_objects()
    elif unknown_source_objects:
        failure_code = UNKNOWN_SOURCE_OBJECT
        severity = _SEVERITY_ERROR if catalog_required else _SEVERITY_WARNING
        user_summary = "One or more source objects could not be resolved in information_schema.tables; " + (
            "generation was rejected." if catalog_required else "generation may be incomplete."
        )
        hints = _hints_source_objects()
    elif missing_catalog_tables and catalog_required:
        failure_code = CATALOG_UNAVAILABLE
        severity = _SEVERITY_ERROR
        user_summary = "Could not load column metadata for all source tables; generation was rejected."
        hints = _hints_catalog()
    elif disconnected_measure_sources:
        failure_code = DISCONNECTED_MEASURE_SOURCES
        severity = _SEVERITY_ERROR
        user_summary = (
            "The merged group has no stable dimensions and its measures resolve to multiple source tables; "
            "generation was rejected because discovery likely merged incompatible query shapes."
        )
        hints = list(dict.fromkeys(_hints_binding() + _hints_mining_quality()))
    elif measure_count == 0 and dimension_count == 0:
        failure_code = NO_FIELDS_AFTER_BINDING
        severity = _SEVERITY_ERROR
        user_summary = "No dimensions or measures remain after validation; the metric view would be empty."
        hints = _hints_binding()
    elif not example_sql_snapshot.strip():
        failure_code = NO_EXAMPLE_SQL
        severity = _SEVERITY_WARNING
        user_summary = "No example SQL was stored for this group; lineage-based binding is limited."
        hints = _hints_lineage_parse()
    elif parse_errors and not lineage_graph_present:
        failure_code = LINEAGE_PARSE_FAILED
        severity = _SEVERITY_WARNING
        user_summary = "Example SQL could not be parsed; column lineage may be incomplete."
        hints = _hints_lineage_parse()
    elif lineage_graph_present and lineage_coverage == 0 and (spine_measure_count + spine_dimension_count) > 0:
        failure_code = LINEAGE_LOW_COVERAGE
        severity = _SEVERITY_WARNING
        user_summary = "Few or no spine column tokens resolved via lineage; prefer clearer example SQL."
        hints = _hints_lineage_parse()

    if catalog_attempted and not catalog_columns_non_empty:
        if failure_code is None:
            failure_code = CATALOG_UNAVAILABLE
            severity = _SEVERITY_WARNING
            user_summary = "Could not load column metadata from the catalog; validation used lineage only."
            hints = _hints_catalog()
        else:
            hints = hints + _hints_catalog()

    if removed_unbound_fields and failure_code != NO_FIELDS_AFTER_BINDING:
        if fail_on_removed_fields:
            failure_code = FIELDS_DROPPED_DURING_BINDING
            severity = _SEVERITY_ERROR
            user_summary = (
                f"{len(removed_unbound_fields)} field(s) were dropped during binding validation; "
                "generation was rejected to preserve rewrite coverage."
            )
        else:
            if severity == _SEVERITY_OK:
                severity = _SEVERITY_WARNING
            if not failure_code:
                user_summary = (
                    f"{len(removed_unbound_fields)} field(s) removed as unbound; "
                    "review reference queries and catalog column names."
                )
        hints = list(dict.fromkeys(hints + _hints_binding()))

    out: Dict[str, Any] = {
        "failure_code": failure_code,
        "severity": severity,
        "user_summary": user_summary,
        "hints": hints,
        "technical": technical,
    }
    return out


def build_diagnostics_ddl_failure(
    error_message: str,
    *,
    compile_probe_sql: Optional[str] = None,
) -> Dict[str, Any]:
    """Warehouse rejected DDL or compile probe."""
    tech: Dict[str, Any] = {"error_message": (error_message or "")[:4000]}
    if compile_probe_sql:
        tech["compile_probe_sql_preview"] = compile_probe_sql[:2000]
    return {
        "failure_code": DDL_OR_PROBE_FAILED,
        "severity": _SEVERITY_ERROR,
        "user_summary": "Warehouse rejected the metric view DDL or compile probe.",
        "hints": _hints_ddl(),
        "technical": tech,
    }


def diagnostics_row_for_insert(
    diagnostics: Dict[str, Any],
    *,
    stage: str,
    group_id: Optional[str],
    mv_status_id: Optional[int],
    candidate_id: Optional[int],
    example_sql_snapshot: Optional[str],
    created_by: str,
) -> tuple:
    """Tuple matching INSERT columns for mv_generation_diagnostics."""
    return (
        group_id,
        mv_status_id,
        candidate_id,
        stage,
        diagnostics.get("failure_code") or "UNKNOWN",
        diagnostics.get("user_summary"),
        json.dumps(diagnostics.get("hints") or []),
        json.dumps(diagnostics.get("technical") or {}),
        (example_sql_snapshot or "")[:8000] if example_sql_snapshot else None,
        created_by or None,
    )


def should_persist_diagnostics(diagnostics: Dict[str, Any]) -> bool:
    """Persist on error or warning with actionable content."""
    sev = diagnostics.get("severity")
    if sev == _SEVERITY_ERROR:
        return True
    if sev == _SEVERITY_WARNING and diagnostics.get("failure_code"):
        return True
    if diagnostics.get("technical", {}).get("removed_unbound_fields"):
        return True
    return False
