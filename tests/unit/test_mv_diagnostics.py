"""Unit tests for MV diagnostics builder and persistence helpers."""

from src.mv_diagnostics import (
    CATALOG_UNAVAILABLE,
    DDL_OR_PROBE_FAILED,
    DISCONNECTED_MEASURE_SOURCES,
    FIELDS_DROPPED_DURING_BINDING,
    LINEAGE_LOW_COVERAGE,
    LINEAGE_PARSE_FAILED,
    NO_EXAMPLE_SQL,
    NO_FIELDS_AFTER_BINDING,
    NON_BASE_SOURCE_OBJECT,
    UNKNOWN_SOURCE_OBJECT,
    build_diagnostics_ddl_failure,
    build_diagnostics_from_generate_result,
    diagnostics_row_for_insert,
    should_persist_diagnostics,
)


def test_build_diagnostics_empty_mv_error():
    d = build_diagnostics_from_generate_result(
        measure_count=0,
        dimension_count=0,
        spine_measure_count=2,
        spine_dimension_count=1,
    )
    assert d["failure_code"] == NO_FIELDS_AFTER_BINDING
    assert d["severity"] == "error"
    assert len(d["hints"]) >= 1


def test_build_diagnostics_no_example_sql_warning():
    d = build_diagnostics_from_generate_result(
        example_sql_snapshot="",
        measure_count=2,
        dimension_count=1,
    )
    assert d["failure_code"] == NO_EXAMPLE_SQL
    assert d["severity"] == "warning"


def test_build_diagnostics_lineage_parse_warning():
    d = build_diagnostics_from_generate_result(
        example_sql_snapshot="SELECT 1",
        lineage_graph_present=False,
        parse_errors=["syntax error"],
        measure_count=1,
        dimension_count=0,
    )
    assert d["failure_code"] == LINEAGE_PARSE_FAILED


def test_build_diagnostics_lineage_low_coverage():
    d = build_diagnostics_from_generate_result(
        example_sql_snapshot="SELECT 1",
        lineage_graph_present=True,
        lineage_coverage=0,
        spine_measure_count=2,
        spine_dimension_count=0,
        measure_count=2,
        dimension_count=0,
    )
    assert d["failure_code"] == LINEAGE_LOW_COVERAGE


def test_build_diagnostics_catalog_unavailable_warning():
    d = build_diagnostics_from_generate_result(
        example_sql_snapshot="SELECT 1",
        lineage_graph_present=True,
        lineage_coverage=3,
        catalog_attempted=True,
        catalog_columns_non_empty=False,
        measure_count=1,
        dimension_count=0,
    )
    assert d["failure_code"] == CATALOG_UNAVAILABLE


def test_build_diagnostics_removed_fields_can_fail_hard():
    d = build_diagnostics_from_generate_result(
        example_sql_snapshot="SELECT a FROM t",
        lineage_graph_present=True,
        lineage_coverage=3,
        removed_unbound_fields=["measure:x=SUM(a)"],
        catalog_attempted=True,
        catalog_columns_non_empty=True,
        measure_count=1,
        dimension_count=1,
        spine_measure_count=2,
        spine_dimension_count=1,
        chosen_source="cat.sch.t",
        derived_expressions={"a+b": "a + b"},
        expression_ast_sql={"a+b": "a + b"},
        fail_on_removed_fields=True,
    )
    assert d["failure_code"] == FIELDS_DROPPED_DURING_BINDING
    assert d["severity"] == "error"
    assert d["technical"]["chosen_source"] == "cat.sch.t"
    assert d["technical"]["removed_unbound_fields"]


def test_build_diagnostics_disconnected_measure_sources_error():
    d = build_diagnostics_from_generate_result(
        example_sql_snapshot="SELECT 1",
        catalog_attempted=True,
        catalog_columns_non_empty=True,
        measure_count=4,
        dimension_count=0,
        spine_measure_count=4,
        spine_dimension_count=0,
        disconnected_measure_sources=[
            "tpcds.sf_10000.catalog_sales",
            "tpcds.sf_10000.store_sales",
            "tpcds.sf_10000.web_sales",
        ],
    )
    assert d["failure_code"] == DISCONNECTED_MEASURE_SOURCES
    assert d["severity"] == "error"
    assert d["technical"]["disconnected_measure_sources"] == [
        "tpcds.sf_10000.catalog_sales",
        "tpcds.sf_10000.store_sales",
        "tpcds.sf_10000.web_sales",
    ]


def test_build_diagnostics_non_base_source_object_error():
    d = build_diagnostics_from_generate_result(
        non_base_source_objects=["cat.sch.orders_f"],
        source_object_types={"cat.sch.orders_f": "FOREIGN"},
        catalog_required=True,
    )
    assert d["failure_code"] == NON_BASE_SOURCE_OBJECT
    assert d["severity"] == "error"


def test_build_diagnostics_unknown_source_object_error_when_catalog_required():
    d = build_diagnostics_from_generate_result(
        unknown_source_objects=["cat.sch.missing"],
        source_object_resolution_trace={
            "cat.sch.missing": {
                "cache_hit": False,
                "cache_table_type": None,
                "information_schema_hit": False,
                "information_schema_table_type": None,
                "fallback_probe_hit": False,
                "fallback_probe_table_type": None,
                "fallback_probe_error": "not found",
                "final_table_type": None,
            }
        },
        catalog_required=True,
    )
    assert d["failure_code"] == UNKNOWN_SOURCE_OBJECT
    assert d["severity"] == "error"
    trace = d["technical"]["source_object_resolution_trace"]["cat.sch.missing"]
    assert trace["information_schema_hit"] is False
    assert trace["fallback_probe_error"] == "not found"


def test_should_persist_error():
    assert should_persist_diagnostics({"severity": "error", "failure_code": NO_FIELDS_AFTER_BINDING})


def test_should_persist_removed_fields():
    assert should_persist_diagnostics({"severity": "ok", "technical": {"removed_unbound_fields": ["measure:x=SUM(a)"]}})


def test_should_not_persist_clean_ok():
    assert not should_persist_diagnostics(
        {
            "severity": "ok",
            "failure_code": None,
            "technical": {"lineage_coverage": 5},
        }
    )


def test_diagnostics_row_for_insert_tuple_order():
    diag = {
        "failure_code": "TEST",
        "user_summary": "summary",
        "hints": ["a", "b"],
        "technical": {"k": 1},
    }
    row = diagnostics_row_for_insert(
        diag,
        stage="GENERATE",
        group_id="g1",
        mv_status_id=42,
        candidate_id=None,
        example_sql_snapshot="SELECT 1",
        created_by="u@x.com",
    )
    assert row[0] == "g1"
    assert row[1] == 42
    assert row[3] == "GENERATE"
    assert row[4] == "TEST"


def test_build_diagnostics_no_fields_left_after_catalog_removals_lists_the_removed_fields():
    d = build_diagnostics_from_generate_result(
        removed_unbound_fields=["measure:a=SUM(x)"],
        example_sql_snapshot="SELECT x FROM t",
        measure_count=0,
        dimension_count=0,
    )
    assert d["failure_code"] == NO_FIELDS_AFTER_BINDING
    assert "removed_unbound_fields" in d["technical"]


def test_build_diagnostics_ddl_failure():
    d = build_diagnostics_ddl_failure("Parse error near VIEW", compile_probe_sql="SELECT 1")
    assert d["failure_code"] == DDL_OR_PROBE_FAILED
    assert "Parse error" in d["technical"]["error_message"]
