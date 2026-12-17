from src.metric_view_generator import resolve_spine_table_types
from src.mv_diagnostics import NON_BASE_SOURCE_OBJECT, UNKNOWN_SOURCE_OBJECT
from src.source_object_metadata import (
    BASE_TABLE_ONLY,
    NO_SOURCE_OBJECTS,
    classify_source_objects,
    extract_source_objects_from_features,
    is_metric_view_source_type,
    normalize_source_object_table_type,
    source_object_matches_scope,
    source_object_matches_skip_scope,
    split_source_objects_by_scope,
    split_source_objects_by_skip_scope,
)


def test_extract_source_objects_from_features_keeps_only_fqns():
    features = [
        "J:table(cat.sch.orders)",
        "J:table(q)",
        "G:dim(region)",
        "J:table(cat.sch.customers)",
    ]
    assert extract_source_objects_from_features(features) == [
        "cat.sch.customers",
        "cat.sch.orders",
    ]


def test_classify_source_objects_accepts_base_tables():
    out = classify_source_objects(
        ["cat.sch.orders"],
        {"cat.sch.orders": "BASE TABLE"},
    )
    assert out["status"] == BASE_TABLE_ONLY
    assert not out["non_base_source_objects"]
    assert not out["unknown_source_objects"]


def test_classify_source_objects_accepts_uc_physical_table_aliases():
    for table_type in ("MANAGED", "EXTERNAL"):
        out = classify_source_objects(
            ["cat.sch.orders"],
            {"cat.sch.orders": table_type},
        )
        assert out["status"] == BASE_TABLE_ONLY
        assert out["table_types"]["cat.sch.orders"] == "BASE TABLE"


def test_normalize_source_object_table_type_keeps_views_non_base():
    assert normalize_source_object_table_type("managed") == "BASE TABLE"
    assert normalize_source_object_table_type("EXTERNAL") == "BASE TABLE"
    assert normalize_source_object_table_type("VIEW") == "VIEW"


def test_source_object_matches_scope_requires_exact_catalog_schema_pair():
    assert source_object_matches_scope(
        "demo_catalog.racing.telemetry",
        default_catalog="demo_catalog",
        default_schema="racing",
    )
    assert not source_object_matches_scope(
        "demo_catalog.other.telemetry",
        default_catalog="demo_catalog",
        default_schema="racing",
    )
    assert source_object_matches_scope(
        "system.billing.usage",
        default_catalog="demo_catalog",
        default_schema="racing",
    )


def test_source_object_matches_scope_allows_any_schema_when_only_catalog_is_set():
    assert source_object_matches_scope(
        "demo_catalog.racing.telemetry",
        default_catalog="demo_catalog",
    )
    assert source_object_matches_scope(
        "demo_catalog.other.telemetry",
        default_catalog="demo_catalog",
    )
    assert not source_object_matches_scope(
        "other_catalog.racing.telemetry",
        default_catalog="demo_catalog",
    )


def test_split_source_objects_by_scope_allows_everything_when_scope_is_empty():
    in_scope, out_of_scope = split_source_objects_by_scope(
        ["demo_catalog.racing.telemetry", "system.billing.usage"],
    )
    assert in_scope == ["demo_catalog.racing.telemetry", "system.billing.usage"]
    assert out_of_scope == []


def test_source_object_matches_skip_scope_uses_same_catalog_schema_rules():
    assert source_object_matches_skip_scope(
        "main.analytics.generated_mv",
        skip_catalog="main",
        skip_schema="analytics",
    )
    assert not source_object_matches_skip_scope(
        "main.other.generated_mv",
        skip_catalog="main",
        skip_schema="analytics",
    )


def test_split_source_objects_by_skip_scope_partitions_skipped_tables():
    skipped, kept = split_source_objects_by_skip_scope(
        ["main.analytics.generated_mv", "main.sales.orders", "system.billing.usage"],
        skip_catalog="main",
        skip_schema="analytics",
    )
    assert skipped == ["main.analytics.generated_mv"]
    assert kept == ["main.sales.orders", "system.billing.usage"]


def test_classify_source_objects_flags_unsupported_source_types():
    out = classify_source_objects(
        ["cat.sch.orders_f"],
        {"cat.sch.orders_f": "FOREIGN_TABLE"},
    )
    assert out["status"] == NON_BASE_SOURCE_OBJECT
    assert out["non_base_source_objects"] == ["cat.sch.orders_f"]
    assert out["metric_view_source_eligible"] is True


def test_metric_view_source_eligibility_accepts_uc_table_like_assets():
    for table_type in (
        "VIEW",
        "MATERIALIZED_VIEW",
        "MATERIALIZED VIEW",
        "STREAMING_TABLE",
        "FOREIGN TABLE",
        "MANAGED",
        "EXTERNAL",
    ):
        assert is_metric_view_source_type(table_type), table_type


def test_metric_views_are_not_eligible_sources():
    # A metric view is already served: it is never a source, so a statement that reads one is not mined.
    assert not is_metric_view_source_type("METRIC_VIEW")
    assert not is_metric_view_source_type("METRIC VIEW")
    out = classify_source_objects(["cat.sch.sales_mv"], {"cat.sch.sales_mv": "METRIC_VIEW"})
    assert out["metric_view_source_eligible"] is False
    assert out["non_base_source_objects"] == ["cat.sch.sales_mv"]


def test_metric_view_source_eligibility_rejects_unknown_sources():
    out = classify_source_objects(["cat.sch.missing"], {})
    assert out["status"] == UNKNOWN_SOURCE_OBJECT
    assert out["metric_view_source_eligible"] is False


def test_classify_source_objects_flags_unknown_tables():
    out = classify_source_objects(["cat.sch.missing"], {})
    assert out["status"] == UNKNOWN_SOURCE_OBJECT
    assert out["unknown_source_objects"] == ["cat.sch.missing"]


def test_classify_source_objects_trusts_system_tables_without_metadata():
    out = classify_source_objects(["system.billing.usage"], {})
    assert out["status"] == BASE_TABLE_ONLY
    assert out["table_types"]["system.billing.usage"] == "BASE TABLE"
    assert out["metric_view_source_eligible"] is True


def test_classify_source_objects_handles_empty_list():
    out = classify_source_objects([], {})
    assert out["status"] == NO_SOURCE_OBJECTS


class _FakeExecutor:
    def __init__(self):
        self.last_sql = ""

    def execute(self, sql, wait_timeout="30s", row_limit=10000, on_poll=None):
        self.last_sql = sql
        return {
            "result": {
                "data_array": [
                    ["main", "sales", "orders", "MANAGED"],
                    ["main", "sales", "orders_v", "VIEW"],
                ]
            }
        }


def test_resolve_spine_table_types_uses_cache_and_executor():
    executor = _FakeExecutor()
    trace = {}
    out = resolve_spine_table_types(
        executor,
        ["main.sales.orders", "main.sales.orders_v"],
        cached_table_types={"main.sales.scoped_only": "BASE TABLE"},
        resolution_trace_out=trace,
    )
    assert out["main.sales.orders"] == "BASE TABLE"
    assert out["main.sales.orders_v"] == "VIEW"
    assert trace["main.sales.scoped_only"]["cache_hit"] is True
    assert trace["main.sales.orders"]["information_schema_hit"] is True
    assert "system.information_schema.tables" in executor.last_sql


class _FallbackProbeExecutor:
    def __init__(self):
        self.last_sql = ""
        self.seen_sql = []

    def execute(self, sql, wait_timeout="30s", row_limit=10000, on_poll=None):
        self.last_sql = sql
        self.seen_sql.append(sql)
        if "system.information_schema.tables" in sql:
            return {"result": {"data_array": []}}
        if "DESCRIBE TABLE EXTENDED" in sql and "tpcds" in sql:
            return {
                "result": {
                    "data_array": [
                        ["# Detailed Table Information", "", ""],
                        ["Type", "MANAGED", ""],
                    ]
                }
            }
        raise RuntimeError("unexpected SQL")


def test_resolve_spine_table_types_fallback_probe_recovers_valid_uc_table():
    executor = _FallbackProbeExecutor()
    trace = {}
    out = resolve_spine_table_types(
        executor,
        ["tpcds.sf_10000.catalog_sales"],
        resolution_trace_out=trace,
    )
    assert out["tpcds.sf_10000.catalog_sales"] == "BASE TABLE"
    assert trace["tpcds.sf_10000.catalog_sales"]["information_schema_hit"] is False
    assert trace["tpcds.sf_10000.catalog_sales"]["fallback_probe_hit"] is True
    assert trace["tpcds.sf_10000.catalog_sales"]["final_table_type"] == "BASE TABLE"
    assert any("DESCRIBE TABLE EXTENDED" in sql for sql in executor.seen_sql)


class _MissingEverywhereExecutor:
    def execute(self, sql, wait_timeout="30s", row_limit=10000, on_poll=None):
        if "system.information_schema.tables" in sql:
            return {"result": {"data_array": []}}
        if "DESCRIBE TABLE EXTENDED" in sql:
            raise RuntimeError("not found")
        raise RuntimeError("unexpected SQL")


def test_resolve_spine_table_types_trace_marks_full_miss():
    executor = _MissingEverywhereExecutor()
    trace = {}
    out = resolve_spine_table_types(
        executor,
        ["cat.sch.missing"],
        resolution_trace_out=trace,
    )
    assert out == {}
    row = trace["cat.sch.missing"]
    assert row["cache_hit"] is False
    assert row["information_schema_hit"] is False
    assert row["fallback_probe_hit"] is False
    assert row["fallback_probe_error"] == "not found"


def test_classify_source_objects_accepts_fallback_resolved_tpcds_table():
    executor = _FallbackProbeExecutor()
    trace = {}
    out = resolve_spine_table_types(
        executor,
        ["tpcds.sf_10000.catalog_sales"],
        resolution_trace_out=trace,
    )
    classified = classify_source_objects(["tpcds.sf_10000.catalog_sales"], out)
    assert classified["status"] == BASE_TABLE_ONLY
