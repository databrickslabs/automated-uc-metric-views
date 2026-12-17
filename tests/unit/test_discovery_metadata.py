"""Tests for subset-aware discovery metadata helpers."""

from src.discovery_metadata import (
    extract_table_fqns_from_sql,
    filter_observed_fqns,
    group_observed_fqns_by_catalog_schema,
    should_use_broad_metadata,
)


def test_group_observed_fqns_by_catalog_schema():
    grouped = group_observed_fqns_by_catalog_schema(["tpcds.sales.orders", "tpcds.sales.customers", "main.other.t"])
    assert grouped["tpcds"]["sales"] == ["customers", "orders"]
    assert grouped["main"]["other"] == ["t"]


def test_filter_observed_fqns_respects_default_catalog_and_skip():
    observed = [
        "tpcds.sales.orders",
        "system.billing.usage",
        "other.sales.orders",
    ]
    filtered = filter_observed_fqns(
        observed,
        default_catalog="tpcds",
        skip_catalog="system",
    )
    assert filtered == ["tpcds.sales.orders"]


def test_should_use_broad_metadata_modes():
    assert should_use_broad_metadata(
        metadata_scope_mode="broad",
        observed_object_count=10,
        fallback_max_objects=100,
    )
    assert should_use_broad_metadata(
        metadata_scope_mode="observed",
        observed_object_count=0,
        fallback_max_objects=100,
    )
    assert should_use_broad_metadata(
        metadata_scope_mode="observed",
        observed_object_count=101,
        fallback_max_objects=100,
    )
    assert not should_use_broad_metadata(
        metadata_scope_mode="observed",
        observed_object_count=50,
        fallback_max_objects=100,
    )


def test_extract_table_fqns_from_sql_with_defaults():
    sql = "SELECT * FROM orders o JOIN customers c ON o.id = c.id"
    fqns = extract_table_fqns_from_sql(
        sql,
        default_catalog="tpcds",
        default_schema="sales",
    )
    assert "tpcds.sales.orders" in fqns
    assert "tpcds.sales.customers" in fqns
