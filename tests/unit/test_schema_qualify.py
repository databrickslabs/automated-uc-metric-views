"""Schema-driven qualify via DictSchemaProvider."""

from src.ast_parser import parse_query
from src.schema_provider import (
    DictSchemaProvider,
    column_metadata_maps_from_information_schema_rows,
    table_type_map_from_information_schema_rows,
)


def test_column_metadata_maps_from_information_schema_rows():
    rows = [
        {
            "table_catalog": "MAIN",
            "table_schema": "sales",
            "table_name": "orders",
            "column_name": "id",
        },
        {
            "table_catalog": "MAIN",
            "table_schema": "information_schema",
            "table_name": "tables",
            "column_name": "x",
        },
    ]
    m = column_metadata_maps_from_information_schema_rows(rows)[0]
    assert "main.sales.orders" in m
    assert "id" in m["main.sales.orders"]
    assert len(m) == 1


def test_column_metadata_maps_multiple_catalogs_like_system_information_schema():
    """system.information_schema.columns returns table_catalog per row; FQNs must stay distinct."""
    rows = [
        {
            "table_catalog": "main",
            "table_schema": "s1",
            "table_name": "t",
            "column_name": "a",
        },
        {
            "table_catalog": "other_cat",
            "table_schema": "s1",
            "table_name": "t",
            "column_name": "b",
        },
    ]
    m = column_metadata_maps_from_information_schema_rows(rows)[0]
    assert m["main.s1.t"] == {"a"}
    assert m["other_cat.s1.t"] == {"b"}


def test_parse_with_schema_provider_runs():
    sql = "SELECT id FROM cat.sch.orders"
    prov = DictSchemaProvider({"cat.sch.orders": {"id", "region"}})
    pq = parse_query(sql, schema_provider=prov)
    assert pq.ast is not None
    assert pq.parse_method == "sqlglot"


def test_parse_without_schema_still_works():
    pq = parse_query("SELECT 1 AS x")
    assert pq.ast is not None


def test_table_type_map_from_information_schema_rows():
    rows = [
        {
            "table_catalog": "MAIN",
            "table_schema": "sales",
            "table_name": "orders",
            "table_type": "BASE TABLE",
        },
        {
            "table_catalog": "MAIN",
            "table_schema": "sales",
            "table_name": "orders_v",
            "table_type": "VIEW",
        },
        {
            "table_catalog": "MAIN",
            "table_schema": "information_schema",
            "table_name": "tables",
            "table_type": "VIEW",
        },
    ]
    m = table_type_map_from_information_schema_rows(rows)
    assert m["main.sales.orders"] == "BASE TABLE"
    assert m["main.sales.orders_v"] == "VIEW"
    assert "main.information_schema.tables" not in m


def test_table_type_map_normalizes_uc_physical_table_types():
    rows = [
        {
            "table_catalog": "MAIN",
            "table_schema": "sales",
            "table_name": "orders",
            "table_type": "MANAGED",
        },
        {
            "table_catalog": "MAIN",
            "table_schema": "sales",
            "table_name": "line_items",
            "table_type": "EXTERNAL",
        },
        {
            "table_catalog": "MAIN",
            "table_schema": "sales",
            "table_name": "orders_v",
            "table_type": "VIEW",
        },
    ]
    m = table_type_map_from_information_schema_rows(rows)
    assert m["main.sales.orders"] == "BASE TABLE"
    assert m["main.sales.line_items"] == "BASE TABLE"
    assert m["main.sales.orders_v"] == "VIEW"
