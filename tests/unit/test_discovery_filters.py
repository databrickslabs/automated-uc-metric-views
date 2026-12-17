"""Discovery never mines the app's own compile probes, statements run by the app principal, or metric view reads.

The notebook applies these rules on lower(statement_text) and on the principal list; the constants and helpers
below are the shipped inputs to those filters."""

from __future__ import annotations

import re

from src.ast_parser import parse_query
from src.discovery_filters import (
    APP_PROBE_COMMENT,
    METRIC_VIEW_CALL_REGEX,
    discovery_excluded_principals,
)
from src.metric_view_generator import build_compile_probe_sql
from src.source_object_metadata import is_metric_view_source_type
from src.spjg_extractor import extract_spjg

DOC = {
    "source": "aumv_e2e_catalog.e2e_src.orders",
    "joins": [
        {
            "name": "customer",
            "source": "aumv_e2e_catalog.e2e_src.customer",
            "on": "source.o_custkey = customer.c_custkey",
        }
    ],
    "dimensions": [{"name": "o_orderpriority", "expr": "o_orderpriority"}],
    "measures": [{"name": "distinct_customers", "expr": "COUNT(DISTINCT o_custkey)"}],
}
APP_PRINCIPAL = "11111111-2222-3333-4444-555555555555"


def _probe():
    probe = build_compile_probe_sql(DOC)
    assert probe is not None
    return probe


def _probe_marked(statement_text):
    """Mirrors the notebook filter: lower(statement_text) contains APP_PROBE_COMMENT."""
    return APP_PROBE_COMMENT in str(statement_text).lower()


def _calls_metric_view(statement_text):
    """Mirrors the notebook filter: lower(statement_text) rlike METRIC_VIEW_CALL_REGEX."""
    return re.search(METRIC_VIEW_CALL_REGEX, str(statement_text).lower()) is not None


def test_probe_carries_the_marker_and_the_filter_excludes_it():
    probe = _probe()
    assert probe.startswith(APP_PROBE_COMMENT)
    assert _probe_marked(probe)


def test_probe_yields_no_group_by_feature_when_mined():
    profile = extract_spjg(parse_query(_probe()))
    assert not [f for f in profile.feature_vector if f.startswith("G:")]


def test_probe_marker_is_matched_case_insensitively_on_raw_text():
    assert _probe_marked("/* AUMV:PROBE */ SELECT 1")
    assert not _probe_marked("SELECT o_orderpriority FROM orders GROUP BY 1")


def test_app_principal_statements_are_excluded_regardless_of_case():
    assert discovery_excluded_principals(None, APP_PRINCIPAL.upper()) == [APP_PRINCIPAL.lower()]


def test_human_and_empty_principal_statements_are_kept():
    assert "analyst@example.com" not in discovery_excluded_principals(None, APP_PRINCIPAL)
    assert discovery_excluded_principals(None, "") == []


def test_measure_and_agg_calls_are_metric_view_statements():
    # Plain aggregates and identifiers that only contain the words are not metric view calls.
    assert _calls_metric_view("SELECT region, MEASURE(total_amount) FROM main.metric_views.sales_mv GROUP BY region")
    assert _calls_metric_view("select region, agg (total) from main.metric_views.sales_mv group by region")
    assert _calls_metric_view("SELECT AGG(x) FROM t")
    assert not _calls_metric_view("SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region")
    assert not _calls_metric_view("SELECT string_agg(region) FROM main.sales.orders")
    assert not _calls_metric_view("SELECT measure_id FROM main.sales.orders")


def test_metric_view_source_types_are_never_eligible_sources():
    assert not is_metric_view_source_type("METRIC_VIEW")
    assert not is_metric_view_source_type("metric view")
    assert is_metric_view_source_type("BASE TABLE")
    assert is_metric_view_source_type("VIEW")


def test_metric_view_regex_is_the_one_the_notebook_passes_to_rlike():
    import re

    from src.discovery_filters import METRIC_VIEW_CALL_REGEX

    # Spark rlike runs on lower(statement_text); the Python form is case-insensitive through (?i).
    pattern = re.compile(METRIC_VIEW_CALL_REGEX)
    assert pattern.search("select measure (x) from t")
    assert not pattern.search("select remeasure_total from t")
