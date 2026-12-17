"""Databricks aggregate emission for mined measure tokens."""

import pytest

from src.databricks_sql_emit import (
    emit_aggregate_star,
    emit_aggregate_with_args,
    validate_emitted_measure_exprs,
    validate_no_legacy_countif_in_expr,
)
from src.metric_view_generator import _build_skeleton, build_compile_probe_sql


@pytest.mark.parametrize(
    "func_u,expected",
    [
        ("COUNT", "COUNT(1)"),
        ("COUNTIF", "count_if(TRUE)"),
        ("SUM", "SUM(1)"),
        ("AVG", "AVG(1)"),
        ("MIN", "MIN(1)"),
        ("MAX", "MAX(1)"),
        ("APPROX_COUNT_DISTINCT", "APPROX_COUNT_DISTINCT(1)"),
    ],
)
def test_emit_aggregate_star_spine_funcs(func_u, expected):
    assert emit_aggregate_star(func_u) == expected


@pytest.mark.parametrize(
    "measure,expected",
    [
        ("COUNTIF,*", "count_if(TRUE)"),
        ("COUNTIF,spilled_local_bytes", "count_if(spilled_local_bytes IS NOT NULL)"),
        ("COUNT,*", "COUNT(1)"),
        ("SUM,cat.sch.t.amount", "SUM(amount)"),
        ("APPROX_COUNT_DISTINCT,cat.sch.t.id", "APPROX_COUNT_DISTINCT(id)"),
    ],
)
def test_emit_aggregate_with_args_table(measure, expected):
    from src.metric_view_generator import _measure_to_expr

    assert _measure_to_expr(measure, {}) == expected


def test_compile_probe_sql_no_countif_token():
    """Probe SQL uses count_if, not COUNTIF, which does not resolve."""
    sk = _build_skeleton(
        primary_source="ofer_ohana_catalog.riskifed.query_history_metrics_view",
        spine_joins=[],
        spine_dims=["warehouse_name"],
        spine_measures=["COUNTIF,*", "COUNTIF,spilled_local_bytes", "SUM,usage_bytes"],
        derived_expressions={},
        comment="probe test",
    )
    sql = build_compile_probe_sql(sk)
    assert sql is not None
    assert "count_if" in sql
    assert "COUNTIF(" not in sql


def test_validate_no_legacy_countif_warns(caplog):
    import logging

    caplog.set_level(logging.WARNING)
    validate_no_legacy_countif_in_expr("COUNTIF(x)", context="test")
    assert any("COUNTIF" in r.message for r in caplog.records)


def test_validate_emitted_measure_exprs_clean():
    validate_emitted_measure_exprs(["count_if(TRUE)", "SUM(a)"])  # no exception


def test_emit_aggregate_with_args_rejects_multi_arg_sum():
    with pytest.raises(ValueError):
        emit_aggregate_with_args("SUM", ["a", "b"])


def test_emit_aggregate_with_args_rejects_multi_arg_countif():
    with pytest.raises(ValueError):
        emit_aggregate_with_args("COUNTIF", ["a", "b"])
