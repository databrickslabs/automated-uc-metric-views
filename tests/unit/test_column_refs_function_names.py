"""Binding validation reads column references from field expressions: a function name is never a column.

NULLIF is a function, not a column, so a composed ratio such as MEASURE(a) / NULLIF(MEASURE(b), 0) (the
usual divide-by-zero guard) is kept by binding validation.
"""

import pytest

from src.metric_view_generator import _extract_column_refs


@pytest.mark.parametrize(
    "expr, expected",
    [
        ("SUM(x) / NULLIF(SUM(y), 0)", ["x", "y"]),
        ("NVL(a, 0) + IFNULL(b, 0)", ["a", "b"]),
        ("GREATEST(o.a, o.b) - LEAST(o.a, o.b)", ["o.a", "o.b", "o.a", "o.b"]),
        ("year(o_orderdate)", ["o_orderdate"]),
        ("DATE_FORMAT(ts, 'yyyy')", ["ts"]),
    ],
)
def test_function_names_are_not_column_references(expr, expected):
    assert _extract_column_refs(expr) == expected


def test_a_column_named_like_a_function_is_still_a_reference():
    # Only a name followed by "(" is a call; the same word used as a column stays a reference.
    assert _extract_column_refs("SUM(year)") == ["year"]
