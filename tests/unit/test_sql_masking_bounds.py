"""Masking cost bounds and nested block comments.

Parsed masking is quadratic on quote-heavy valid SQL, so text over MAX_PARSED_MASK_CHARS takes the regex
path. Every worst case below must finish under the bound at 10K, 50K and 200K characters, including the
final tokenizer check. A nested block comment fails closed.
"""

import time

import pytest

from src.sql_masking import (
    MASK_FAILED_PLACEHOLDER,
    MAX_PARSED_MASK_CHARS,
    mask_sql,
    mask_text_literals,
)

BOUND_SECONDS = 0.5
SIZES = (10_000, 50_000, 200_000)


def _quote_flood(n):
    return "'" * n


def _empty_literal_select(n):
    return ("SELECT " + ", ".join(["''"] * (n // 4)) + " FROM t")[:n]


def _dot_leading(n):
    return ".1" * (n // 2)


def _dot_leading_select(n):
    return ("SELECT " + ".5 + " * (n // 5) + "1 FROM t")[:n]


def _many_joins(n):
    joins = "".join(f" JOIN t{i} ON t{i}.a = t0.a" for i in range(1, n // 35))
    return ("SELECT * FROM t0" + joins)[:n]


def _escaped_quotes(n):
    return "'a''" * (n // 4)


def _nested_block_open(n):
    return "/* /* " * (n // 6) + "*/"


WORST_CASES = {
    "quote flood": _quote_flood,
    "empty literal select": _empty_literal_select,
    "dot leading": _dot_leading,
    "dot leading select": _dot_leading_select,
    "many joins": _many_joins,
    "escaped quotes": _escaped_quotes,
    "nested block open": _nested_block_open,
}


@pytest.mark.timing
@pytest.mark.parametrize("size", SIZES)
@pytest.mark.parametrize("name", sorted(WORST_CASES))
def test_mask_sql_stays_under_the_bound(name, size):
    text = WORST_CASES[name](size)
    assert len(text) <= size
    started = time.perf_counter()
    masked = mask_sql(text)
    elapsed = time.perf_counter() - started
    assert elapsed < BOUND_SECONDS, f"{name} at {size} chars took {elapsed:.3f}s"
    assert isinstance(masked, str)


@pytest.mark.timing
@pytest.mark.parametrize("size", SIZES)
@pytest.mark.parametrize("name", sorted(WORST_CASES))
def test_mask_text_literals_stays_under_the_bound(name, size):
    text = WORST_CASES[name](size)
    started = time.perf_counter()
    mask_text_literals(text)
    assert time.perf_counter() - started < BOUND_SECONDS


@pytest.mark.timing
def test_quote_flood_at_50k_masks_to_a_single_placeholder_quickly():
    started = time.perf_counter()
    assert mask_sql("'" * 50_000) == "?"
    assert time.perf_counter() - started < BOUND_SECONDS


def test_long_valid_sql_takes_the_regex_path_and_keeps_its_literals_masked():
    sql = "SELECT a FROM t WHERE " + " AND ".join(f"c{i} = 'v{i}'" for i in range(400))
    assert len(sql) > MAX_PARSED_MASK_CHARS
    masked = mask_sql(sql)
    assert masked == mask_text_literals(sql)
    assert "v1" not in masked and "'" not in masked


def test_short_valid_sql_still_uses_the_parser_normalization():
    # Below the threshold the parser path keeps its normalized form (uppercase keywords, ``:?`` placeholders).
    assert mask_sql("select a from t where b = 'x'") == "SELECT a FROM t WHERE b = :?"


def test_nested_block_comment_does_not_leak_the_text_after_it():
    sql = "SELECT a FROM t WHERE ((( /* a /* b */ cust_SECRET4455 acct 4455667788 */"
    for masked in (mask_sql(sql), mask_text_literals(sql)):
        assert "cust_SECRET4455" not in masked
        assert "4455667788" not in masked
        assert masked == MASK_FAILED_PLACEHOLDER


def test_single_block_comment_is_still_dropped_not_failed():
    assert mask_text_literals("SELECT /* note */ a FROM t") == "SELECT   a FROM t"
