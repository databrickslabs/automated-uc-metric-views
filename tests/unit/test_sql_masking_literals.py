"""Literal masking covers Spark numeric suffixes, exponents, leading-dot decimals, escaped strings,
and the regex fallback for text that does not parse."""

import re
import time

import pytest

from src import sql_masking
from src.ast_parser import parse_query
from src.sql_masking import MASK_FAILED_PLACEHOLDER, MAX_MASK_INPUT_CHARS, mask_sql, mask_text_literals


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT 10L FROM (x", "SELECT ? FROM (x"),
        ("SELECT 10S, 10Y FROM t", "SELECT ?, ? FROM t"),
        ("SELECT 1e10 FROM t", "SELECT ? FROM t"),
        ("SELECT 1E-3, 2.5e+4 FROM t", "SELECT ?, ? FROM t"),
        ("SELECT 1.5BD, 1.5D, 1.5F FROM t", "SELECT ?, ?, ? FROM t"),
        ("SELECT .5 FROM t", "SELECT ? FROM t"),
        ("SELECT 0xFF, X'48656C' FROM t", "SELECT ?, ? FROM t"),
    ],
)
def test_numeric_forms_are_masked(sql, expected):
    assert mask_text_literals(sql) == expected


def test_identifiers_with_digits_keep_their_names():
    assert mask_text_literals("SELECT col1, t2.amount FROM t2") == "SELECT col1, t2.amount FROM t2"


def test_escaped_string_with_an_unbalanced_paren_is_fully_masked():
    sql = "SELECT * FROM t WHERE (name = 'o\\' or name = Bobby Tables' AND (x"
    masked = mask_text_literals(sql)
    assert "Bobby" not in masked and "Tables" not in masked
    assert masked == "SELECT * FROM t WHERE (name = ? AND (x"


def test_doubled_quotes_and_double_quoted_strings_are_masked():
    assert mask_text_literals("SELECT 'it''s', \"Bob\"\"s\" FROM t") == "SELECT ?, ? FROM t"
    assert mask_text_literals('SELECT "a\\"b" FROM t') == "SELECT ? FROM t"


def test_unterminated_string_runs_to_the_end_of_the_text():
    assert mask_text_literals("SELECT 'secret 42 FROM t") == "SELECT ?"


def test_mask_sql_falls_back_to_the_literal_mask_when_parsing_fails():
    # Does not parse: the regex mask applies to the original text.
    assert mask_sql("SELECT 10L FROM (") == "SELECT ? FROM ("
    masked = mask_sql("WHERE name = 'o\\' or name = Bobby Tables' AND (")
    assert "Bobby" not in masked
    assert masked.endswith("AND (")


def test_mask_sql_keeps_the_parser_output_for_parseable_sql():
    assert mask_sql("SELECT a FROM t WHERE b = 'customer-42' AND c > 10") == (
        mask_sql("SELECT a FROM t WHERE b = 'other' AND c > 99")
    )
    assert "customer-42" not in mask_sql("SELECT a FROM t WHERE b = 'customer-42'")


# --- Fail-closed masking -------------------------------------------------------

MB = 1_000_000


@pytest.mark.parametrize(
    "sql, leaked",
    [
        ("SELECT a FROM t WHERE b = r'secret_raw'", "secret_raw"),
        ("SELECT a FROM t WHERE name RLIKE r'^acct_9981'", "acct_9981"),
        ("SELECT a FROM t -- acct 4455667788\nWHERE b = 1", "4455667788"),
        ("SELECT a FROM t -- don't\nWHERE b = 'secret_val' AND (c", "secret_val"),
        ("SELECT $$secret_dollar$$ AS a FROM t", "secret_dollar"),
        ("SELECT $tag$secret_tagged$tag$ AS a FROM t", "secret_tagged"),
        ("SELECT X'53454352' AS a FROM t", "53454352"),
        ("SELECT 0xDEADBEEF AS a FROM t", "DEADBEEF"),
        ("SELECT 'café 北京' AS a FROM t", "北京"),
        ("SELECT 'naïve' AS a FROM t", "naïve"),
        ("SELECT 'secret' AS a FROM t /* acct 4455667788 */ WHERE (x", "4455667788"),
        ("SELECT N'secret_national' AS a FROM t", "secret_national"),
    ],
)
def test_no_literal_survives_either_masking_path(sql, leaked):
    for masked in (mask_sql(sql), mask_text_literals(sql)):
        assert leaked not in masked


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 10L AS a FROM t",
        "SELECT 1.5BD AS a FROM t",
        "SELECT 1e10 AS a FROM t",
        "SELECT a FROM t WHERE x = .5",
    ],
)
def test_numeric_literal_forms_leave_no_digits_on_either_path(sql):
    for masked in (mask_sql(sql), mask_text_literals(sql)):
        assert not re.search(r"\d", masked), masked


def test_comments_are_removed_and_quotes_inside_them_do_not_open_strings():
    masked = mask_text_literals("SELECT a FROM t -- don't\nWHERE b = 'secret_val' AND (c")
    assert "secret_val" not in masked and "don" not in masked
    assert masked == "SELECT a FROM t  \nWHERE b = ? AND (c"


def test_block_comment_is_removed_before_masking():
    masked = mask_text_literals("SELECT 1 /* it's secret */ FROM t")
    assert "secret" not in masked and "it's" not in masked
    assert masked.split() == ["SELECT", "?", "FROM", "t"]


def test_parsed_path_drops_comments_from_the_normalized_form():
    parsed = parse_query("SELECT a FROM t -- acct 4455667788\nWHERE b = 1", qualify_schema=False)
    assert parsed.parse_method == "sqlglot"
    assert "acct" not in parsed.normalized_sql and "4455667788" not in parsed.normalized_sql


def test_raw_string_with_escapes_is_one_string():
    assert mask_text_literals(r"SELECT r'a\' AND secret' AS x FROM t") == "SELECT ? AS x FROM t"


def test_literal_tokens_still_report_the_string_and_its_unescaped_form():
    tokens = sql_masking.literal_tokens("SELECT 'O\\'Brien', \"Acme Corp\"")
    assert {"O'Brien", "O\\'Brien", "Acme Corp"} <= tokens


@pytest.mark.parametrize(
    "name, text",
    [
        ("digit run then word char", "1" * MB + "a"),
        ("digit dot pairs", "1." * (MB // 2)),
        ("long single-quote run", "'" * MB),
        ("long double-quote run", '"' * MB),
        ("escaped quote run", "'\\" * (MB // 2)),
        ("alternating string and digits", "'a'1" * (MB // 4)),
        ("dollar openers", "$a$" * (MB // 3)),
        ("unterminated block comments", "/*" * (MB // 2)),
        ("hex openers", "x'" * (MB // 2)),
        ("leading-dot digits", ".1" * (MB // 2)),
    ],
)
@pytest.mark.timing
def test_number_regex_is_linear_on_adversarial_megabyte_input(name, text):
    started = time.perf_counter()
    sql_masking._NUMBER_LITERAL.sub("?", text)
    assert time.perf_counter() - started < 0.5, name


@pytest.mark.timing
@pytest.mark.parametrize("name, text", [("quote run", "'" * MB), ("alternating", "'a'1" * (MB // 4))])
def test_mask_returns_within_budget_on_megabyte_input(name, text):
    started = time.perf_counter()
    masked = mask_text_literals(text)
    assert time.perf_counter() - started < 0.5, name
    assert masked == MASK_FAILED_PLACEHOLDER


@pytest.mark.timing
def test_mask_at_the_size_cap_stays_within_budget():
    text = "'a'1" * (MAX_MASK_INPUT_CHARS // 4 - 1)
    started = time.perf_counter()
    masked = mask_text_literals(text)
    assert time.perf_counter() - started < 0.5
    assert "a" not in masked


def test_input_over_the_cap_returns_the_placeholder_on_both_paths():
    text = "SELECT 'x' FROM t -- " + "a" * MAX_MASK_INPUT_CHARS
    assert mask_text_literals(text) == MASK_FAILED_PLACEHOLDER
    assert mask_sql(text) == MASK_FAILED_PLACEHOLDER


def test_final_check_returns_the_placeholder_when_a_number_survives(monkeypatch):
    # Masking that misses a number must not pass: the tokenizer finds a NUMBER token and the text is hidden.
    monkeypatch.setattr(sql_masking, "_NUMBER_LITERAL", re.compile(r"(?!)"))
    assert mask_text_literals("SELECT 10 FROM t") == MASK_FAILED_PLACEHOLDER


def test_final_check_returns_the_placeholder_when_tokenizing_raises(monkeypatch):
    class _Broken:
        def tokenize(self, sql):
            raise ValueError("tokenizer failure")

    monkeypatch.setattr(sql_masking, "Databricks", _Broken)
    assert mask_text_literals("SELECT a FROM t") == MASK_FAILED_PLACEHOLDER


def test_final_check_applies_to_the_parsed_path(monkeypatch):
    monkeypatch.setattr(sql_masking, "_passes_final_check", lambda masked: False)
    assert mask_sql("SELECT a FROM t WHERE b = 'x'") == MASK_FAILED_PLACEHOLDER
