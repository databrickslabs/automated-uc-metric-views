"""Worker-side parse: the measure token key is installed in the worker, missing keys fail closed, and the
run-level parse error guard holds. The notebook UDF is a thin wrapper around src.parse_worker."""

import pytest

from src import measure_tokens, parse_worker
from src.measure_tokens import (
    MeasureTokenKeyMissing,
    clear_measure_token_key,
    derived_measure_token,
    measure_token_key_is_set,
    set_measure_token_key,
)
from src.parse_worker import (
    PARSE_ERROR_RATE_LIMIT,
    ParseErrorRateExceeded,
    check_parse_error_rate,
    parse_error_rate,
    parse_statement_batch,
)

# Derived token (SUM of an expression), composed token (SUM / COUNT) and a join: the shapes that need the key.
KEYED_SQL = (
    "SELECT o.o_custkey, SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue, "
    "SUM(o.o_totalprice) / COUNT(*) AS aov "
    "FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY o.o_custkey"
)


@pytest.fixture
def restore_token_key():
    """conftest installs one session key. Tests here clear or replace it, so put it back afterwards."""
    saved = measure_tokens._TOKEN_KEY
    yield
    measure_tokens._TOKEN_KEY = saved


def _row(df, index=0):
    return df.iloc[index].to_dict()


def test_worker_installs_key_from_argument_in_fresh_state(restore_token_key):
    clear_measure_token_key()
    assert not measure_token_key_is_set()

    df = parse_statement_batch([KEYED_SQL], token_key="worker-test-key")

    assert measure_token_key_is_set()
    row = _row(df)
    assert row["parse_method"] != "error"
    assert row["features_json"] not in ("[]", "", None)
    assert row["complexity"] >= 2.0


def test_derived_and_compose_tokens_survive_in_worker(restore_token_key):
    clear_measure_token_key()
    df = parse_statement_batch([KEYED_SQL], token_key="worker-test-key")
    row = _row(df)
    features = row["features_json"]
    assert "#" in features, "derived or compose tokens should carry the keyed digest"
    assert row["parse_method"] != "error"


def test_same_key_gives_same_tokens_as_driver(restore_token_key):
    """A worker computes the same features the driver (app, adoption) computes under the same key."""
    import json

    from src.ast_parser import parse_query
    from src.spjg_extractor import extract_spjg

    set_measure_token_key("driver-and-worker-key")
    driver_features = sorted(extract_spjg(parse_query(KEYED_SQL)).feature_vector)

    clear_measure_token_key()
    df = parse_statement_batch([KEYED_SQL], token_key="driver-and-worker-key")
    assert _row(df)["features_json"] == json.dumps(driver_features)


def test_missing_key_raises_and_is_not_swallowed(restore_token_key):
    clear_measure_token_key()
    with pytest.raises(MeasureTokenKeyMissing):
        parse_statement_batch([KEYED_SQL], token_key=None)


def test_missing_key_does_not_reuse_an_earlier_key(restore_token_key):
    """A reused process must not keep computing under the key of an earlier batch."""
    parse_statement_batch([KEYED_SQL], token_key="earlier-key")
    with pytest.raises(MeasureTokenKeyMissing):
        parse_statement_batch([KEYED_SQL], token_key="")


def test_keyed_digest_without_key_raises_dedicated_error(restore_token_key):
    clear_measure_token_key()
    with pytest.raises(MeasureTokenKeyMissing):
        derived_measure_token(["a"], "a * 2")


def test_missing_key_error_is_a_runtime_error_for_legacy_callers(restore_token_key):
    clear_measure_token_key()
    with pytest.raises(RuntimeError):
        derived_measure_token(["a"], "a * 2")


def test_failing_statement_is_recorded_as_parse_error_not_raised(restore_token_key):
    """A statement the parser cannot handle (a NULL statement_text here) is one error row, not a batch failure."""
    clear_measure_token_key()
    df = parse_statement_batch([None], token_key="worker-test-key")
    row = _row(df)
    assert row["parse_method"] == "error"
    assert row["features_json"] == "[]"


def test_batch_keeps_one_row_per_statement_in_order(restore_token_key):
    df = parse_statement_batch([KEYED_SQL, None, KEYED_SQL], token_key="worker-test-key")
    assert list(df["parse_method"])[1] == "error"
    assert list(df.columns) == list(parse_worker.PARSE_RESULT_COLUMNS)
    assert len(df) == 3


def test_parse_error_rate_limit_is_a_module_constant():
    assert PARSE_ERROR_RATE_LIMIT == 0.20


def test_parse_error_rate_handles_empty_input():
    assert parse_error_rate(0, 0) == 0.0
    assert parse_error_rate(None, None) == 0.0


def test_parse_error_rate_guard_passes_at_the_limit():
    assert check_parse_error_rate(20, 100) == pytest.approx(0.20)


def test_parse_error_rate_guard_fails_above_the_limit():
    with pytest.raises(ParseErrorRateExceeded) as excinfo:
        check_parse_error_rate(21, 100)
    message = str(excinfo.value)
    assert "21 of 100" in message
    assert "failed to parse" in message


def test_parse_error_rate_guard_respects_a_custom_limit():
    assert check_parse_error_rate(5, 100, limit=0.05) == pytest.approx(0.05)
    with pytest.raises(ParseErrorRateExceeded):
        check_parse_error_rate(6, 100, limit=0.05)
