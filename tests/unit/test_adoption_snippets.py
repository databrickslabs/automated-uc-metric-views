"""Snippet verification in the adoption job: selection, cache key and hit/miss, the per-view cap, guard
refusals, ORIGINAL_FAN_OUT and NOT_COVERED never executed, merge into top_legacy, and masking.

The check is injected, so these tests never touch Spark. The notebook passes run_equivalence.
"""

from datetime import datetime

import pytest

from src.adoption import (
    SNIPPET_VERIFICATIONS_TABLE,
    TOP_LEGACY,
    VERIFY_EXECUTION_CAP,
    classify_legacy_statements,
    legacy_coverage_features,
    migration_summary,
    ranked_legacy,
    snippet_cache_key,
    snippet_guard_refusal,
    snippet_verifications_ddl,
    verify_top_snippets,
)
from src.mv_query_rewriter import ORIGINAL_FAN_OUT, REWRITTEN
from src.validation_engine import ERROR, MATCH, MISMATCH

MV = "main.metric_views.sales_mv"
DDL = "CREATE VIEW main.metric_views.sales_mv WITH METRICS LANGUAGE YAML AS $$ version: 1.1 $$"
SOURCES = ["main.sales.orders"]
VERIFIED_AT = "2026-10-24T09:00:00"

FIELD_MAP = {
    "region": {"kind": "dimension", "name": "region", "expr": "region"},
    "SUM,amount": {"kind": "measure", "name": "total_amount", "expr": "SUM(amount)"},
}
FAN_OUT_MAP = {
    **FIELD_MAP,
    "SUM,o_totalprice": {
        "kind": "measure",
        "name": "total_price",
        "expr": "SUM(o_totalprice)",
        "owner_table": "main.sales.orders",
    },
}
SCOPE = {
    "source": "main.sales.orders",
    "joins": [
        {
            "name": "lineitem",
            "table": "main.sales.lineitem",
            "parent": "main.sales.orders",
            "cardinality": "one_to_many",
            "on": [["main.sales.orders", "o_orderkey", "main.sales.lineitem", "l_orderkey"]],
            "complex": False,
        }
    ],
}
FAN_OUT_SQL = (
    "SELECT o.region, SUM(o.o_totalprice) AS t FROM main.sales.orders o "
    "JOIN main.sales.lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY o.region"
)


def _entry(sql, *, count, outcome=REWRITTEN, rewritten="SELECT region, MEASURE(total_amount) FROM " + MV, reason=None):
    return {
        "count": count,
        "consumers": {"job": count},
        "original_sql": sql,
        "rewritten_sql": rewritten if outcome in (REWRITTEN, ORIGINAL_FAN_OUT) else None,
        "rewrite_outcome": outcome,
        "rewrite_reason": reason,
    }


def _passing_check(calls):
    def check(original_sql, rewritten_sql):
        calls.append((original_sql, rewritten_sql))
        return {"outcome": MATCH, "reason": None}

    return check


def _verify(by_fp, *, calls=None, cached=None, check=None, cap=VERIFY_EXECUTION_CAP, view_ddl=DDL):
    calls = [] if calls is None else calls
    return verify_top_snippets(
        by_fp,
        mv_name=MV,
        source_tables=SOURCES,
        view_ddl=view_ddl,
        cached=cached or {},
        check=check or _passing_check(calls),
        verified_at=VERIFIED_AT,
        cap=cap,
    )


# ---------------------------------------------------------------------------
# Selection and the cache key
# ---------------------------------------------------------------------------


def test_ranked_legacy_takes_the_most_frequent_top_entries_in_order():
    by_fp = {f"fp{i}": _entry(f"SELECT {i} FROM main.sales.orders", count=i) for i in range(1, 8)}
    ranked = ranked_legacy(by_fp)
    assert [fp for fp, _ in ranked] == ["fp7", "fp6", "fp5", "fp4", "fp3"]
    assert len(ranked) == TOP_LEGACY == 5


def test_cache_key_is_stable_and_covers_the_unmasked_text():
    sql = "SELECT region FROM main.sales.orders WHERE region = 'north'"
    key = snippet_cache_key(sql, view_ddl=DDL, rewritten_sql="R1")
    assert key == snippet_cache_key(sql, view_ddl=DDL, rewritten_sql="R1")
    assert all(len(part) == 64 and int(part, 16) >= 0 for part in key)
    # A different literal is a different legacy text, so it gets its own verification.
    assert snippet_cache_key(sql.replace("north", "south"), view_ddl=DDL, rewritten_sql="R1")[0] != key[0]


def test_cache_key_changes_when_the_view_or_the_rewrite_changes():
    sql = "SELECT region FROM main.sales.orders"
    base = snippet_cache_key(sql, view_ddl=DDL, rewritten_sql="R1")
    assert snippet_cache_key(sql, view_ddl=DDL + " -- changed", rewritten_sql="R1")[1] != base[1]
    assert snippet_cache_key(sql, view_ddl=DDL, rewritten_sql="R2")[1] != base[1]
    # The legacy-text hash does not move with the view.
    assert snippet_cache_key(sql, view_ddl=DDL + " -- changed", rewritten_sql="R1")[0] == base[0]


def test_ddl_creates_the_cache_table_with_the_unique_key_and_no_row_value_columns():
    ddl = snippet_verifications_ddl("automated_uc_metric_views")
    assert ddl.startswith(f"CREATE TABLE IF NOT EXISTS automated_uc_metric_views.{SNIPPET_VERIFICATIONS_TABLE} (")
    for column in (
        "PRIMARY KEY (mv_status_id, sql_hash, ddl_hash)",
        "mv_status_id INTEGER NOT NULL",
        "sql_hash VARCHAR(64)",
        "ddl_hash VARCHAR(64)",
        "outcome VARCHAR(40)",
        "reason TEXT",
        "verified_at TIMESTAMP",
    ):
        assert column in ddl
    assert "SERIAL" not in ddl and "(id " not in ddl  # no sequence: the job identity inserts rows
    assert "sample" not in ddl and "rows" not in ddl.lower().replace("row_limit", "")


def test_ddl_refuses_an_unsafe_schema_name():
    with pytest.raises(ValueError):
        snippet_verifications_ddl("main; DROP TABLE x")


# ---------------------------------------------------------------------------
# Hit and miss, the cap, and what is executed
# ---------------------------------------------------------------------------


def test_a_cache_miss_runs_the_check_once_with_the_unmasked_sql_and_returns_a_row():
    sql = "SELECT region, SUM(amount) FROM main.sales.orders WHERE region = 'north' GROUP BY region"
    calls = []
    blocks, new_rows = _verify({"fp": _entry(sql, count=3)}, calls=calls)
    assert calls == [(sql, _entry(sql, count=3)["rewritten_sql"])]
    assert "'north'" in calls[0][0]  # the check sees the literal; only the stored copy is masked
    block = blocks["fp"]
    assert block == {"outcome": MATCH, "reason": None, "verified_at": VERIFIED_AT, "cached": False}
    assert len(new_rows) == 1
    row = new_rows[0]
    assert set(row) == {"sql_hash", "ddl_hash", "outcome", "reason", "verified_at"}
    assert (row["sql_hash"], row["ddl_hash"]) == snippet_cache_key(
        sql,
        view_ddl=DDL,
        rewritten_sql=calls[0][1],
    )
    assert row["outcome"] == MATCH


def test_a_cache_hit_is_reused_and_never_executed():
    sql = "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region"
    rewritten = _entry(sql, count=3)["rewritten_sql"]
    key = snippet_cache_key(sql, view_ddl=DDL, rewritten_sql=rewritten)
    stored_at = datetime(2026, 10, 20, 8, 30)
    cached = {key: {"outcome": MISMATCH, "reason": "values differ in 2 row(s)", "verified_at": stored_at}}
    calls = []
    blocks, new_rows = _verify({"fp": _entry(sql, count=3)}, calls=calls, cached=cached)
    assert calls == []
    assert new_rows == []
    assert blocks["fp"] == {
        "outcome": MISMATCH,
        "reason": "values differ in 2 row(s)",
        "verified_at": stored_at.isoformat(),
        "cached": True,
    }


def test_a_changed_view_ddl_is_a_cache_miss():
    sql = "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region"
    rewritten = _entry(sql, count=3)["rewritten_sql"]
    old_key = snippet_cache_key(sql, view_ddl=DDL, rewritten_sql=rewritten)
    cached = {old_key: {"outcome": MATCH, "reason": None, "verified_at": VERIFIED_AT}}
    calls = []
    blocks, _ = _verify({"fp": _entry(sql, count=3)}, calls=calls, cached=cached, view_ddl=DDL + " -- v2")
    assert len(calls) == 1
    assert blocks["fp"]["cached"] is False


def test_the_cap_limits_checks_per_view_and_the_rest_say_why():
    by_fp = {
        f"fp{i}": _entry(
            f"SELECT region, SUM(amount) FROM main.sales.orders WHERE id = {i} GROUP BY region", count=10 - i
        )
        for i in range(5)
    }
    calls = []
    blocks, new_rows = _verify(by_fp, calls=calls, cap=2)
    assert len(calls) == 2
    assert len(new_rows) == 2
    executed = [fp for fp, block in blocks.items() if block["outcome"] == MATCH]
    skipped = [fp for fp, block in blocks.items() if block["outcome"] is None]
    assert executed == ["fp0", "fp1"]
    assert skipped == ["fp2", "fp3", "fp4"]
    assert all("per-view verification limit" in blocks[fp]["reason"] for fp in skipped)


def test_the_default_cap_is_five_checks_for_a_view():
    assert VERIFY_EXECUTION_CAP == 5
    by_fp = {
        f"fp{i}": _entry(
            f"SELECT region, SUM(amount) FROM main.sales.orders WHERE id = {i} GROUP BY region", count=10 - i
        )
        for i in range(5)
    }
    calls = []
    _verify(by_fp, calls=calls)
    assert len(calls) == 5


def test_cache_hits_do_not_use_up_the_cap():
    by_fp = {
        f"fp{i}": _entry(
            f"SELECT region, SUM(amount) FROM main.sales.orders WHERE id = {i} GROUP BY region", count=10 - i
        )
        for i in range(3)
    }
    cached = {}
    for fp, entry in by_fp.items():
        key = snippet_cache_key(entry["original_sql"], view_ddl=DDL, rewritten_sql=entry["rewritten_sql"])
        cached[key] = {"outcome": MATCH, "reason": None, "verified_at": VERIFIED_AT}
    calls = []
    blocks, _ = _verify(by_fp, calls=calls, cached=cached, cap=1)
    assert calls == []
    assert all(block["cached"] for block in blocks.values())


# ---------------------------------------------------------------------------
# Guard refusals
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "original_sql, expected",
    [
        ("SELECT region FROM main.other.secret", "original query reads tables outside this view; not verified"),
        (
            "SELECT region FROM main.sales.orders; DROP TABLE main.sales.orders",
            "original text is not a single read query; not verified",
        ),
        ("SELECT region FROM read_files('/tmp/x')", "original query reads tables outside this view; not verified"),
    ],
)
def test_guard_refuses_an_original_that_is_not_a_single_read_on_the_views_sources(original_sql, expected):
    calls = []
    by_fp = {"fp": _entry(original_sql, count=4)}
    blocks, new_rows = _verify(by_fp, calls=calls)
    assert calls == []
    assert new_rows == []
    assert blocks["fp"] == {"outcome": None, "reason": expected, "verified_at": None, "cached": False}


def test_guard_refuses_a_rewrite_that_is_not_a_read_on_the_view_alone():
    sql = "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region"
    by_fp = {"fp": _entry(sql, count=4, rewritten="SELECT region, MEASURE(total_amount) FROM main.sales.orders")}
    calls = []
    blocks, _ = _verify(by_fp, calls=calls)
    assert calls == []
    assert blocks["fp"]["outcome"] is None
    assert blocks["fp"]["reason"] == "rewritten query reads outside this view; not verified"


def test_guard_helper_accepts_a_single_read_on_the_sources_and_the_view():
    assert (
        snippet_guard_refusal(
            "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region",
            f"SELECT region, MEASURE(total_amount) FROM {MV} GROUP BY region",
            mv_name=MV,
            source_tables=SOURCES,
        )
        is None
    )


def test_guard_refuses_everything_when_the_view_has_no_known_sources():
    assert (
        snippet_guard_refusal(
            "SELECT region FROM main.sales.orders",
            f"SELECT region FROM {MV}",
            mv_name=MV,
            source_tables=[],
        )
        == "original query reads tables outside this view; not verified"
    )


# ---------------------------------------------------------------------------
# ORIGINAL_FAN_OUT and NOT_COVERED are never executed
# ---------------------------------------------------------------------------


def test_original_fan_out_is_labelled_and_never_executed():
    calls = []
    by_fp = {
        "fp": _entry(
            FAN_OUT_SQL,
            count=9,
            outcome=ORIGINAL_FAN_OUT,
            rewritten="SELECT region, MEASURE(total_price) FROM " + MV,
            reason="the original counts each orders row several times",
        )
    }
    blocks, new_rows = _verify(by_fp, calls=calls)
    assert calls == []
    assert new_rows == []
    assert blocks["fp"] == {
        "outcome": ORIGINAL_FAN_OUT,
        "reason": "the original counts each orders row several times",
        "verified_at": None,
        "cached": False,
    }


def test_not_covered_entries_get_no_verification_and_no_check():
    calls = []
    by_fp = {
        "fp": _entry("SELECT x FROM main.other.t", count=2, outcome="NOT_COVERED", reason="tables outside the view")
    }
    blocks, new_rows = _verify(by_fp, calls=calls)
    assert calls == []
    assert new_rows == []
    assert blocks == {"fp": None}


def test_a_check_that_raises_is_an_error_with_a_generic_reason_and_no_exception_text():
    secret = "warehouse path /Volumes/private/leak"

    def boom(original_sql, rewritten_sql):
        raise RuntimeError(secret)

    blocks, new_rows = _verify(
        {"fp": _entry("SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region", count=2)}, check=boom
    )
    block = blocks["fp"]
    assert block["outcome"] == ERROR
    assert block["reason"].startswith("snippet check failed (error_id ")
    assert secret not in block["reason"]
    # The failure is cached like any executed check, so a broken snippet does not re-run every day.
    assert new_rows[0]["outcome"] == ERROR


# ---------------------------------------------------------------------------
# Merge into top_legacy, and masking
# ---------------------------------------------------------------------------


def _classified_for(statements, field_map=FIELD_MAP, view_scope=None):
    feats = legacy_coverage_features(statements[0]["statement_text"])
    coverage = {
        "source_tables": feats["tables"],
        "join_features": feats["joins"],
        "dimensions": feats["dimensions"],
        "measures": feats["measures"],
    }
    return classify_legacy_statements(
        statements,
        mv_name=MV,
        field_map=field_map,
        coverage=coverage,
        view_scope=view_scope,
    )


def test_verification_merges_into_top_legacy_and_masking_is_kept():
    sql = (
        "SELECT region, SUM(amount) AS total FROM main.sales.orders WHERE region = 'PII-42@example.com' GROUP BY region"
    )
    classified = _classified_for([{"statement_text": sql, "consumer": "dashboard"}])
    calls = []
    blocks, _ = verify_top_snippets(
        classified["by_fingerprint"],
        mv_name=MV,
        source_tables=SOURCES,
        view_ddl=DDL,
        cached={},
        check=_passing_check(calls),
        verified_at=VERIFIED_AT,
    )
    assert calls and "PII-42@example.com" in calls[0][0]  # checked unmasked

    summary = migration_summary(7, classified, blocks)
    top = summary["top_legacy"][0]
    assert top["verification"] == {"outcome": MATCH, "reason": None, "verified_at": VERIFIED_AT, "cached": False}
    assert "PII-42" not in top["original_sql"]  # stored literal-masked
    assert "PII-42" not in repr(summary)  # nowhere in the summary, verification included


def test_top_legacy_entries_without_a_block_have_verification_none():
    classified = _classified_for(
        [{"statement_text": "SELECT region, SUM(amount) FROM main.sales.orders GROUP BY region"}]
    )
    summary = migration_summary(0, classified)
    assert summary["top_legacy"][0]["verification"] is None


def test_fan_out_entry_carries_its_block_into_top_legacy_without_being_called_equivalent():
    classified = _classified_for(
        [{"statement_text": FAN_OUT_SQL, "consumer": "job", "finished": True, "duration_ms": 5.0}],
        field_map=FAN_OUT_MAP,
        view_scope=SCOPE,
    )
    entry = next(iter(classified["by_fingerprint"].values()))
    assert entry["rewrite_outcome"] == ORIGINAL_FAN_OUT
    calls = []
    blocks, _ = verify_top_snippets(
        classified["by_fingerprint"],
        mv_name=MV,
        source_tables=["main.sales.orders", "main.sales.lineitem"],
        view_ddl=DDL,
        cached={},
        check=_passing_check(calls),
        verified_at=VERIFIED_AT,
    )
    assert calls == []
    summary = migration_summary(0, classified, blocks)
    top = summary["top_legacy"][0]
    assert top["rewrite_outcome"] == ORIGINAL_FAN_OUT
    assert top["verification"]["outcome"] == ORIGINAL_FAN_OUT
    assert "counts each orders row several times" in top["verification"]["reason"]


def test_summary_keeps_the_top_five_even_when_verification_covers_more_entries():
    by_fp = {
        f"fp{i}": _entry(
            f"SELECT region, SUM(amount) FROM main.sales.orders WHERE id = {i} GROUP BY region", count=20 - i
        )
        for i in range(7)
    }
    blocks, _ = _verify(by_fp, cap=5)
    summary = migration_summary(0, {"by_fingerprint": by_fp, "coverable": 1}, blocks)
    assert len(summary["top_legacy"]) == 5
    assert all(item["verification"] is not None for item in summary["top_legacy"])
