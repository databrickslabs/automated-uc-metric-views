import pytest
from sqlglot import parse_one

from src.validation_engine import (
    INCONCLUSIVE_DATA_CHANGED,
    MATCH,
    MISMATCH,
    NOT_COMPARABLE_TOO_LARGE,
    STALE_MATERIALIZATION,
    compare_result_sets,
    has_inner_join,
    is_stale_materialization,
    parse_refresh_information,
    pin_versions,
    probe_materialization,
    run_equivalence,
    served_by_from_plan,
    source_tables,
)


def _frame(rows, types=("STRING", "DOUBLE"), cols=("region", "total")):
    return {"columns": list(cols), "types": list(types), "rows": rows, "truncated": False}


# ---- comparison ----


def test_identical_frames_match_regardless_of_row_order():
    a = _frame([["EU", "10.0"], ["US", "5.0"]])
    b = _frame([["US", "5.0"], ["EU", "10.0"]])
    assert compare_result_sets(a, b)["match"] is True


def test_numeric_difference_within_relative_tolerance_matches():
    a = _frame([["EU", "1000000.0"]])
    b = _frame([["EU", "1000000.0000001"]])
    assert compare_result_sets(a, b)["match"] is True


def test_numeric_difference_beyond_tolerance_is_a_mismatch_with_sample():
    a = _frame([["EU", "100.0"]])
    b = _frame([["EU", "100.5"]])
    out = compare_result_sets(a, b)
    assert out["match"] is False
    assert "values differ" in out["reason"]
    assert out["sample_diff"][0]["column"] == "total"
    assert out["sample_diff"][0]["baseline"] == "100.0" and out["sample_diff"][0]["mv"] == "100.5"


def test_nulls_compare_equal_to_nulls_only():
    assert compare_result_sets(_frame([["EU", None]]), _frame([["EU", None]]))["match"] is True
    assert compare_result_sets(_frame([["EU", None]]), _frame([["EU", "0.0"]]))["match"] is False


def test_strings_compare_exactly():
    a = _frame([["eu", "1.0"]])
    b = _frame([["EU", "1.0"]])
    assert compare_result_sets(a, b)["match"] is False


def test_row_and_column_count_differences_are_mismatches():
    assert "row count differs" in compare_result_sets(_frame([["EU", "1"]]), _frame([]))["reason"]
    narrow = {"columns": ["region"], "types": ["STRING"], "rows": [["EU"]], "truncated": False}
    assert "column count differs" in compare_result_sets(_frame([["EU", "1"]]), narrow)["reason"]


def test_integer_typed_column_compares_numerically():
    a = {"columns": ["n"], "types": ["LONG"], "rows": [["10"]], "truncated": False}
    b = {"columns": ["n"], "types": ["LONG"], "rows": [["10"]], "truncated": False}
    assert compare_result_sets(a, b)["match"] is True


# ---- AST pinning and join semantics ----


def test_pin_versions_is_ast_based_and_skips_cte_names():
    sql = (
        "WITH x AS (SELECT * FROM main.sales.orders) "
        "SELECT region, SUM(amount) FROM x JOIN main.sales.customers c ON x.cid = c.id GROUP BY region"
    )
    versions = {"main.sales.orders": 7, "main.sales.customers": 3}
    pinned = pin_versions(sql, versions)
    assert "main.sales.orders VERSION AS OF 7" in pinned
    assert "main.sales.customers VERSION AS OF 3" in pinned
    assert "x VERSION AS OF" not in pinned


def test_pin_versions_does_not_touch_strings_containing_table_names():
    sql = "SELECT 'main.sales.orders FROM here' AS s, region FROM main.sales.orders GROUP BY region"
    pinned = pin_versions(sql, {"main.sales.orders": 4})
    assert pinned.count("VERSION AS OF 4") == 1
    assert "'main.sales.orders FROM here'" in pinned


def test_source_tables_excludes_ctes():
    ast = parse_one("WITH x AS (SELECT 1 AS a FROM main.s.t) SELECT * FROM x JOIN main.s.u ON 1=1")
    assert sorted(source_tables(ast)) == ["main.s.t", "main.s.u"]


def test_inner_join_detection():
    assert has_inner_join(parse_one("SELECT * FROM a.b.c JOIN a.b.d ON c.k = d.k"))
    assert has_inner_join(parse_one("SELECT * FROM a.b.c INNER JOIN a.b.d ON c.k = d.k"))
    assert not has_inner_join(parse_one("SELECT * FROM a.b.c LEFT JOIN a.b.d ON c.k = d.k"))
    assert not has_inner_join(parse_one("SELECT * FROM a.b.c"))


# ---- run_equivalence with a fake warehouse ----


class _Executor:
    """Fake SQLExecutor: scripted versions and results keyed by query kind."""

    def __init__(self, versions_seq, base_rows, mv_rows, truncated=False):
        self.versions_seq = list(versions_seq)
        self.base_rows = base_rows
        self.mv_rows = mv_rows
        self.truncated = truncated
        self.executed = []

    def get_table_version(self, table):
        if len(self.versions_seq) > 1:
            return self.versions_seq.pop(0)
        return self.versions_seq[0]

    def execute(self, sql, **kwargs):
        self.executed.append(sql)
        rows = self.base_rows if "VERSION AS OF" in sql else self.mv_rows
        return {
            "manifest": {
                "schema": {
                    "columns": [{"name": "region", "type_name": "STRING"}, {"name": "total", "type_name": "DOUBLE"}]
                },
                "truncated": self.truncated,
            },
            "result": {"data_array": rows},
        }


ORIGINAL = "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region"
REWRITTEN = "SELECT region, MEASURE(total_amount) AS total FROM main.metric_views.mv GROUP BY ALL"


def test_equivalence_match_pins_original_and_reports_versions():
    ex = _Executor([5], [["EU", "10.0"]], [["EU", "10.0"]])
    out = run_equivalence(ex, ORIGINAL, REWRITTEN)
    assert out["outcome"] == MATCH
    assert out["source_versions"] == {"main.sales.orders": 5}
    assert any("main.sales.orders VERSION AS OF 5" in s for s in ex.executed)


def test_equivalence_mismatch_with_inner_join_hint():
    sql = "SELECT region, SUM(amount) AS total FROM main.sales.orders o JOIN main.sales.customers c ON o.cid = c.id GROUP BY region"
    ex = _Executor([5], [["EU", "10.0"]], [["EU", "11.0"]])
    out = run_equivalence(ex, sql, REWRITTEN)
    assert out["outcome"] == MISMATCH
    assert "LEFT OUTER" in out["join_hint"]


def test_equivalence_mismatch_without_inner_join_has_no_hint():
    ex = _Executor([5], [["EU", "10.0"]], [["EU", "11.0"]])
    out = run_equivalence(ex, ORIGINAL, REWRITTEN)
    assert out["outcome"] == MISMATCH
    assert out["join_hint"] is None


def test_truncated_result_is_not_comparable():
    ex = _Executor([5], [["EU", "10.0"]], [["EU", "10.0"]], truncated=True)
    assert run_equivalence(ex, ORIGINAL, REWRITTEN)["outcome"] == NOT_COMPARABLE_TOO_LARGE


def test_version_drift_is_retried_and_then_succeeds():
    # Snapshot before the first attempt is 5, after is 6 (moved), then 6 and 6 on the retry.
    ex = _Executor([5, 6, 6, 6], [["EU", "10.0"]], [["EU", "10.0"]])
    out = run_equivalence(ex, ORIGINAL, REWRITTEN)
    assert out["outcome"] == MATCH
    assert out["source_versions"] == {"main.sales.orders": 6}


def test_version_drift_twice_is_inconclusive():
    ex = _Executor([5, 6, 7, 8], [["EU", "10.0"]], [["EU", "10.0"]])
    out = run_equivalence(ex, ORIGINAL, REWRITTEN)
    assert out["outcome"] == INCONCLUSIVE_DATA_CHANGED


def test_query_failure_is_an_error_outcome_not_an_exception():
    class _Failing(_Executor):
        def execute(self, sql, **kwargs):
            raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")

    out = run_equivalence(_Failing([5], [], []), ORIGINAL, REWRITTEN)
    assert out["outcome"] == "ERROR"
    # The stored reason is generic; the warehouse text is only in the log under the error_id.
    assert out["reason"].startswith("query failed (error_id ")
    assert "TABLE_OR_VIEW_NOT_FOUND" not in out["reason"]


# ---- materialization probe helpers ----


def test_refresh_information_section_is_parsed():
    rows = [
        ["col_name", "data_type", "comment"],
        ["region", "string", None],
        ["# Refresh Information", "", ""],
        ["Latest Refresh Status", "Succeeded", ""],
        ["Latest Refresh Time", "2026-10-22T05:10:00Z", ""],
        ["Refresh Schedule", "every 6 hours", ""],
        ["# Other", "", ""],
    ]
    info = parse_refresh_information(rows)
    assert info == {"status": "Succeeded", "refresh_time": "2026-10-22T05:10:00Z", "schedule": "every 6 hours"}


def test_served_by_reads_materialization_marker_and_expected_name():
    plain = "== Physical Plan ==\nScan main.sales.orders"
    assert served_by_from_plan(plain, ["grain_1"]) == "base"
    marked = "Scan __materialization_mat_abc123___metric_view_mat_ ... grain_1 ..."
    assert served_by_from_plan(marked, ["grain_1", "grain_2"]) == "grain_1"
    assert served_by_from_plan("__materialization_mat_xyz___metric_view_mat_", ["grain_1"]) == "materialization"


def test_stale_materialization_requires_source_change_after_refresh():
    assert is_stale_materialization("grain_1", "2026-10-22T05:00:00", "2026-10-22T09:00:00") is True
    assert is_stale_materialization("grain_1", "2026-10-22T09:30:00", "2026-10-22T09:00:00") is False
    assert is_stale_materialization("base", "2026-10-22T05:00:00", "2026-10-22T09:00:00") is False
    assert is_stale_materialization("grain_1", None, "2026-10-22T09:00:00") is False


@pytest.mark.parametrize("outcome", [MATCH, MISMATCH, STALE_MATERIALIZATION])
def test_outcome_constants_are_upper_snake(outcome):
    assert outcome == outcome.upper() and " " not in outcome


def test_trailing_char_padding_is_not_a_mismatch():
    from src.validation_engine import compare_result_sets

    base = {"columns": ["seg", "n"], "types": ["STRING", "LONG"], "rows": [["AUTO      ", "3"], ["BUILDING  ", "2"]]}
    mv = {"columns": ["seg", "n"], "types": ["STRING", "LONG"], "rows": [["BUILDING", "2"], ["AUTO", "3"]]}
    assert compare_result_sets(base, mv)["match"] is True
    leading = {"columns": ["seg", "n"], "types": ["STRING", "LONG"], "rows": [[" AUTO", "3"], ["BUILDING", "2"]]}
    assert compare_result_sets(leading, mv)["match"] is False


def test_two_empty_results_are_inconclusive_not_a_match():
    from src.validation_engine import INCONCLUSIVE_EMPTY

    out = run_equivalence(_Executor([5], [], []), ORIGINAL, REWRITTEN)
    assert out["outcome"] == INCONCLUSIVE_EMPTY
    assert "no rows" in out["reason"]


def test_one_empty_side_is_still_a_mismatch():
    out = run_equivalence(_Executor([5], [["EU", "10.0"]], []), ORIGINAL, REWRITTEN)
    assert out["outcome"] == MISMATCH


def test_missing_result_schema_is_an_error_not_a_match():
    class _NoSchema(_Executor):
        def execute(self, sql, **kwargs):
            self.executed.append(sql)
            return {"status": {"state": "SUCCEEDED"}}

    out = run_equivalence(_NoSchema([5], [], []), ORIGINAL, REWRITTEN)
    assert out["outcome"] == "ERROR"
    assert "no result schema" in out["reason"]


def test_rows_pair_on_exact_dimension_values_not_rounded_numbers():
    # Rounded to 6 significant digits both totals look equal, so a numeric-first key could pair
    # EU with US. Dimension cells are compared exactly first, so each row pairs with itself.
    cols, types = ("total", "region"), ("DOUBLE", "STRING")
    base = _frame([["1000004.0", "US"], ["1000001.0", "EU"]], types=types, cols=cols)
    mv = _frame([["1000001.0", "EU"], ["1000004.0", "US"]], types=types, cols=cols)
    assert compare_result_sets(base, mv)["match"] is True
    swapped = _frame([["1000004.0", "EU"], ["1000001.0", "US"]], types=types, cols=cols)
    assert compare_result_sets(base, swapped)["match"] is False


def test_top_n_snippet_is_compared_without_order_and_limit_on_both_sides():
    executor = _Executor([5], [["EU", "10"]], [["EU", "10"]])
    out = run_equivalence(
        executor,
        "SELECT region, SUM(amount) AS total FROM main.sales.orders GROUP BY region ORDER BY total DESC LIMIT 1",
        "SELECT region, MEASURE(total_amount) AS total FROM main.metric_views.sales_mv GROUP BY ALL "
        "ORDER BY total DESC LIMIT 1",
    )
    queries = [sql for sql in executor.executed if "MEASURE" in sql or "SUM(" in sql]
    assert len(queries) == 2, executor.executed
    assert all("ORDER BY" not in sql and "LIMIT" not in sql for sql in queries), queries
    assert out["outcome"] == MATCH
    assert "ties" in out["note"]


# ---- full check: one statement, no row cap (run_full_comparison) ----

import src.validation_engine as ve  # noqa: E402  (the full check names are looked up at call time)


class _Denied(Exception):
    status_code = 403


class _FullWarehouse:
    """Fake warehouse for the full check: the one-row count query, then the LIMIT 10 sample when counts differ."""

    def __init__(self, counts=(1, 1, 0, 1), sample=(), *, permission=None, timeout_elapsed=None):
        self.counts = list(counts)
        self.sample = list(sample)
        self.permission = permission
        self.timeout_elapsed = timeout_elapsed
        self.executed = []
        self.cancelled = []

    def get_table_version(self, table):
        return 5

    def _cancel(self, statement_id):
        self.cancelled.append(statement_id)

    def execute(self, sql, **kwargs):
        self.executed.append(sql)
        if self.permission is not None:
            raise self.permission
        if self.timeout_elapsed is not None:
            kwargs["on_poll"]("stmt-1", "RUNNING", self.timeout_elapsed)
        if sql.endswith("LIMIT 10"):
            cols = [
                ("b0", "STRING"),
                ("b1", "DOUBLE"),
                ("v0", "STRING"),
                ("v1", "DOUBLE"),
                ("__o", "LONG"),
                ("__m", "LONG"),
            ]
            rows = self.sample
        else:
            cols = [("c", "LONG")] * 4
            rows = [[str(v) for v in self.counts]]
        return {
            "manifest": {"schema": {"columns": [{"name": n, "type_name": t} for n, t in cols]}},
            "result": {"data_array": rows},
        }


def test_full_check_keys_are_null_safe_and_measures_use_the_tolerance():
    wh = _FullWarehouse()
    ve.run_full_comparison(wh, ORIGINAL, REWRITTEN)
    sql = " ".join(wh.executed[0].split())
    assert "FROM main.sales.orders VERSION AS OF 5" in sql
    # The dimension is the only key; keys and measures compare null-safe on right-trimmed text (CHAR padding).
    assert "FULL OUTER JOIN m ON RTRIM(CAST(o.c0 AS STRING)) IS NOT DISTINCT FROM RTRIM(CAST(m.c0 AS STRING))" in sql
    assert "RTRIM(CAST(o.c1 AS STRING)) IS NOT DISTINCT FROM RTRIM(CAST(m.c1 AS STRING))" in sql  # equal ...
    assert "TRY_CAST(o.c1 AS DOUBLE) IS NOT NULL" in sql  # ... or both sides cast to DOUBLE and within tolerance
    assert "<= 0.0000010000 * GREATEST(" in sql
    assert "o.__o IS NULL OR m.__m IS NULL" in sql
    assert "COUNT_IF(" in sql


def test_full_check_global_aggregate_joins_on_true():
    wh = _FullWarehouse()
    original = "SELECT SUM(amount) AS total FROM main.sales.orders"
    rewritten = "SELECT MEASURE(total_amount) AS total FROM main.metric_views.mv"
    out = ve.run_full_comparison(wh, original, rewritten)
    assert wh.executed[0].endswith("FULL OUTER JOIN m ON TRUE")
    assert out["outcome"] == MATCH


def test_full_check_match_runs_one_statement_and_reports_row_counts():
    wh = _FullWarehouse(counts=(2, 2, 0, 2))
    out = ve.run_full_comparison(wh, ORIGINAL, REWRITTEN)
    assert out["outcome"] == MATCH
    assert out["reason"] is None and out["sample_diff"] is None
    assert (out["baseline_row_count"], out["mv_row_count"]) == (2, 2)
    assert out["source_versions"] == {"main.sales.orders": 5}
    assert len(wh.executed) == 1


def test_full_check_mismatch_counts_groups_and_samples_ten_rows():
    wh = _FullWarehouse(counts=(2, 2, 1, 2), sample=[["EU", "10.0", "EU", "11.0", "1", "1"]])
    out = ve.run_full_comparison(wh, ORIGINAL, REWRITTEN)
    assert out["outcome"] == "MISMATCH"
    assert out["reason"] == "1 of 2 groups differ"
    assert out["sample_diff"] == [{"row": 1, "column": "total", "baseline": "10.0", "mv": "11.0"}]
    assert len(wh.executed) == 2 and wh.executed[1].endswith("LIMIT 10")


def test_full_check_two_empty_sides_are_inconclusive_empty():
    out = ve.run_full_comparison(_FullWarehouse(counts=(0, 0, 0, 0)), ORIGINAL, REWRITTEN)
    assert out["outcome"] == "INCONCLUSIVE_EMPTY"
    assert "no rows" in out["reason"]


def test_full_check_timeout_cancels_the_statement_and_is_inconclusive():
    wh = _FullWarehouse(timeout_elapsed=700.0)
    out = ve.run_full_comparison(wh, ORIGINAL, REWRITTEN, timeout_sec=600)
    assert out["outcome"] == "INCONCLUSIVE"
    assert "600 seconds" in out["reason"] and "error_id" not in out["reason"]
    assert wh.cancelled == ["stmt-1"]


def test_full_check_permission_refusal_is_an_error_with_the_plain_reason():
    out = ve.run_full_comparison(_FullWarehouse(permission=_Denied()), ORIGINAL, REWRITTEN)
    assert out["outcome"] == "ERROR"
    assert "you need SELECT on main.sales.orders" in out["reason"]


def test_full_check_ignores_trailing_spaces_like_the_in_memory_comparison():
    # CHAR(n) padding is lost in metric view STRING fields: keys and string measures compare right-trimmed,
    # as compare_result_sets does, so a padded segment name is not a false MISMATCH.
    from src.validation_engine import _full_check_sql

    sql = _full_check_sql(
        parse_one("SELECT seg, SUM(x) AS t FROM a.b.c GROUP BY seg"),
        parse_one("SELECT seg, MEASURE(t) AS t FROM a.b.mv GROUP BY ALL"),
        2,
        [0],
        [1],
        1e-6,
        sample=False,
    )
    assert "RTRIM(CAST(o.c0 AS STRING)) IS NOT DISTINCT FROM RTRIM(CAST(m.c0 AS STRING))" in sql
    assert "RTRIM(CAST(o.c1 AS STRING)) IS NOT DISTINCT FROM RTRIM(CAST(m.c1 AS STRING))" in sql


@pytest.mark.parametrize("missing", ["base", "mv"])
def test_one_side_without_a_result_schema_is_an_error_even_when_the_other_side_has_one(missing):
    class _OneSideSchemaless(_Executor):
        def execute(self, sql, **kwargs):
            self.executed.append(sql)
            is_base = "VERSION AS OF" in sql
            if is_base == (missing == "base"):
                return {"status": {"state": "SUCCEEDED"}}
            rows = self.base_rows if is_base else self.mv_rows
            return {
                "manifest": {
                    "schema": {
                        "columns": [{"name": "region", "type_name": "STRING"}, {"name": "total", "type_name": "DOUBLE"}]
                    },
                    "truncated": False,
                },
                "result": {"data_array": rows},
            }

    out = run_equivalence(_OneSideSchemaless([5], [["EU", "10.0"]], [["EU", "10.0"]]), ORIGINAL, REWRITTEN)
    assert out["outcome"] == "ERROR"
    assert "no result schema" in out["reason"]


@pytest.mark.parametrize(
    "counts, sample",
    [((2, 0, 2, 2), [["EU", "10.0", None, None, "1", None]]), ((0, 2, 2, 2), [[None, None, "EU", "10.0", None, "1"]])],
)
def test_full_check_rows_on_one_side_only_is_a_mismatch_not_an_empty_result(counts, sample):
    out = ve.run_full_comparison(_FullWarehouse(counts=counts, sample=sample), ORIGINAL, REWRITTEN)
    assert out["outcome"] == MISMATCH
    assert out["reason"] == "2 of 2 groups differ"
    assert out["baseline_row_count"] + out["mv_row_count"] == 2


class _RefreshProbe:
    """Fake warehouse for probe_materialization: DESCRIBE EXTENDED answers the refresh state, EXPLAIN the plan."""

    def __init__(self, status, plan=()):
        self.status = status
        self.plan = list(plan)
        self.sql = []

    def execute_fetchall(self, sql):
        self.sql.append(sql)
        if "DESCRIBE EXTENDED" in sql:
            return [
                ["# Refresh Information", "", ""],
                ["Latest Refresh Status", self.status, ""],
                ["Latest Refresh Time", "2026-10-22T05:10:00Z", ""],
            ]
        return [[line] for line in self.plan]


_SERVED_PLAN = ["== Physical Plan ==", "Scan __materialization_mat_abc123___metric_view_mat_ grain_1"]


def test_probe_reads_the_plan_only_after_a_succeeded_refresh_and_names_the_materialization():
    fake = _RefreshProbe("Succeeded", _SERVED_PLAN)
    out = probe_materialization(fake, "main.metric_views.mv", REWRITTEN, ["grain_1"])
    assert out == {"served_by": "grain_1", "refresh_status": "Succeeded", "refresh_time": "2026-10-22T05:10:00Z"}
    assert any("EXPLAIN EXTENDED" in sql for sql in fake.sql)


@pytest.mark.parametrize("status", ["Running", "Failed"])
def test_probe_does_not_plan_the_query_while_the_refresh_is_not_succeeded(status):
    fake = _RefreshProbe(status, _SERVED_PLAN)
    out = probe_materialization(fake, "main.metric_views.mv", REWRITTEN, ["grain_1"])
    assert out == {"served_by": "pending", "refresh_status": status, "refresh_time": "2026-10-22T05:10:00Z"}
    assert not any("EXPLAIN" in sql for sql in fake.sql)
