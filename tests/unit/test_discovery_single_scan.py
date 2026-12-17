"""Single-scan contract for the discovery job, and the helpers it relies on.

The notebook needs Spark and dbutils, so the notebook checks read its source. The helpers (DataFrame
materialization with the Delta fallback, and staging retention) are pure and are tested with fakes.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from src.df_materialize import MODE_CACHE, MODE_DELTA, materialize, release_frame
from src.discovery_staging import (
    STAGING_RUN_RETENTION,
    build_retention_delete_sql,
    select_retained_run_ids,
)

REPO = Path(__file__).resolve().parents[2]
DISCOVERY = (REPO / "app/notebooks/run_discovery.py").read_text()


def _squash(text: str) -> str:
    """Source text without whitespace, so the checks do not depend on how a statement is wrapped."""
    return re.sub(r"\s+", "", text)


# ---------------------------------------------------------------------------
# Materialization: cache when available, Delta staging when the cache raises
# ---------------------------------------------------------------------------


class _FakeFrame:
    def __init__(self, cache_error: Exception | None = None):
        self._cache_error = cache_error
        self.cache_calls = 0
        self.unpersist_calls = 0
        self.count_calls = 0

    def count(self):
        self.count_calls += 1
        return 0

    def cache(self):
        self.cache_calls += 1
        if self._cache_error is not None:
            raise self._cache_error
        return self

    def unpersist(self):
        self.unpersist_calls += 1


def test_materialize_returns_cached_frame_when_cache_works():
    df = _FakeFrame()
    fallback_calls = []

    frame, mode = materialize(df, delta_fallback=lambda f: fallback_calls.append(f) or "delta-frame")

    assert mode == MODE_CACHE
    assert frame is df
    assert df.cache_calls == 1
    assert fallback_calls == []


def test_serverless_cache_is_eager_so_no_count_is_forced():
    df = _FakeFrame()
    frame, mode = materialize(df, delta_fallback=lambda f: "delta-frame", serverless=True)
    assert mode == MODE_CACHE and frame is df
    assert df.count_calls == 0


def test_classic_cache_is_forced_with_one_count():
    # Classic compute caches lazily; one count() fills every partition before the first downstream read.
    df = _FakeFrame()
    frame, mode = materialize(df, delta_fallback=lambda f: "delta-frame", serverless=False)
    assert mode == MODE_CACHE and frame is df
    assert df.count_calls == 1


def test_serverless_is_detected_from_the_client_runtime_version(monkeypatch):
    from src.df_materialize import is_serverless_runtime

    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.5.0")
    assert is_serverless_runtime() is True
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "17.3")
    assert is_serverless_runtime() is False


def test_materialize_falls_back_to_delta_when_cache_raises():
    df = _FakeFrame(cache_error=RuntimeError("CACHE_REQUIRES_NEWER_CLIENT_ON_SERVERLESS_GC"))
    fallback_calls = []

    def fallback(frame):
        fallback_calls.append(frame)
        return "delta-frame"

    frame, mode = materialize(df, delta_fallback=fallback)

    assert mode == MODE_DELTA
    assert frame == "delta-frame"
    assert fallback_calls == [df]


def test_force_delta_skips_the_cache():
    df = _FakeFrame()

    frame, mode = materialize(df, delta_fallback=lambda f: "delta-frame", force_delta=True)

    assert mode == MODE_DELTA
    assert frame == "delta-frame"
    assert df.cache_calls == 0


def test_release_unpersists_cached_frames_only():
    cached = _FakeFrame()
    release_frame(cached, MODE_CACHE)
    assert cached.unpersist_calls == 1

    staged = _FakeFrame()
    release_frame(staged, MODE_DELTA)
    assert staged.unpersist_calls == 0


def test_release_never_raises():
    class _Broken(_FakeFrame):
        def unpersist(self):
            raise RuntimeError("CACHE_DATAFRAME_ACCESS_AFTER_UNCACHE")

    release_frame(_Broken(), MODE_CACHE)  # must not raise


# ---------------------------------------------------------------------------
# Retention: keep the current run plus the newest N, never interpolate unsafe ids
# ---------------------------------------------------------------------------


def _stamps(*ids_with_age_hours):
    base = datetime(2026, 10, 24, 12, 0, 0)
    return [(rid, base - timedelta(hours=age)) for rid, age in ids_with_age_hours]


def test_retention_default_is_five_runs():
    assert STAGING_RUN_RETENTION == 5


def test_retention_keeps_current_run_and_newest_n_others():
    stamps = _stamps(("run-a", 1), ("run-b", 2), ("run-c", 3), ("run-d", 4), ("run-e", 5), ("run-f", 6), ("run-g", 7))
    kept = select_retained_run_ids(stamps, current_run_id="run-now", keep_n=3)
    assert kept == sorted(["run-now", "run-a", "run-b", "run-c"])


def test_retention_ranks_missing_timestamps_as_oldest():
    stamps = [("run-old", None), ("run-new", datetime(2026, 10, 24))]
    kept = select_retained_run_ids(stamps, current_run_id="run-now", keep_n=1)
    assert kept == sorted(["run-now", "run-new"])


def test_retention_skips_unsafe_run_ids_so_they_never_reach_sql():
    stamps = [("run-ok", datetime(2026, 10, 24)), ("x'); DROP TABLE t; --", datetime(2026, 10, 25))]
    kept = select_retained_run_ids(stamps, current_run_id="run-now", keep_n=5)
    assert kept == sorted(["run-now", "run-ok"])


def test_retention_rejects_unsafe_current_run_id():
    with pytest.raises(ValueError):
        select_retained_run_ids([], current_run_id="bad'id")


def test_retention_sql_is_not_in_on_validated_ids():
    sql = build_retention_delete_sql("`main`.`s`.`discovery_raw_history`", ["run-now", "run-a"])
    assert sql == "DELETE FROM `main`.`s`.`discovery_raw_history` WHERE run_id NOT IN ('run-now', 'run-a')"


def test_retention_sql_refuses_empty_keep_list():
    with pytest.raises(ValueError):
        build_retention_delete_sql("`main`.`s`.`t`", [])


def test_retention_sql_refuses_unsafe_run_id():
    with pytest.raises(ValueError):
        build_retention_delete_sql("`main`.`s`.`t`", ["run-now", "a' OR '1'='1"])


# ---------------------------------------------------------------------------
# Notebook contract (source checks; the notebook itself needs a Spark session)
# ---------------------------------------------------------------------------


def test_system_query_history_is_read_once_for_mining_plus_masked_probe():
    reads = DISCOVERY.count('spark.read.table("system.query.history")')
    assert reads == 2, f"expected the mining read and the masked probe only, found {reads}"
    probe = re.search(r'spark\.read\.table\("system\.query\.history"\)\s*\.where\([^)]*\)', DISCOVERY)
    assert probe is not None
    assert '"<REDACTED>"' in DISCOVERY


def test_no_raw_dataframe_is_recounted_by_later_steps():
    assert "raw_df" not in DISCOVERY
    assert "raw_history_staged" not in DISCOVERY


def test_masked_probe_runs_only_when_the_materialized_history_is_empty():
    assert re.search(r"if history_df\.isEmpty\(\):", DISCOVERY)
    assert not re.search(r"count\(\)\s*==\s*0", DISCOVERY)


def test_materialize_parsed_delta_default_is_off_and_the_cache_is_the_default_path():
    assert 'dbutils.widgets.text("materialize_parsed_delta", "0")' in DISCOVERY
    assert re.search(r'"materialize_parsed_delta",\s*"DISCOVERY_MATERIALIZE_PARSED_DELTA",\s*"0"', DISCOVERY)
    assert "force_delta=materialize_parsed_delta" in DISCOVERY


def test_parse_udf_result_is_materialized_before_any_downstream_read():
    code = _squash(DISCOVERY)
    materialize_at = code.index(_squash("parsed_unique_df, parsed_materialization = _materialize("))
    join_at = code.index(_squash('history_df.drop("sql_truncated").join(parsed_unique_df'))
    assert materialize_at < join_at
    assert DISCOVERY.count("parse_and_extract(F.col(\"statement_text\"))") == 1


def test_retention_is_wired_on_success_and_empty_paths_and_frames_are_released():
    assert "def retain_staging_runs():" in DISCOVERY
    # Two call sites: the no-patterns path and the success path. The def line ends with "():" and does not match.
    assert DISCOVERY.count("retain_staging_runs()\n") == 2
    assert "finally:\n    # Cached snapshots" in DISCOVERY
    assert "release_materialized_frames()" in DISCOVERY


def test_retention_reads_pipeline_runs_ordered_and_bounded():
    assert re.search(
        r"SELECT run_id, started_at FROM \{S\}\.pipeline_runs ORDER BY started_at DESC LIMIT \d+",
        DISCOVERY,
    )


def test_history_join_does_not_duplicate_carried_columns():
    # Both the materialized history and the parsed unique statements carry sql_truncated. The join must keep one
    # copy, or Spark Connect fails the run with AMBIGUOUS_REFERENCE (seen live on the e2e workspace).
    assert _squash('history_df.drop("sql_truncated").join(parsed_unique_df, on="sql_hash", how="inner")') in _squash(
        DISCOVERY
    )
