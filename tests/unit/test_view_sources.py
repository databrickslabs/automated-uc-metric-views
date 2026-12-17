"""Views as metric view sources: expansion to the tables behind them, validation, freshness, staleness, policies."""

import json

import pytest

from src.pattern_merger import merge_patterns
from src.source_object_metadata import (
    DERIVED_SOURCES,
    NON_BASE_SOURCE_OBJECT,
    classify_source_objects,
    freshness_for_sources,
    source_status_supported,
)
from src.validation_engine import INCONCLUSIVE_DATA_CHANGED, MATCH, latest_commit_time, run_equivalence
from src.view_resolution import referenced_tables, resolve_view_leaves

DELTA_ONLY = "[DELTA_ONLY_OPERATION] DESCRIBE HISTORY is only supported for Delta tables."

VIEWS = {
    "main.gold.v_orders": {
        "type": "VIEW",
        "view_text": "SELECT o.*, c.c_region FROM sales.orders o JOIN main.sales.customer c ON o.ck = c.ck",
        "view_catalog_and_namespace": "main.default",
    },
    "main.gold.v_eu": {
        "type": "VIEW",
        "view_text": "WITH x AS (SELECT * FROM v_orders) SELECT * FROM x WHERE c_region = 'EU'",
        "view_catalog_and_namespace": "main.gold",
    },
    "main.gold.v_loop_a": {
        "type": "VIEW",
        "view_text": "SELECT * FROM main.gold.v_loop_b",
        "view_catalog_and_namespace": "main.gold",
    },
    "main.gold.v_loop_b": {
        "type": "VIEW",
        "view_text": "SELECT * FROM main.gold.v_loop_a",
        "view_catalog_and_namespace": "main.gold",
    },
    "main.gold.v_files": {
        "type": "VIEW",
        "view_text": "SELECT * FROM read_files('/Volumes/x')",
        "view_catalog_and_namespace": "main.gold",
    },
    "main.sales.orders": {"type": "MANAGED"},
    "main.sales.customer": {"type": "MANAGED"},
}


class _Warehouse:
    """Fake executor: DESCRIBE ... AS JSON from VIEWS, Delta versions and history for tables, query rows."""

    def __init__(self, versions=None, base_rows=None, mv_rows=None, history=None, describable=True):
        self.versions = {k: list(v) for k, v in (versions or {}).items()}
        self.base_rows = list(base_rows or [])
        self.mv_rows = mv_rows or []
        self.history = history or {}
        self.describable = describable
        self.executed = []

    def get_table_version(self, table):
        name = table.replace("`", "").lower()
        if VIEWS.get(name, {}).get("type") == "VIEW":
            raise RuntimeError(DELTA_ONLY)
        seq = self.versions.get(name, [1])
        return seq.pop(0) if len(seq) > 1 else seq[0]

    def _frame(self, columns, rows):
        return {
            "manifest": {"schema": {"columns": [{"name": c, "type_name": t} for c, t in columns]}},
            "result": {"data_array": rows},
        }

    def execute(self, sql, **kwargs):
        self.executed.append(sql)
        text = sql.replace("`", "")
        if "DESCRIBE TABLE EXTENDED" in text:
            if not self.describable:
                raise RuntimeError("PERMISSION_DENIED: no access")
            name = text.split("DESCRIBE TABLE EXTENDED", 1)[1].split()[0].lower()
            meta = VIEWS.get(name)
            if meta is None:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
            return self._frame([("json_metadata", "STRING")], [[json.dumps({"table_name": name, **meta})]])
        if "DESCRIBE HISTORY" in text:
            name = text.split("DESCRIBE HISTORY", 1)[1].split()[0].lower()
            if VIEWS.get(name, {}).get("type") == "VIEW":
                raise RuntimeError(DELTA_ONLY)
            rows = self.history.get(name, [["1", "2026-10-02T05:00:00", "WRITE"]])
            return self._frame([("version", "LONG"), ("timestamp", "STRING"), ("operation", "STRING")], rows)
        columns = [("region", "STRING"), ("total", "DOUBLE")]
        if "MEASURE(" in text:
            return self._frame(columns, self.mv_rows)
        rows = (
            self.base_rows.pop(0)
            if self.base_rows
            and isinstance(self.base_rows[0], list)
            and self.base_rows[0]
            and isinstance(self.base_rows[0][0], list)
            else self.base_rows
        )
        return self._frame(columns, rows)

    def execute_fetchall(self, sql):
        return self.execute(sql).get("result", {}).get("data_array", [])


# ---- expansion ----


def test_referenced_tables_qualifies_with_the_view_namespace_and_skips_ctes():
    tables, err = referenced_tables(VIEWS["main.gold.v_orders"]["view_text"], "main.default")
    assert err is None
    assert tables == ["main.sales.customer", "main.sales.orders"]
    tables, err = referenced_tables(VIEWS["main.gold.v_eu"]["view_text"], "main.gold")
    assert (tables, err) == (["main.gold.v_orders"], None)


def test_referenced_tables_refuses_table_valued_functions_and_bad_sql():
    assert referenced_tables("SELECT * FROM read_files('/Volumes/x')", "main.gold")[1]
    assert referenced_tables("SELECT FROM WHERE", "main.gold")[1]
    assert referenced_tables("SELECT * FROM t", None)[1]


def test_resolve_view_leaves_expands_views_on_views():
    out = resolve_view_leaves(_Warehouse(), ["main.gold.v_eu"])
    assert out["leaves"]["main.gold.v_eu"] == ["main.sales.customer", "main.sales.orders"]
    assert out["unresolved"] == {}


def test_resolve_view_leaves_reports_cycles_functions_and_undescribable_views():
    out = resolve_view_leaves(_Warehouse(), ["main.gold.v_loop_a", "main.gold.v_files"])
    assert "main.gold.v_loop_a" in out["unresolved"]
    assert "main.gold.v_files" in out["unresolved"]
    out = resolve_view_leaves(_Warehouse(describable=False), ["main.gold.v_orders"])
    assert out["undescribed"] == ["main.gold.v_orders"]


# ---- source gate ----


def test_plain_views_are_supported_sources():
    out = classify_source_objects(
        ["cat.sch.orders_v", "cat.sch.orders"], {"cat.sch.orders_v": "VIEW", "cat.sch.orders": "MANAGED"}
    )
    assert out["status"] == DERIVED_SOURCES
    assert source_status_supported(out["status"])
    assert out["non_base_source_objects"] == []
    assert out["derived_source_objects"] == ["cat.sch.orders_v"]


def test_merge_keeps_groups_that_read_views():
    patterns = [
        {
            "pattern_id": "p1",
            "full_features": ["J:table(cat.sch.orders_v)", "G:dim(region)", "A:func(SUM,amount)"],
            "frequency": 1,
            "impact_score": 1.0,
            "compute_waste_sec": 1.0,
        }
    ]
    merged = merge_patterns(patterns, catalog_table_types={"cat.sch.orders_v": "VIEW"})
    assert merged and merged[0].get("group_state") != "INVALID"
    assert "not supported as sources" not in str(merged[0].get("suppression_reason") or "")


# ---- validation ----

ORIGINAL = "SELECT region, SUM(amount) AS total FROM main.gold.v_eu GROUP BY region"
REWRITTEN = "SELECT region, MEASURE(total_amount) AS total FROM main.metric_views.mv GROUP BY ALL"


def test_view_source_is_validated_by_watching_the_tables_behind_it():
    wh = _Warehouse(base_rows=[["EU", "10.0"]], mv_rows=[["EU", "10.0"]])
    out = run_equivalence(wh, ORIGINAL, REWRITTEN)
    assert out["outcome"] == MATCH
    assert set(out["source_versions"]) == {"main.sales.customer", "main.sales.orders"}
    assert not any("VERSION AS OF" in s for s in wh.executed)


def test_a_change_behind_the_view_during_the_run_is_inconclusive():
    wh = _Warehouse(versions={"main.sales.orders": [1, 2, 3, 4]}, base_rows=[["EU", "10.0"]], mv_rows=[["EU", "10.0"]])
    out = run_equivalence(wh, ORIGINAL, REWRITTEN)
    assert out["outcome"] == INCONCLUSIVE_DATA_CHANGED


def test_unresolvable_view_runs_twice_and_needs_identical_results():
    stable = _Warehouse(base_rows=[["EU", "10.0"]], mv_rows=[["EU", "10.0"]], describable=False)
    out = run_equivalence(stable, ORIGINAL, REWRITTEN)
    assert out["outcome"] == MATCH
    assert out["unpinned_sources"] == ["main.gold.v_eu"]
    assert sum(1 for s in stable.executed if "MEASURE(" in s) == 2

    moving = _Warehouse(
        base_rows=[[["EU", "10.0"]], [["EU", "11.0"]], [["EU", "12.0"]], [["EU", "13.0"]]],
        mv_rows=[["EU", "10.0"]],
        describable=False,
    )
    out = run_equivalence(moving, ORIGINAL, REWRITTEN)
    assert out["outcome"] == INCONCLUSIVE_DATA_CHANGED


# ---- freshness, staleness, policies ----


def test_view_freshness_is_the_union_of_the_tables_behind_it():
    wh = _Warehouse(
        history={
            "main.sales.orders": [["2", "2026-10-02T05:00:00", "WRITE"], ["1", "2026-10-01T05:00:00", "WRITE"]],
            "main.sales.customer": [["4", "2026-10-02T17:00:00", "MERGE"], ["3", "2026-10-01T17:00:00", "MERGE"]],
        }
    )
    out = freshness_for_sources(wh, ["main.gold.v_orders"], {"main.gold.v_orders": "VIEW"}, "2026-10-01")
    view = out["main.gold.v_orders"]
    assert view["status"] == "ok"
    assert view["update_count"] == 4
    assert view["derived_from"] == ["main.sales.customer", "main.sales.orders"]


def test_unresolvable_view_freshness_is_unknown():
    out = freshness_for_sources(
        _Warehouse(describable=False), ["main.gold.v_orders"], {"main.gold.v_orders": "VIEW"}, None
    )
    assert out["main.gold.v_orders"]["status"] == "unknown"


def test_latest_commit_time_of_a_view_is_the_newest_table_behind_it():
    wh = _Warehouse(
        history={
            "main.sales.orders": [["2", "2026-10-02T05:00:00", "WRITE"]],
            "main.sales.customer": [["4", "2026-10-03T17:00:00", "MERGE"]],
        }
    )
    assert latest_commit_time(wh, "main.gold.v_orders") == "2026-10-03T17:00:00"


class _PolicyWarehouse(_Warehouse):
    def __init__(self, filtered=(), unreadable_catalogs=()):
        super().__init__()
        self.filtered = set(filtered)
        self.unreadable = set(unreadable_catalogs)

    def execute_fetchall(self, sql):
        if "information_schema.row_filters" in sql or "information_schema.column_masks" in sql:
            catalog = sql.split("FROM `", 1)[1].split("`", 1)[0]
            if catalog in self.unreadable:
                raise RuntimeError("PERMISSION_DENIED")
            if "row_filters" in sql:
                return [t.split(".") for t in self.filtered if t.startswith(catalog + ".")]
            return []
        return super().execute_fetchall(sql)


def test_policy_blockers_see_filters_on_tables_behind_a_view():
    from app.backend.routes.workflow import _policy_blockers

    out = _policy_blockers(_PolicyWarehouse(filtered={"main.sales.customer"}), ["main.gold.v_orders"])
    assert out == {"main.gold.v_orders": "row_filter"}


def test_policy_blockers_fail_closed_when_the_policy_tables_cannot_be_read():
    from app.backend.routes.workflow import _policy_blockers

    out = _policy_blockers(_PolicyWarehouse(unreadable_catalogs={"main"}), ["main.sales.orders"])
    assert out == {"main.sales.orders": "policy_unreadable"}


@pytest.mark.parametrize("sources", [["main.gold.v_files"], ["main.gold.v_loop_a"]])
def test_policy_blockers_fail_closed_for_views_that_cannot_be_expanded(sources):
    from app.backend.routes.workflow import _policy_blockers

    out = _policy_blockers(_PolicyWarehouse(), sources)
    assert out == {sources[0]: "view_unresolved"}


# ---- materialized views and streaming tables ----


class _MVWarehouse(_Warehouse):
    """A materialized view main.gold.mv_orders: no Delta history, a refresh time that can move, an event log."""

    def __init__(self, refreshes=("2026-10-24T01:00:00Z",), event_times=(), **kw):
        super().__init__(**kw)
        self.refreshes = list(refreshes)
        self.event_times = list(event_times)

    def get_table_version(self, table):
        if table.replace("`", "").lower() == "main.gold.mv_orders":
            raise RuntimeError("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'DESCRIBE HISTORY' expects a table")
        return super().get_table_version(table)

    def execute(self, sql, **kwargs):
        text = sql.replace("`", "")
        if "main.gold.mv_orders" in text and "DESCRIBE TABLE EXTENDED" in text:
            self.executed.append(sql)
            at = self.refreshes.pop(0) if len(self.refreshes) > 1 else self.refreshes[0]
            meta = {
                "table_name": "mv_orders",
                "type": "MANAGED",
                "view_text": "SELECT * FROM main.sales.orders",
                "refresh_information": {"last_refreshed_at": at, "latest_refresh_status": "Succeeded"},
            }
            return self._frame([("json_metadata", "STRING")], [[json.dumps(meta)]])
        if "main.gold.mv_orders" in text and "DESCRIBE HISTORY" in text:
            raise RuntimeError("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'DESCRIBE HISTORY' expects a table")
        if "event_log(TABLE(main.gold.mv_orders))" in text:
            self.executed.append(sql)
            return self._frame([("timestamp", "STRING")], [[t] for t in self.event_times])
        return super().execute(sql, **kwargs)


MV_ORIGINAL = "SELECT region, SUM(amount) AS total FROM main.gold.mv_orders GROUP BY region"


def test_materialized_views_and_streaming_tables_are_supported_sources_foreign_tables_are_not():
    for table_type in ("MATERIALIZED_VIEW", "MATERIALIZED VIEW", "STREAMING_TABLE", "STREAMING TABLE"):
        out = classify_source_objects(["cat.sch.x"], {"cat.sch.x": table_type})
        assert source_status_supported(out["status"]), table_type
    foreign = classify_source_objects(["cat.sch.f"], {"cat.sch.f": "FOREIGN"})
    assert foreign["status"] == NON_BASE_SOURCE_OBJECT


def test_materialized_view_is_validated_by_watching_its_refresh_time():
    wh = _MVWarehouse(base_rows=[["EU", "10.0"]], mv_rows=[["EU", "10.0"]])
    out = run_equivalence(wh, MV_ORIGINAL, REWRITTEN)
    assert out["outcome"] == MATCH
    assert out["source_refreshes"] == {"main.gold.mv_orders": "2026-10-24T01:00:00Z"}
    assert "unpinned_sources" not in out
    assert sum(1 for s in wh.executed if "MEASURE(" in s) == 1


def test_a_refresh_of_the_materialized_view_during_the_run_is_inconclusive():
    wh = _MVWarehouse(
        refreshes=["t1", "t2", "t3", "t4", "t5", "t6"], base_rows=[["EU", "10.0"]], mv_rows=[["EU", "10.0"]]
    )
    assert run_equivalence(wh, MV_ORIGINAL, REWRITTEN)["outcome"] == INCONCLUSIVE_DATA_CHANGED


def test_latest_change_of_a_materialized_view_is_its_last_refresh():
    assert latest_commit_time(_MVWarehouse(), "main.gold.mv_orders") == "2026-10-24T01:00:00Z"


def test_materialized_view_freshness_comes_from_its_completed_refreshes():
    wh = _MVWarehouse(event_times=["2026-10-03T06:00:00", "2026-10-02T06:00:00", "2026-10-01T06:00:00"])
    out = freshness_for_sources(wh, ["main.gold.mv_orders"], {"main.gold.mv_orders": "MATERIALIZED_VIEW"}, "2026-10-01")
    assert out["main.gold.mv_orders"]["status"] == "ok"
    assert out["main.gold.mv_orders"]["update_count"] == 3
    assert any("details:update_progress:state = 'COMPLETED'" in s for s in wh.executed)


def test_materialized_view_freshness_is_unknown_when_its_event_log_cannot_be_read():
    class _NoLog(_MVWarehouse):
        def execute(self, sql, **kwargs):
            if "event_log(" in sql:
                raise RuntimeError("PERMISSION_DENIED: only the owner can read the event log")
            return super().execute(sql, **kwargs)

    out = freshness_for_sources(_NoLog(), ["main.gold.mv_orders"], {"main.gold.mv_orders": "MATERIALIZED_VIEW"}, None)
    assert out["main.gold.mv_orders"]["status"] == "unknown"


# ---- uniqueness probe timeout ----


def test_uniqueness_probe_is_cancelled_after_the_timeout_and_the_hop_is_unverified():
    from src.join_cardinality import timed_fetchall

    class _Slow:
        def __init__(self):
            self.cancelled = []

        def _cancel(self, statement_id):
            self.cancelled.append(statement_id)

        def execute(self, sql, on_poll=None, **kwargs):
            on_poll("stmt-9", "RUNNING", 61.0)
            return {"result": {"data_array": []}}

    slow = _Slow()
    with pytest.raises(TimeoutError):
        timed_fetchall(slow, timeout_sec=60)("SELECT 1")
    assert slow.cancelled == ["stmt-9"]


def test_timed_out_probe_message_suggests_a_primary_key():
    from src.join_cardinality import MODE_STRICT, evaluate_join_cardinality

    def probe(table, cols):
        raise TimeoutError("uniqueness probe passed 60 seconds")

    joins = [{"name": "customer", "source": "main.sales.customer", "on": "source.ck = customer.ck"}]
    problems = evaluate_join_cardinality(
        joins,
        constraints_fn=lambda t: [],
        probe_fn=probe,
        mode=MODE_STRICT,
        cache={},
        primary_source="main.sales.orders",
    )
    assert problems and "PRIMARY KEY" in problems[0]["detail"] and "timed out" in problems[0]["detail"]


def test_streaming_table_refusing_time_travel_is_rerun_unpinned_and_watched_by_version():
    class _ST(_Warehouse):
        def execute(self, sql, **kwargs):
            if "VERSION AS OF" in sql:
                self.executed.append(sql)
                raise RuntimeError("assertion failed: The reconciliation query was not resolved for the StreamingTable")
            return super().execute(sql, **kwargs)

    VIEWS["main.gold.st_orders"] = {"type": "STREAMING_TABLE"}
    try:
        wh = _ST(versions={"main.gold.st_orders": [7]}, base_rows=[["EU", "10.0"]], mv_rows=[["EU", "10.0"]])
        original = "SELECT region, SUM(amount) AS total FROM main.gold.st_orders GROUP BY region"
        out = run_equivalence(wh, original, REWRITTEN)
        assert out["outcome"] == MATCH
        assert out["source_versions"] == {"main.gold.st_orders": 7}
        assert any("VERSION AS OF" not in s and "MEASURE(" not in s and "st_orders" in s for s in wh.executed)
    finally:
        VIEWS.pop("main.gold.st_orders")
