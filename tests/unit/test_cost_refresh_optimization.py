from app.backend.routes import cost as cost_module


def _statement_result(columns, rows):
    return {
        "manifest": {"schema": {"columns": [{"name": column} for column in columns]}},
        "result": {"data_array": rows},
    }


def test_load_build_statement_costs_batches_history_and_usage_queries(monkeypatch):
    monkeypatch.setattr(
        cost_module,
        "_fetch_build_events",
        lambda days: [
            {
                "mv_status_id": 1,
                "mv_name": "main.test.mv_one",
                "phase": "create",
                "statement_id": "stmt-1",
                "created_at": "2026-04-16T10:00:00+00:00",
            },
            {
                "mv_status_id": 2,
                "mv_name": "main.test.mv_two",
                "phase": "validate",
                "statement_id": "stmt-2",
                "created_at": "2026-04-16T10:05:00+00:00",
            },
        ],
    )

    class _FakeExecutor:
        def __init__(self):
            self.calls = []

        def execute(self, sql: str):
            self.calls.append(sql)
            if "FROM system.query.history" in sql:
                return _statement_result(
                    [
                        "statement_id",
                        "start_time",
                        "end_time",
                        "warehouse_id",
                        "total_duration_ms",
                        "total_task_duration_ms",
                    ],
                    [
                        [
                            "stmt-1",
                            "2026-04-16T10:00:00+00:00",
                            "2026-04-16T10:05:00+00:00",
                            "warehouse-1",
                            300000,
                            290000,
                        ],
                        [
                            "stmt-2",
                            "2026-04-16T10:05:00+00:00",
                            "2026-04-16T10:10:00+00:00",
                            "warehouse-1",
                            300000,
                            280000,
                        ],
                    ],
                )
            if "FROM system.billing.usage" in sql:
                return _statement_result(
                    [
                        "warehouse_id",
                        "usage_start_time",
                        "usage_end_time",
                        "usage_quantity",
                        "unit_price",
                        "usage_unit",
                    ],
                    [
                        [
                            "warehouse-1",
                            "2026-04-16T10:00:00+00:00",
                            "2026-04-16T10:10:00+00:00",
                            10.0,
                            2.0,
                            "DBU",
                        ]
                    ],
                )
            raise AssertionError(f"unexpected SQL: {sql}")

        def get_columns(self, result):
            return [col["name"] for col in result["manifest"]["schema"]["columns"]]

    executor = _FakeExecutor()

    rows = cost_module._load_build_statement_costs(executor, 30)

    assert len(executor.calls) == 2
    assert rows[0]["cost_usd"] == 10.0
    assert rows[0]["advanced_dbus"] == 5.0
    assert rows[1]["cost_usd"] == 10.0
    assert rows[1]["advanced_dbus"] == 5.0


def test_sync_mv_refresh_costs_batches_finalized_views(monkeypatch):
    monkeypatch.setattr(
        cost_module,
        "fetch_all",
        lambda sql, params=None: [
            {"id": 1, "mv_name": "main.test.mv_one"},
            {"id": 2, "mv_name": "main.test.mv_two"},
        ],
    )
    snapshots = []
    monkeypatch.setattr(
        cost_module,
        "_record_refresh_snapshot",
        lambda **kwargs: snapshots.append(kwargs),
    )

    pipeline_ids = {
        "main.test.mv_one": "11111111-2222-3333-4444-555555555555",
        "main.test.mv_two": "66666666-7777-8888-9999-000000000000",
    }

    class _FakeExecutor:
        def __init__(self):
            self.calls = []
            self.describes = []

        def execute_fetchall(self, sql: str):
            # DESCRIBE EXTENDED returns the refresh link that carries the exact pipeline id.
            self.describes.append(sql)
            mv_name = sql.replace("DESCRIBE EXTENDED ", "").strip()
            return [["Latest Refresh", f"https://ws.example.com/#joblist/pipelines/{pipeline_ids[mv_name]}"]]

        def execute(self, sql: str):
            self.calls.append(sql)
            assert "WITH finalized_batch AS" in sql
            # Billing is matched on the exact pipeline id, never on name substrings.
            assert "u.usage_metadata.dlt_pipeline_id = fb.pipeline_id" in sql
            assert "LIKE" not in sql
            return _statement_result(
                [
                    "mv_status_id",
                    "snapshot_date",
                    "refresh_count",
                    "total_dbus",
                    "total_cost_usd",
                    "avg_dbu_per_refresh",
                    "compute_type",
                ],
                [
                    [1, "2026-04-16", 2, 4.0, 1.0, 2.0, "WAREHOUSE"],
                    [2, "2026-04-16", 1, 2.0, 0.5, 2.0, "WAREHOUSE"],
                ],
            )

        def get_columns(self, result):
            return [col["name"] for col in result["manifest"]["schema"]["columns"]]

    executor = _FakeExecutor()

    result = cost_module._sync_mv_refresh_costs(executor, 30)

    assert len(executor.calls) == 1
    assert len(executor.describes) == 2
    assert "11111111-2222-3333-4444-555555555555" in executor.calls[0]
    assert "66666666-7777-8888-9999-000000000000" in executor.calls[0]
    assert result == {"synced_views": 2, "total_views": 2}
    assert [row["mv_status_id"] for row in snapshots] == [1, 2]


def test_aggregate_build_events_collapses_duplicate_view_rows():
    rows = cost_module._aggregate_build_events(
        [
            {
                "mv_status_id": 1,
                "mv_name": "main.test.mv_one",
                "phase": "compile_probe",
                "created_at": "2026-04-16T10:05:00+00:00",
                "cost_usd": 1.25,
                "advanced_dbus": 2.5,
                "query_duration_ms": 50.0,
                "task_duration_ms": 40.0,
            },
            {
                "mv_status_id": 1,
                "mv_name": "main.test.mv_one",
                "phase": "create",
                "created_at": "2026-04-16T10:00:00+00:00",
                "cost_usd": 2.75,
                "advanced_dbus": 5.5,
                "query_duration_ms": 100.0,
                "task_duration_ms": 90.0,
            },
            {
                "mv_status_id": 2,
                "mv_name": "main.test.mv_two",
                "phase": "create",
                "created_at": "2026-04-16T09:55:00+00:00",
                "cost_usd": 3.0,
                "advanced_dbus": 6.0,
                "query_duration_ms": 80.0,
                "task_duration_ms": 70.0,
            },
        ]
    )

    assert len(rows) == 2
    assert rows[0]["mv_name"] == "main.test.mv_one"
    assert rows[0]["step_count"] == 2
    assert rows[0]["latest_phase"] == "compile_probe"
    assert rows[0]["cost_usd"] == 4.0
    assert rows[0]["advanced_dbus"] == 8.0
