from app.backend.routes import management as management_module
from tests.unit.identity_helpers import make_request


def test_ranked_mv_list_sql_dedupes_by_group_id_else_mv_name():
    sql = management_module._ranked_mv_list_sql("1=1")

    assert "ROW_NUMBER() OVER" in sql
    assert "COALESCE(NULLIF(group_id, ''), mv_name)" in sql
    assert "WHERE rn = 1" in sql


def test_list_mvs_uses_ranked_query_for_total_and_rows(monkeypatch, identities):
    captured: dict[str, tuple[str, list] | str | list] = {}

    def _fake_fetch_val(sql, params=None):
        captured["count_sql"] = sql
        captured["count_params"] = list(params or [])
        return 1

    def _fake_fetch_all(sql, params=None):
        captured["rows_sql"] = sql
        captured["rows_params"] = list(params or [])
        return [
            {
                "id": 7,
                "candidate_id": None,
                "group_id": "group-1",
                "mv_name": "main.test.mv_one",
                "status": "FINALIZED",
                "ddl": "SELECT 1",
                "generation_type": "METRIC_VIEW",
                "error_message": None,
                "created_at": None,
                "refreshed_at": None,
                "validated_at": None,
                "finalized_at": None,
                "deprecated_at": None,
                "created_by": "user@example.com",
                "usage_state": "ACTIVE",
                "rewrite_probe_status": "VERIFIED",
                "rewrite_hit_rate": 1.0,
                "last_observed_query_at": None,
            }
        ]

    monkeypatch.setattr(management_module, "fetch_val", _fake_fetch_val)
    monkeypatch.setattr(management_module, "fetch_all", _fake_fetch_all)

    # list_mvs is a sync handler (FastAPI runs it in the threadpool), so it is called directly.
    result = management_module.list_mvs(make_request("tok-other"), status="FINALIZED", limit=10, offset=5)

    assert result.total == 1
    assert len(result.items) == 1
    assert "ROW_NUMBER() OVER" in captured["count_sql"]
    assert "WHERE rn = 1" in captured["rows_sql"]
    assert captured["count_params"] == ["FINALIZED"]
    assert captured["rows_params"] == ["FINALIZED", 10, 5]
