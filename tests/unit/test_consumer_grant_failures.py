"""Consumer GRANT failures are persisted, shown to admins on the view, and only noticed by other users.
Consumer principals are validated when settings are saved."""

from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from app.backend.routes import management as management_module
from app.backend.routes import settings as settings_module
from app.backend.routes import workflow as workflow_module
from src.mv_diagnostics import should_persist_diagnostics

OWNER = "owner@example.com"
READER = "reader-group"
SECRET_ERROR = "PERMISSION_DENIED warehouse-internal-detail"
MV = {
    "id": 7,
    "mv_name": "main.metric_views.sales_mv",
    "generation_type": "METRIC_VIEW",
    "group_id": None,
    "candidate_id": None,
}


class _Refusing:
    def execute(self, sql, **kwargs):
        raise RuntimeError(SECRET_ERROR)


def test_failed_grant_diagnostic_carries_error_severity(monkeypatch):
    captured = []
    monkeypatch.setattr(workflow_module, "_consumer_principals", lambda creator: [OWNER, READER])
    monkeypatch.setattr(
        workflow_module, "_insert_mv_generation_diagnostic", lambda diagnostics, **kwargs: captured.append(diagnostics)
    )
    monkeypatch.setattr(workflow_module, "_log_activity", lambda *a, **k: None)

    workflow_module._grant_consumer_access(_Refusing(), MV, creator=OWNER, include_error_detail=True)

    assert len(captured) == 1
    diagnostic = captured[0]
    assert diagnostic["severity"] == "error"
    assert diagnostic["failure_code"] == "CONSUMER_GRANT_FAILED"
    assert {item["principal"] for item in diagnostic["technical"]["failed"]} == {OWNER, READER}
    # Without the severity key the persistence gate drops the row; with it the row is kept.
    assert should_persist_diagnostics(diagnostic) is True


def test_grant_success_records_no_diagnostic(monkeypatch):
    captured = []
    monkeypatch.setattr(workflow_module, "_consumer_principals", lambda creator: [READER])
    monkeypatch.setattr(
        workflow_module, "_insert_mv_generation_diagnostic", lambda diagnostics, **kwargs: captured.append(diagnostics)
    )

    class Accepting:
        def execute(self, sql, **kwargs):
            return {}

    result = workflow_module._grant_consumer_access(Accepting(), MV, creator=OWNER, include_error_detail=True)
    assert result["granted"] == [READER]
    assert captured == []


# --- GET /api/mv/{id} -----------------------------------------------------------------------

_MV_ROW = {
    "id": 7,
    "mv_name": "main.metric_views.sales_mv",
    "status": "CREATED",
    "created_by": OWNER,
    "ddl": None,
    "approved_ddl": None,
    "field_map": None,
    "candidate_id": None,
    "group_id": None,
}


def _detail_fakes(monkeypatch, *, admin, technical):
    def fake_one(sql, params=None):
        if "mv_generation_diagnostics" in sql:
            return {"technical": technical} if technical is not None else None
        if "mv_status" in sql:
            return dict(_MV_ROW)
        return None

    monkeypatch.setattr(management_module, "fetch_one", fake_one)
    monkeypatch.setattr(management_module, "fetch_all", lambda sql, params=None: [])
    ctx = SimpleNamespace(is_admin=admin, identities=frozenset({OWNER}), user_email=OWNER)
    monkeypatch.setattr(management_module, "caller_context_or_none", lambda request: ctx)


_FAILED_TECHNICAL = {
    "failed": [{"principal": READER, "error": SECRET_ERROR}],
    "mv_name": "main.metric_views.sales_mv",
}


def test_admin_sees_failed_consumer_grants_on_the_view(monkeypatch):
    _detail_fakes(monkeypatch, admin=True, technical=_FAILED_TECHNICAL)
    detail = management_module.get_mv_detail(7, request=None)
    assert detail["consumer_grant_failures"] == [{"principal": READER, "error": SECRET_ERROR}]
    assert detail["consumer_grant_notice"] is None


def test_other_users_get_a_generic_notice_and_no_principal_or_error_text(monkeypatch):
    _detail_fakes(monkeypatch, admin=False, technical=_FAILED_TECHNICAL)
    detail = management_module.get_mv_detail(7, request=None)
    assert detail["consumer_grant_failures"] == []
    assert detail["consumer_grant_notice"] == management_module.CONSUMER_GRANT_NON_ADMIN_NOTICE
    assert READER not in str(detail)
    assert SECRET_ERROR not in str(detail)


def test_no_failed_grants_means_no_notice_for_anyone(monkeypatch):
    _detail_fakes(monkeypatch, admin=False, technical=None)
    detail = management_module.get_mv_detail(7, request=None)
    assert detail["consumer_grant_failures"] == []
    assert detail["consumer_grant_notice"] is None


def test_stored_technical_text_is_parsed_when_it_comes_back_as_a_string(monkeypatch):
    import json

    _detail_fakes(monkeypatch, admin=True, technical=json.dumps(_FAILED_TECHNICAL))
    detail = management_module.get_mv_detail(7, request=None)
    assert detail["consumer_grant_failures"][0]["principal"] == READER


# --- consumer_principals validation at save time --------------------------------------------


def _items(value):
    return [SimpleNamespace(key="consumer_principals", value=value)]


@pytest.mark.parametrize(
    "value",
    [
        "",
        "   ",
        "analyst@example.com",
        "analyst@example.com, 0577b3ef-403c-4dbd-8185-05be6ad2625d",
        "Data Readers, finance_team, ops-team.emea",
    ],
)
def test_valid_consumer_principals_are_accepted(value):
    settings_module._validate_consumer_principals(_items(value))


@pytest.mark.parametrize(
    "value",
    [
        "analyst@example.com,,ops@example.com",
        "analyst@example.com,",
        ",analyst@example.com",
        "not an email;drop table",
        "bad'quote",
        "two@@example.com",
        "g" * 256,
    ],
)
def test_invalid_consumer_principals_are_refused_with_400(value):
    with pytest.raises(HTTPException) as excinfo:
        settings_module._validate_consumer_principals(_items(value))
    assert excinfo.value.status_code == 400


def test_other_keys_are_not_checked_by_the_principal_rule():
    settings_module._validate_consumer_principals([SimpleNamespace(key="output_schema", value=",,")])
