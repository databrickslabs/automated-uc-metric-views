"""On start, the app grants the Postgres role of the jobs' service principal access to the tables and sequences it owns."""

import json
from types import SimpleNamespace

import pytest

from app.backend import discovery_pipelines as dp
from app.backend import schema

JOB_SP = "cccccccc-1111-4222-8333-444444444444"
OTHER_SP = "dddddddd-1111-4222-8333-444444444444"


def test_grants_cover_rows_and_sequences_and_nothing_else():
    assert schema.job_role_grants(JOB_SP) == [
        f'GRANT USAGE ON SCHEMA automated_uc_metric_views TO "{JOB_SP}"',
        f'GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA automated_uc_metric_views TO "{JOB_SP}"',
        f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA automated_uc_metric_views TO "{JOB_SP}"',
    ]


@pytest.mark.parametrize("role", ["someone@example.com", f'{JOB_SP}" TO PUBLIC; --', "", "aumv-job"])
def test_grants_refuse_anything_but_an_application_id(role):
    with pytest.raises(ValueError):
        schema.job_role_grants(role)


@pytest.fixture
def pg(monkeypatch):
    state = {"roles": {JOB_SP}, "executed": []}
    monkeypatch.setattr(schema, "fetch_val", lambda sql, params=None: 1 if params[0] in state["roles"] else None)
    monkeypatch.setattr(schema, "execute", lambda sql, params=None: state["executed"].append(sql))
    return state


def test_each_known_role_is_granted_once(pg):
    assert schema.grant_job_roles([JOB_SP, JOB_SP, ""]) == [JOB_SP]
    assert pg["executed"] == schema.job_role_grants(JOB_SP)


def test_a_role_postgres_does_not_know_is_skipped_with_a_warning(pg, caplog):
    with caplog.at_level("WARNING"):
        assert schema.grant_job_roles([OTHER_SP]) == []
    assert pg["executed"] == [] and f"No Postgres role {OTHER_SP}" in caplog.text


def _jobs(by_id):
    def get(job_id):
        settings, run_as_user_name = by_id[job_id]
        return SimpleNamespace(
            settings=SimpleNamespace(as_dict=lambda: json.loads(json.dumps(settings))),
            run_as_user_name=run_as_user_name,
        )

    return SimpleNamespace(get=get)


def test_job_identities_are_the_service_principals_of_both_jobs(monkeypatch):
    monkeypatch.setenv("DISCOVERY_JOB_ID", "1")
    monkeypatch.setenv("ADOPTION_JOB_ID", "2")
    ws = SimpleNamespace(jobs=_jobs({1: ({"run_as": {"service_principal_name": JOB_SP}}, JOB_SP), 2: ({}, OTHER_SP)}))
    assert dp.job_identities(ws) == [JOB_SP, OTHER_SP]


def test_jobs_that_run_as_a_user_need_no_grant(monkeypatch):
    monkeypatch.setenv("DISCOVERY_JOB_ID", "1")
    monkeypatch.delenv("ADOPTION_JOB_ID", raising=False)
    ws = SimpleNamespace(jobs=_jobs({1: ({}, "someone@example.com")}))
    assert dp.job_identities(ws) == []


def test_bootstrap_grants_first_and_a_grant_failure_does_not_stop_it(monkeypatch, caplog):
    calls = []
    monkeypatch.setattr(dp, "job_identities", lambda ws: [JOB_SP])

    def broken(roles):
        calls.append(("grant", list(roles)))
        raise RuntimeError("lakebase down")

    monkeypatch.setattr(dp, "grant_job_roles", broken)
    monkeypatch.setattr(dp, "ensure_default_pipeline", lambda ws: calls.append(("default",)) or {})
    with caplog.at_level("ERROR"):
        dp.bootstrap_pipelines(SimpleNamespace())
    assert calls == [("grant", [JOB_SP]), ("default",)]
    assert "Job role grants failed" in caplog.text
