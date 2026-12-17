"""Tests for the operator scripts: grant_identities.py, check_deploy_inputs.py and truncate_discovery_data.py.

No workspace or Lakebase is contacted. The SDK and psycopg2 are replaced by small fakes.
"""

from __future__ import annotations

import importlib.util
import re
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---------------------------------------------------------------------------
# grant_identities.py
# ---------------------------------------------------------------------------


def test_job_identity_gets_source_schema_grants_when_source_schemas_given():
    grants = _load("grant_identities")
    statements = grants.build_statements("app-sp", "job-sp", "main", ["src_cat.sales"])
    job_lines = [s for s in statements if "`job-sp`" in s]
    assert "GRANT USE CATALOG ON CATALOG src_cat TO `job-sp`" in job_lines
    assert "GRANT USE SCHEMA ON SCHEMA src_cat.sales TO `job-sp`" in job_lines
    assert "GRANT SELECT ON SCHEMA src_cat.sales TO `job-sp`" in job_lines
    # The job reads information_schema metadata of each source catalog.
    assert "GRANT BROWSE ON CATALOG src_cat TO `job-sp`" in job_lines
    assert not [s for s in statements if "BROWSE" in s and "`app-sp`" in s]


def test_browse_is_granted_once_per_source_catalog():
    grants = _load("grant_identities")
    statements = grants.build_statements("app-sp", "job-sp", "main", ["src_cat.sales", "src_cat.gold", "other.x"])
    browse = [s for s in statements if s.startswith("GRANT BROWSE")]
    assert browse == ["GRANT BROWSE ON CATALOG src_cat TO `job-sp`", "GRANT BROWSE ON CATALOG other TO `job-sp`"]


def test_no_source_schema_grants_without_source_schemas():
    grants = _load("grant_identities")
    statements = grants.build_statements("app-sp", "job-sp", "main", [])
    assert not [s for s in statements if "src_cat" in s or "SCHEMA src" in s]


@pytest.mark.parametrize("principal", ["PUBLIC", "public", "users", "account users", "Account Users"])
def test_broad_principals_are_refused_by_default(principal):
    grants = _load("grant_identities")
    with pytest.raises(SystemExit) as exc:
        grants.build_statements(principal, "job-sp", "main", [])
    assert "--allow-broad-principal" in str(exc.value)
    with pytest.raises(SystemExit):
        grants.build_statements("app-sp", principal, "main", [])


def test_broad_principals_are_allowed_only_with_the_flag():
    grants = _load("grant_identities")
    statements = grants.build_statements("users", "job-sp", "main", [], allow_broad_principal=True)
    assert any("`users`" in s for s in statements)


class _FakeStatus:
    def __init__(self, value, message=""):
        self.state = types.SimpleNamespace(value=value)
        self.error = types.SimpleNamespace(message=message) if message else None


class _FakeResponse:
    def __init__(self, statement_id, state, message=""):
        self.statement_id = statement_id
        self.status = _FakeStatus(state, message)


class _FakeStatementApi:
    def __init__(self, polls):
        self._polls = list(polls)
        self.get_calls = []

    def get_statement(self, statement_id):
        self.get_calls.append(statement_id)
        return self._polls.pop(0)


class _FakeClient:
    def __init__(self, polls):
        self.statement_execution = _FakeStatementApi(polls)


def test_pending_statement_is_polled_until_it_finishes():
    grants = _load("grant_identities")
    client = _FakeClient([_FakeResponse("s1", "RUNNING"), _FakeResponse("s1", "SUCCEEDED")])
    sleeps = []
    clock_values = iter([0.0, 1.0, 2.0])
    response, state = grants.wait_for_statement(
        client,
        _FakeResponse("s1", "PENDING"),
        sleep=sleeps.append,
        clock=lambda: next(clock_values),
        max_wait=60,
        interval=5,
    )
    assert state == "SUCCEEDED"
    assert client.statement_execution.get_calls == ["s1", "s1"]
    assert sleeps == [5, 5]


def test_statement_still_running_at_the_deadline_is_timed_out_not_succeeded():
    grants = _load("grant_identities")
    client = _FakeClient([_FakeResponse("s2", "RUNNING")] * 50)
    clock_values = iter([0.0, 10.0, 20.0, 400.0])
    _, state = grants.wait_for_statement(
        client,
        _FakeResponse("s2", "PENDING"),
        sleep=lambda _s: None,
        clock=lambda: next(clock_values),
        max_wait=300,
        interval=5,
    )
    assert state == "TIMED_OUT"


def test_failed_statement_reports_its_terminal_state_without_polling():
    grants = _load("grant_identities")
    client = _FakeClient([])
    _, state = grants.wait_for_statement(
        client,
        _FakeResponse("s3", "FAILED", "PERMISSION_DENIED"),
        sleep=lambda _s: None,
        clock=lambda: 0.0,
    )
    assert state == "FAILED"
    assert client.statement_execution.get_calls == []


def test_grant_script_has_a_bounded_wait():
    grants = _load("grant_identities")
    assert 0 < grants.MAX_WAIT_SECONDS <= 600


# ---------------------------------------------------------------------------
# check_deploy_inputs.py
# ---------------------------------------------------------------------------

UUID = "0f3e6c1a-2b4d-4e5f-8a9b-1c2d3e4f5a6b"


@pytest.fixture
def clean_env(monkeypatch):
    for key in (
        "BUNDLE_VAR_warehouse_id",
        "BUNDLE_VAR_run_as_service_principal_id",
        "BUNDLE_VAR_run_as_lakebase_role_id",
        "BUNDLE_VAR_lakebase_database_owner",
    ):
        monkeypatch.delenv(key, raising=False)


def test_dev_passes_with_a_warehouse_and_an_owner_and_no_run_as(clean_env):
    checks = _load("check_deploy_inputs")
    assert checks.check("dev", {"warehouse_id": "abc123", "lakebase_database_owner": "aumv-owner"}) == []


def test_dev_refuses_an_empty_lakebase_database_owner(clean_env):
    checks = _load("check_deploy_inputs")
    assert any(
        "lakebase_database_owner is empty" in p
        for p in checks.check("dev", {"warehouse_id": "abc123", "lakebase_database_owner": "  "})
    )
    assert any("lakebase_database_owner is empty" in p for p in checks.check("dev", {"warehouse_id": "abc123"}))


def test_empty_warehouse_fails_on_every_target(clean_env):
    checks = _load("check_deploy_inputs")
    for target, extra in (("dev", {}), ("prod", {"run_as_service_principal_id": UUID})):
        problems = checks.check(target, {"warehouse_id": "   ", **extra})
        assert any("warehouse_id is empty" in p for p in problems), target


def test_prod_refuses_an_empty_run_as_service_principal(clean_env):
    checks = _load("check_deploy_inputs")
    problems = checks.check("prod", {"warehouse_id": "abc123", "run_as_service_principal_id": ""})
    assert any("run_as_service_principal_id is empty" in p for p in problems)


def test_prod_refuses_a_run_as_value_that_is_not_an_application_id(clean_env):
    checks = _load("check_deploy_inputs")
    problems = checks.check("prod", {"warehouse_id": "abc123", "run_as_service_principal_id": "aumv-job"})
    assert any("must be an application ID" in p for p in problems)


def test_prod_passes_with_a_uuid_and_a_slug_role(clean_env):
    checks = _load("check_deploy_inputs")
    problems = checks.check(
        "prod",
        {
            "warehouse_id": "abc123",
            "run_as_service_principal_id": UUID,
            "run_as_lakebase_role_id": "aumv-job",
        },
    )
    assert problems == []


def test_prod_refuses_a_uuid_as_the_lakebase_role(clean_env):
    checks = _load("check_deploy_inputs")
    problems = checks.check(
        "prod",
        {
            "warehouse_id": "abc123",
            "run_as_service_principal_id": UUID,
            "run_as_lakebase_role_id": UUID,
        },
    )
    assert any("run_as_lakebase_role_id must be a lowercase Lakebase role slug" in p for p in problems)


def test_environment_variables_are_read_when_no_flag_is_given(monkeypatch):
    checks = _load("check_deploy_inputs")
    monkeypatch.setenv("BUNDLE_VAR_warehouse_id", "from-env")
    monkeypatch.setenv("BUNDLE_VAR_run_as_service_principal_id", UUID)
    assert checks.check("prod", {}) == []


def test_main_exits_non_zero_with_one_line_per_problem(clean_env, capsys):
    checks = _load("check_deploy_inputs")
    code = checks.main(["-t", "prod", "--var", "warehouse_id=", "--var", "run_as_service_principal_id="])
    assert code == 1
    err = capsys.readouterr().err
    assert err.count("DEPLOY INPUT ERROR (prod)") == 2


def test_main_exits_zero_when_inputs_are_right(clean_env):
    checks = _load("check_deploy_inputs")
    assert (
        checks.main(["-t", "dev", "--var", "warehouse_id=abc123", "--var", "lakebase_database_owner=aumv-owner"]) == 0
    )


# ---------------------------------------------------------------------------
# truncate_discovery_data.py
# ---------------------------------------------------------------------------


class _FakeCursor:
    def __init__(self, log, tables, counts):
        self._log = log
        self._tables = tables
        self._counts = counts
        self._last = None

    def execute(self, sql, params=None):
        self._log.append(sql)
        self._last = sql

    def fetchall(self):
        return [(t,) for t in self._tables]

    def fetchone(self):
        if "COUNT(*)" in self._last:
            table = self._last.split("FROM ")[1].split(".")[-1].strip()
            return (self._counts.get(table, 0),)
        return (0,)

    def close(self):
        pass


class _FakeConn:
    def __init__(self, log, tables, counts):
        self._log = log
        self._tables = tables
        self._counts = counts
        self.autocommit = False

    def cursor(self):
        return _FakeCursor(self._log, self._tables, self._counts)

    def close(self):
        pass


@pytest.fixture
def fake_db(monkeypatch):
    log: list[str] = []
    tables = ["mv_candidates", "mv_status", "discovery_config", "discovery_pipelines"]
    counts = {"mv_candidates": 12, "mv_status": 3, "discovery_config": 9, "discovery_pipelines": 2}

    psycopg2 = types.ModuleType("psycopg2")
    psycopg2.connect = lambda **kwargs: _FakeConn(log, tables, counts)
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)

    class _Endpoint:
        status = types.SimpleNamespace(hosts=types.SimpleNamespace(host="lakebase.example"))

    class _WorkspaceClient:
        def __init__(self, *a, **k):
            self.postgres = types.SimpleNamespace(
                get_endpoint=lambda name: _Endpoint(),
                generate_database_credential=lambda endpoint: types.SimpleNamespace(token="t"),
            )
            self.current_user = types.SimpleNamespace(me=lambda: types.SimpleNamespace(user_name="u"))

    sdk = types.ModuleType("databricks.sdk")
    sdk.WorkspaceClient = _WorkspaceClient
    databricks = types.ModuleType("databricks")
    databricks.sdk = sdk
    monkeypatch.setitem(sys.modules, "databricks", databricks)
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/p/branches/b/endpoints/e")
    return log


def test_truncate_is_a_dry_run_by_default(fake_db, capsys):
    truncate = _load("truncate_discovery_data")
    assert truncate.main([]) == 0
    out = capsys.readouterr().out
    assert "Endpoint: projects/p/branches/b/endpoints/e" in out
    assert "automated_uc_metric_views.mv_candidates: 12 rows" in out
    assert "automated_uc_metric_views.mv_status: 3 rows" in out
    assert "Nothing changed" in out
    assert not any(sql.startswith("TRUNCATE") for sql in fake_db)


def test_truncate_runs_only_with_yes_and_without_cascade(fake_db, capsys):
    truncate = _load("truncate_discovery_data")
    assert truncate.main(["--yes"]) == 0
    truncates = [sql for sql in fake_db if sql.startswith("TRUNCATE")]
    assert len(truncates) == 1
    assert "CASCADE" not in truncates[0]
    assert "discovery_config" not in truncates[0]
    assert "discovery_pipelines" not in truncates[0]
    assert "automated_uc_metric_views.mv_candidates" in truncates[0]
    out = capsys.readouterr().out
    assert "discovery_config preserved: 9 rows" in out and "discovery_pipelines preserved: 2 rows" in out


def test_truncate_source_has_no_cascade_and_documents_the_flag():
    source = (ROOT / "scripts/truncate_discovery_data.py").read_text()
    assert "CASCADE" not in re.sub(r"#[^\n]*|\"\"\"[\s\S]*?\"\"\"", "", source).replace("no CASCADE", "")
    assert "--yes" in source


def test_truncate_without_an_endpoint_exits_two(monkeypatch, capsys):
    monkeypatch.delenv("LAKEBASE_ENDPOINT", raising=False)
    truncate = _load("truncate_discovery_data")
    assert truncate.main([]) == 2


# ---------------------------------------------------------------------------
# grant_identities.py: Service Principal User for discovery pipeline jobs
# ---------------------------------------------------------------------------

ACCOUNT = "aaaaaaaa-1111-4222-8333-444444444444"
APP_SP = "bbbbbbbb-1111-4222-8333-444444444444"
JOB_SP = "cccccccc-1111-4222-8333-444444444444"


def test_service_principal_user_is_added_once_and_keeps_other_rules():
    grants = _load("grant_identities")
    current = {
        "name": "rs",
        "etag": "e1",
        "grant_rules": [{"role": "roles/servicePrincipal.manager", "principals": ["users/a"]}],
    }
    updated = grants.with_service_principal_user(current, APP_SP)
    assert updated["etag"] == "e1"
    assert {"role": "roles/servicePrincipal.manager", "principals": ["users/a"]} in updated["grant_rules"]
    assert {"role": "roles/servicePrincipal.user", "principals": [f"servicePrincipals/{APP_SP}"]} in updated[
        "grant_rules"
    ]
    assert grants.with_service_principal_user(updated, APP_SP) is None
    joined = grants.with_service_principal_user(
        {"name": "rs", "grant_rules": [{"role": "roles/servicePrincipal.user", "principals": ["users/a"]}]}, APP_SP
    )
    assert joined["grant_rules"] == [
        {"role": "roles/servicePrincipal.user", "principals": ["users/a", f"servicePrincipals/{APP_SP}"]}
    ]


def test_rule_set_name_takes_uuids_only():
    grants = _load("grant_identities")
    assert grants.rule_set_name(ACCOUNT, JOB_SP) == f"accounts/{ACCOUNT}/servicePrincipals/{JOB_SP}/ruleSets/default"
    with pytest.raises(SystemExit):
        grants.rule_set_name("acct/../x", JOB_SP)
    with pytest.raises(SystemExit):
        grants.rule_set_name(ACCOUNT, "someone@example.com")


def test_dry_run_prints_the_role_grant_for_a_service_principal_job(capsys, monkeypatch):
    grants = _load("grant_identities")
    argv = [
        "x",
        "--warehouse-id",
        "w",
        "--app-principal",
        APP_SP,
        "--job-principal",
        JOB_SP,
        "--catalog",
        "main",
        "--account-id",
        ACCOUNT,
        "--dry-run",
    ]
    monkeypatch.setattr(sys, "argv", argv)
    assert grants.main() == 0
    assert f"add servicePrincipals/{APP_SP} to roles/servicePrincipal.user" in capsys.readouterr().out


def test_role_grant_reads_then_updates_the_rule_set():
    grants = _load("grant_identities")
    calls = []

    class _Proxy:
        def get_rule_set(self, name, etag):
            calls.append(("get", name))
            return types.SimpleNamespace(as_dict=lambda: {"name": name, "etag": "e9", "grant_rules": []})

        def update_rule_set(self, name, rule_set):
            calls.append(("update", name, rule_set.as_dict()))

    w = types.SimpleNamespace(account_access_control_proxy=_Proxy())
    assert "is Service Principal User" in grants.grant_service_principal_user(w, ACCOUNT, APP_SP, JOB_SP)
    assert calls[0][0] == "get" and calls[1][0] == "update"
    assert calls[1][2]["etag"] == "e9"


# ---------------------------------------------------------------------------
# grant_identities.py: databricks_pii_access membership (--pii-group)
# ---------------------------------------------------------------------------

PII_GROUP_ROW = {"id": "g1", "displayName": "databricks_pii_access", "meta": {"resourceType": "Group"}}


def test_pii_membership_adds_a_missing_member_and_keeps_an_existing_one():
    grants = _load("grant_identities")
    assert grants.pii_membership({**PII_GROUP_ROW, "members": [{"value": "9"}]}, "7")[0] == "add"
    action, message = grants.pii_membership({**PII_GROUP_ROW, "members": [{"value": "7"}]}, "7")
    assert action == "member" and "already a member" in message


def test_pii_membership_refuses_a_missing_or_workspace_local_group():
    grants = _load("grant_identities")
    action, message = grants.pii_membership(None, "7")
    assert action == "missing" and "account admin" in message
    local = {**PII_GROUP_ROW, "meta": {"resourceType": "WorkspaceGroup"}}
    action, message = grants.pii_membership(local, "7")
    assert action == "local" and "does not unmask" in message


def _fake_scim(group, sp_ids=("71",), user_ids=()):
    patched = []

    def _rows(ids):
        return [types.SimpleNamespace(id=i) for i in ids]

    listed = {k: v for k, v in (group or {}).items() if k != "members"}

    class _Groups:
        def list(self, filter, attributes):
            assert filter == 'displayName eq "databricks_pii_access"' and "members" not in attributes
            return [types.SimpleNamespace(as_dict=lambda: dict(listed))] if group else []

    class _Api:
        def do(self, method, path, body=None):
            assert path == "/api/2.0/account/scim/v2/Groups/g1"
            if method == "GET":
                return {"members": group.get("members", [])}
            patched.append((path, body["Operations"]))
            return {}

    class _Principals:
        def __init__(self, ids, field):
            self.ids, self.field = ids, field

        def list(self, filter, attributes):
            assert filter.startswith(self.field)
            return _rows(self.ids)

    w = types.SimpleNamespace(
        groups=_Groups(),
        api_client=_Api(),
        service_principals=_Principals(sp_ids, "applicationId eq "),
        users=_Principals(user_ids, "userName eq "),
    )
    return w, patched


def test_add_to_pii_group_patches_the_account_group_with_the_service_principal():
    grants = _load("grant_identities")
    w, patched = _fake_scim({**PII_GROUP_ROW, "members": []})
    assert "is a member" in grants.add_to_pii_group(w, JOB_SP)
    assert patched == [
        ("/api/2.0/account/scim/v2/Groups/g1", [{"op": "add", "path": "members", "value": [{"value": "71"}]}])
    ]


def test_add_to_pii_group_does_nothing_for_a_member_and_fails_without_the_group():
    grants = _load("grant_identities")
    w, patched = _fake_scim({**PII_GROUP_ROW, "members": [{"value": "71"}]})
    assert "already a member" in grants.add_to_pii_group(w, JOB_SP) and patched == []
    w, patched = _fake_scim(None)
    with pytest.raises(RuntimeError, match="account admin"):
        grants.add_to_pii_group(w, JOB_SP)
    assert patched == []


def test_add_to_pii_group_looks_a_user_up_by_user_name():
    grants = _load("grant_identities")
    w, patched = _fake_scim({**PII_GROUP_ROW, "members": []}, sp_ids=(), user_ids=("55",))
    grants.add_to_pii_group(w, "someone@example.com")
    assert patched[0][1][0]["value"] == [{"value": "55"}]
    w, _ = _fake_scim({**PII_GROUP_ROW, "members": []}, sp_ids=())
    with pytest.raises(RuntimeError, match="not in this workspace"):
        grants.add_to_pii_group(w, JOB_SP)


def test_dry_run_prints_the_pii_group_membership(capsys, monkeypatch):
    grants = _load("grant_identities")
    argv = ["x", "--warehouse-id", "w", "--app-principal", APP_SP, "--job-principal", JOB_SP, "--catalog", "main"]
    monkeypatch.setattr(sys, "argv", argv + ["--pii-group", "--dry-run"])
    assert grants.main() == 0
    assert f"-- group databricks_pii_access: add {JOB_SP}" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", argv + ["--dry-run"])
    assert grants.main() == 0
    assert "databricks_pii_access" not in capsys.readouterr().out


# ---------------------------------------------------------------------------
# delete_pipeline_jobs.py
# ---------------------------------------------------------------------------


def _fake_jobs(monkeypatch, jobs):
    deleted, cancelled = [], []

    class _Jobs:
        def list(self, expand_tasks):
            return jobs

        def cancel_all_runs(self, job_id):
            cancelled.append(job_id)

        def delete(self, job_id):
            deleted.append(job_id)

    class _WorkspaceClient:
        def __init__(self, *a, **k):
            self.jobs = _Jobs()

    sdk = types.ModuleType("databricks.sdk")
    sdk.WorkspaceClient = _WorkspaceClient
    databricks = types.ModuleType("databricks")
    databricks.sdk = sdk
    monkeypatch.setitem(sys.modules, "databricks", databricks)
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    return deleted, cancelled


def _job(job_id, tags):
    return types.SimpleNamespace(job_id=job_id, settings=types.SimpleNamespace(name=f"job {job_id}", tags=tags))


def test_pipeline_jobs_are_matched_by_this_deployments_tag_only(monkeypatch, capsys):
    script = _load("delete_pipeline_jobs")
    jobs = [
        _job(1, {"aumv_app": "aumv/db", "aumv_pipeline_id": "2"}),
        _job(2, {"aumv_app": "aumv/other", "aumv_pipeline_id": "3"}),
        _job(3, {"aumv_app": "aumv/db"}),
        _job(4, {}),
    ]
    deleted, cancelled = _fake_jobs(monkeypatch, jobs)
    assert script.main(["--app-name", "aumv", "--database", "db"]) == 0
    assert "would delete job 1" in capsys.readouterr().out and deleted == []
    assert script.main(["--app-name", "aumv", "--database", "db", "--yes"]) == 0
    assert deleted == [1] and cancelled == [1]


def test_the_tag_matches_the_apps_pipeline_tag():
    script = _load("delete_pipeline_jobs")
    from src.pipeline_jobs import APP_TAG, PIPELINE_TAG, pipeline_app_tag

    assert (script.APP_TAG, script.PIPELINE_TAG) == (APP_TAG, PIPELINE_TAG)
    assert script.deployment_tag("aumv", "db") == pipeline_app_tag("aumv", "db")


# ---------------------------------------------------------------------------
# install.py
# ---------------------------------------------------------------------------


def test_install_finds_the_deployers_owner_role_and_not_a_service_principal_role():
    install = _load("install")
    roles = [
        {"name": "projects/p/branches/production/roles/aumv-job", "status": {"identity_type": "SERVICE_PRINCIPAL",
                                                                              "postgres_role": JOB_SP}},
        {"name": "projects/p/branches/production/roles/alex-example", "status": {"identity_type": "USER",
                                                                                  "postgres_role": "Alex@Example.com"}},
    ]  # fmt: skip
    assert install.owner_role_for(roles, "alex@example.com") == "alex-example"
    assert install.owner_role_for(roles, "someone@example.com") is None


def test_install_reads_the_deployed_names_from_the_bundle_summary():
    install = _load("install")
    summary = {
        "workspace": {"root_path": "/Workspace/Users/a/.bundle/x/dev"},
        "resources": {
            "apps": {"automated_uc_metric_views": {"name": "aumv"}},
            "schemas": {"metric_views": {"name": "dev_a_metric_views"}, "staging": {"name": "dev_a_staging"}},
        },
    }
    assert install.deployed_names(summary) == {
        "app_name": "aumv",
        "output_schema": "dev_a_metric_views",
        "staging_schema": "dev_a_staging",
        "root_path": "/Workspace/Users/a/.bundle/x/dev",
    }


def test_install_settings_take_the_scope_from_the_first_source_schema():
    install = _load("install")
    names = {"output_schema": "mv", "staging_schema": "stg"}
    assert install.settings_items("main", names, ["sales.gold", "hr.core"]) == {
        "output_catalog": "main",
        "output_schema": "mv",
        "staging_catalog": "main",
        "staging_schema": "stg",
        "default_catalog": "sales",
        "default_schema": "gold",
    }
    assert "default_catalog" not in install.settings_items("main", names, [])


def test_install_bundle_vars_merge_the_options_and_refuse_a_bad_var():
    install = _load("install")
    args = types.SimpleNamespace(warehouse_id="w1", catalog="main", var=["app_name=aumv", "output_schema=a=b"])
    values = install.bundle_vars(args, {"run_as_service_principal_id": JOB_SP})
    assert values == {"warehouse_id": "w1", "catalog": "main", "app_name": "aumv", "output_schema": "a=b",
                      "run_as_service_principal_id": JOB_SP}  # fmt: skip
    assert install.var_flags({"a": "1"}) == ["--var", "a=1"]
    with pytest.raises(SystemExit):
        install.bundle_vars(types.SimpleNamespace(warehouse_id="w", catalog="c", var=["novalue"]), {})


def test_install_configures_the_settings_and_the_default_pipeline_scope():
    install = _load("install")
    calls = []
    default = {
        "id": 1,
        "is_default": True,
        "settings": {"default_catalog": "", "default_schema": "", "min_frequency": "3"},
    }

    def call(method, path, body=None):
        calls.append((method, path, body))
        return (200, {"pipelines": [default]}) if path == "/api/pipelines" else (200, {})

    items = {"output_catalog": "main", "output_schema": "mv", "default_catalog": "sales", "default_schema": "gold"}
    assert install.configure_app(call, items) == []
    assert calls[0] == ("PUT", "/api/config", {"items": [{"key": k, "value": v} for k, v in items.items()]})
    assert calls[2] == (
        "PUT",
        "/api/pipelines/1",
        {"settings": {"default_catalog": "sales", "default_schema": "gold", "min_frequency": "3"}},
    )


def test_install_reports_a_settings_failure_without_touching_the_pipeline():
    install = _load("install")
    calls = []

    def call(method, path, body=None):
        calls.append(path)
        return 403, "forbidden"

    assert install.configure_app(call, {"output_catalog": "main"}) == ["PUT /api/config returned 403: forbidden"]
    assert calls == ["/api/config"]


def test_install_waits_for_a_healthy_database():
    install = _load("install")
    answers = iter([(502, "starting"), (200, {"db": "error"}), (200, {"db": "ok"})])
    slept = []
    assert install.wait_for_app(lambda method, path: next(answers), sleep=slept.append) is True
    assert slept == [10, 10]


@pytest.mark.parametrize(
    "argv, message",
    [
        (["-t", "prod"], "--job-sp"),
        (["-t", "prod", "--job-sp", "not-a-uuid"], "application ID"),
        (["-t", "dev", "--source-schema", "only_a_schema"], "catalog.schema"),
        (["-t", "prod", "--create-job-sp", "aumv-job"], "--account-id"),
    ],
)
def test_install_refuses_incomplete_inputs_before_calling_the_workspace(argv, message):
    install = _load("install")
    base = ["--profile", "p", "--warehouse-id", "w", "--catalog", "main"]
    with pytest.raises(SystemExit, match=message):
        install.main(argv + base)


def test_system_grants_are_skipped_when_account_users_hold_them_on_the_catalog():
    grants = _load("grant_identities")
    rows = [
        ["account users", "USE CATALOG", "CATALOG", "system"],
        ["account users", "USE SCHEMA", "CATALOG", "system"],
        ["account users", "SELECT", "CATALOG", "system"],
    ]
    assert grants.system_grants_covered(rows) is True
    assert grants.system_grants_covered(rows[:2]) is False
    assert grants.system_grants_covered([["someone", "SELECT", "CATALOG", "system"], *rows[:2]]) is False
    statements = grants.build_statements("app-sp", "job-sp", "main", ["src.sales"])
    kept = [s for s in statements if not grants.is_system_grant(s)]
    assert kept and not [s for s in kept if "system" in s]
    assert "GRANT USE CATALOG ON CATALOG main TO `app-sp`" in kept


def test_service_principal_user_members_are_named_by_kind():
    grants = _load("grant_identities")
    assert grants.rule_set_member(APP_SP) == f"servicePrincipals/{APP_SP}"
    assert grants.rule_set_member("alex@example.com") == "users/alex@example.com"
    updated = grants.with_service_principal_user({"name": "rs", "grant_rules": []}, "alex@example.com")
    assert updated["grant_rules"] == [{"role": "roles/servicePrincipal.user", "principals": ["users/alex@example.com"]}]
