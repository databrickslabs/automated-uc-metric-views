"""Static checks on the Databricks Asset Bundle (databricks.yml + resources/*.yml).

These run without a workspace. They catch the mistakes that only surface at deploy time:
a Lakebase role given as a bare ID, an app resource name that app/app.yaml does not reference,
and a job whose notebook path does not exist in the repository.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
RESOURCES = REPO / "resources"


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text()) or {}


@pytest.fixture(scope="module")
def lakebase():
    return _load(RESOURCES / "lakebase.yml")


@pytest.fixture(scope="module")
def app_resources():
    return _load(RESOURCES / "app.yml")["resources"]["apps"]["automated_uc_metric_views"]


def test_lakebase_database_role_is_full_resource_name(lakebase):
    role = lakebase["resources"]["postgres_databases"]["automated_uc_metric_views_state"]["role"]
    assert re.fullmatch(
        r"projects/\$\{var\.lakebase_project_id\}/branches/\$\{var\.lakebase_branch_id\}/roles/\$\{var\.lakebase_database_owner\}",
        role,
    ), role


def test_app_resource_names_match_app_yaml_value_from():
    app_yaml = _load(REPO / "app" / "app.yaml")
    referenced = {e["valueFrom"] for e in app_yaml["env"] if "valueFrom" in e}
    declared = {
        r["name"] for r in _load(RESOURCES / "app.yml")["resources"]["apps"]["automated_uc_metric_views"]["resources"]
    }
    assert referenced <= declared, f"app.yaml references undeclared resources: {referenced - declared}"


def test_user_api_scopes_exclude_default_iam_scopes(app_resources):
    # The platform rejects iam.current-user:read and iam.access-control:read when declared; they are default.
    scopes = set(app_resources["user_api_scopes"])
    assert scopes == {"sql"}
    assert not {"iam.current-user:read", "iam.access-control:read"} & scopes


def test_user_api_scopes_have_no_catalog_scope_without_uc_rest_calls(app_resources):
    # The caller's token is used for SCIM Me, the app permission list and SQL statements only.
    scopes = set(app_resources["user_api_scopes"])
    assert not {s for s in scopes if s.startswith("catalog.")}


def test_jobs_and_the_lakebase_project_carry_the_deployment_tag(lakebase):
    # The app tags the pipeline jobs with the same value (src/pipeline_jobs.pipeline_app_tag).
    from src.pipeline_jobs import APP_TAG, pipeline_app_tag

    value = pipeline_app_tag("${var.app_name}", "${var.lakebase_database_name}")
    jobs = _load(RESOURCES / "jobs.yml")["resources"]["jobs"]
    assert {key: job["tags"] for key, job in jobs.items()} == {key: {APP_TAG: value} for key in jobs}
    project = lakebase["resources"]["postgres_projects"]["lakebase_state"]
    assert project["custom_tags"] == [{"key": APP_TAG, "value": value}]


def test_app_access_is_granted_to_a_group_by_the_bundle(app_resources):
    assert app_resources["permissions"] == [{"group_name": "${var.app_user_group}", "level": "CAN_USE"}]
    assert _load(REPO / "databricks.yml")["variables"]["app_user_group"]["default"] == "users"


def test_app_resources_declare_the_documented_permissions(app_resources):
    perms = {r["name"]: r for r in app_resources["resources"]}
    assert perms["sql-warehouse"]["sql_warehouse"]["permission"] == "CAN_USE"
    assert perms["job"]["job"]["permission"] == "CAN_MANAGE"
    assert perms["adoption-job"]["job"]["permission"] == "CAN_MANAGE"
    assert perms["serving-endpoint"]["serving_endpoint"]["permission"] == "CAN_QUERY"
    assert perms["postgres"]["postgres"]["permission"] == "CAN_CONNECT_AND_CREATE"


def test_job_notebooks_exist_in_repository():
    jobs = _load(RESOURCES / "jobs.yml")["resources"]["jobs"]
    for key, job in jobs.items():
        for task in job["tasks"]:
            rel = task["notebook_task"]["notebook_path"]
            assert (RESOURCES / rel).resolve().is_file(), f"{key}: notebook {rel} missing"


def test_schema_grants_list_only_app_principal_for_output():
    # Base bundle: only the app principal, so dev works when the jobs run as the deployer. Prod adds the
    # run-as principal (USE_SCHEMA and SELECT), see test_prod_target_grants_the_job_principal_on_output.
    schemas = _load(RESOURCES / "schemas.yml")["resources"]["schemas"]
    grants = schemas["metric_views"]["grants"]
    assert len(grants) == 1
    assert "automated_uc_metric_views" in grants[0]["principal"] or "${resources.apps." in grants[0]["principal"]
    # Ownership of the objects the app creates covers describe, refresh, tag, comment, grant and drop.
    # Materialization pipelines run as the view owner and need CREATE MATERIALIZED VIEW (PERMISSION_DENIED without it).
    assert set(grants[0]["privileges"]) == {"USE_SCHEMA", "CREATE_TABLE", "CREATE_MATERIALIZED_VIEW"}


def test_prod_target_grants_the_job_principal_on_output():
    prod_grants = _load(REPO / "databricks.yml")["targets"]["prod"]["resources"]["schemas"]["metric_views"]["grants"]
    by_principal = {g["principal"]: set(g["privileges"]) for g in prod_grants}
    assert by_principal["${var.run_as_service_principal_id}"] == {"USE_SCHEMA", "SELECT"}
    assert by_principal["${resources.apps.automated_uc_metric_views.service_principal_client_id}"] == {
        "USE_SCHEMA",
        "CREATE_TABLE",
        "CREATE_MATERIALIZED_VIEW",
    }


ROLE_SLUG_RE = re.compile(r"^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$")
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def test_prod_lakebase_owner_is_the_role_slug_not_the_application_id():
    # The database owner is a Lakebase role ID (a slug). The application ID (a UUID) is refused by Lakebase.
    bundle = _load(REPO / "databricks.yml")
    default_role = bundle["variables"]["run_as_lakebase_role_id"]["default"]
    assert ROLE_SLUG_RE.match(default_role), default_role
    assert default_role == "aumv-job"


def test_prod_creates_the_job_role_and_makes_it_the_database_owner():
    # Project, then role, then database: the references give the deploy that order, so one deploy installs prod.
    resources = _load(REPO / "databricks.yml")["targets"]["prod"]["resources"]
    role = resources["postgres_roles"]["job_role"]
    assert role["parent"] == "${resources.postgres_projects.lakebase_state.id}/branches/${var.lakebase_branch_id}"
    assert role["role_id"] == "${var.run_as_lakebase_role_id}"
    assert role["postgres_role"] == "${var.run_as_service_principal_id}"
    assert (role["identity_type"], role["auth_method"]) == ("SERVICE_PRINCIPAL", "LAKEBASE_OAUTH_V1")
    owner = resources["postgres_databases"]["automated_uc_metric_views_state"]["role"]
    assert owner == "${resources.postgres_roles.job_role.id}"


def test_role_id_rule_rejects_a_uuid_application_id():
    assert UUID_RE.match("0f3e6c1a-2b4d-4e5f-8a9b-1c2d3e4f5a6b")
    assert not ROLE_SLUG_RE.match("0f3e6c1a-2b4d-4e5f-8a9b-1c2d3e4f5a6b")
    assert ROLE_SLUG_RE.match("aumv-job")
    assert not ROLE_SLUG_RE.match("someone@example.com")


def test_no_target_uses_the_run_as_application_id_as_the_role():
    bundle = _load(REPO / "databricks.yml")
    for name, target in (bundle.get("targets") or {}).items():
        owner = str((target.get("variables") or {}).get("lakebase_database_owner", ""))
        assert "run_as_service_principal_id" not in owner, name
    top_owner = str((bundle.get("variables") or {}).get("lakebase_database_owner", {}).get("default", ""))
    assert "run_as_service_principal_id" not in top_owner


def test_required_inputs_have_no_default_so_validate_demands_them():
    bundle = _load(REPO / "databricks.yml")
    variables = bundle["variables"]
    # bundle validate fails when these are not supplied at all (no default).
    assert "default" not in variables["warehouse_id"]
    assert "default" not in variables["run_as_service_principal_id"]
    # Dev runs the jobs as the deployer, so it states the empty value explicitly.
    assert bundle["targets"]["dev"]["variables"]["run_as_service_principal_id"] == ""


def test_adoption_task_parameters_do_not_reference_the_app_principal():
    # The app already refers to this job's id, so a parameter that refers to the app's SP client id is a
    # cycle (bundle plan rejects it). The notebook resolves the app principal from its name instead.
    jobs = _load(RESOURCES / "jobs.yml")["resources"]["jobs"]
    params = jobs["automated_uc_metric_views_adoption"]["tasks"][0]["notebook_task"]["base_parameters"]
    assert all("resources.apps." not in str(v) for v in params.values()), params
    assert params["app_name"] == "${var.app_name}"


def test_both_jobs_receive_their_own_id_and_the_adoption_job_the_discovery_id():
    # {{job.id}} is the job's own id (dynamic value). The adoption job gets the discovery job's id by reference.
    # Discovery gets the adoption id from the app, so the bundle graph stays acyclic.
    jobs = _load(RESOURCES / "jobs.yml")["resources"]["jobs"]
    discovery = jobs["automated_uc_metric_views_discovery"]["tasks"][0]["notebook_task"]["base_parameters"]
    adoption = jobs["automated_uc_metric_views_adoption"]["tasks"][0]["notebook_task"]["base_parameters"]
    assert discovery["self_job_id"] == "{{job.id}}"
    assert adoption["self_job_id"] == "{{job.id}}"
    assert adoption["discovery_job_id"] == "${resources.jobs.automated_uc_metric_views_discovery.id}"
    assert "discovery_job_id" not in discovery and "adoption_job_id" not in discovery


def test_dev_target_does_not_set_a_run_as_identity():
    bundle = _load(REPO / "databricks.yml")
    assert "resources" not in bundle["targets"]["dev"]


def test_shared_package_lives_inside_the_app_source():
    # The app source is app/ alone and the notebooks use APP_ROOT = app/, so the shared package is
    # committed at app/src: no staging copy, nothing to keep in sync, a fresh clone deploys as is.
    assert (REPO / "app" / "src" / "__init__.py").is_file()
    assert not (REPO / "src").exists()
    assert "app/src/" not in (REPO / ".gitignore").read_text().splitlines()
    bundle = _load(REPO / "databricks.yml")
    assert "app/src" not in (bundle.get("sync", {}).get("include") or [])
