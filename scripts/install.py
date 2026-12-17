#!/usr/bin/env python3
"""Install or update Automated UC Metric Views in one command.

Runs the steps of docs/INSTALL.md in order, from the repository root:

  1. prod: uses the job service principal given with --job-sp, or creates one with --create-job-sp, gives it the
     Workspace access entitlement, and, with --account-id, gives the deployer the Service Principal User role on
     it, which a deploy needs to set the jobs' run-as identity (dev runs the jobs as the deployer);
  2. checks the inputs (scripts/check_deploy_inputs.py) and validates the bundle;
  3. builds the frontend (npm ci, npm run build), unless --skip-build;
  4. deploys the bundle. Dev: the database owner is the deployer's Lakebase role, found in the project (on a
     new project, a first deploy creates the project and the role, and a second deploy creates the database);
  5. starts the app (bundle run);
  6. prod, deployed by a person: gives the job service principal CAN_READ on the bundle root, so the jobs can
     read their notebooks;
  7. applies the grants with scripts/grant_identities.py (system tables, catalogs, source schemas, and with
     --account-id and --pii-group the Service Principal User role and the databricks_pii_access membership);
  8. sets the output and staging locations, and the discovery scope from the first --source-schema, in the
     app Settings and in the Default pipeline, through the app API.

Every step is safe to rerun. Steps that need an account admin (system-table grants when `account users` does not
already hold them, the databricks_pii_access membership) are reported at the end when they fail.

Usage:
  python3 scripts/install.py -t dev --profile <cli-profile> --warehouse-id <id> --catalog <catalog> \\
      --source-schema <catalog>.<schema>
  python3 scripts/install.py -t prod --profile <cli-profile> --warehouse-id <id> --catalog <catalog> \\
      --source-schema <catalog>.<schema> --create-job-sp aumv-job --account-id <account-id> --pii-group

Other bundle variables (app_name, output_schema, staging_schema, lakebase_project_id, ...) are passed with --var
key=value. --dry-run prints the plan and changes nothing.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts"
APP_KEY = "automated_uc_metric_views"
_UUID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
WORKSPACE_ACCESS = "workspace-access"
HEALTH_TIMEOUT_SECONDS = 600
ROLE_PROPAGATION_RETRIES = 4


def _load_script(name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    if spec is None or spec.loader is None:
        raise SystemExit(f"cannot load scripts/{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def bundle_vars(args: argparse.Namespace, extra: Dict[str, str]) -> Dict[str, str]:
    """Bundle variables for this install: the named options, then --var, then the values the script resolved."""
    values = {"warehouse_id": args.warehouse_id, "catalog": args.catalog}
    for item in args.var:
        if "=" not in item:
            raise SystemExit(f"--var must be key=value: {item!r}")
        key, value = item.split("=", 1)
        values[key.strip()] = value
    values.update(extra)
    return values


def var_flags(values: Dict[str, str]) -> List[str]:
    flags: List[str] = []
    for key, value in values.items():
        flags += ["--var", f"{key}={value}"]
    return flags


def owner_role_for(roles: List[dict], user_name: str) -> Optional[str]:
    """Role ID of the deployer's Lakebase role (a USER role whose Postgres role is the user name), or None."""
    for role in roles:
        status = role.get("status") or {}
        if status.get("identity_type") == "USER" and str(status.get("postgres_role", "")).lower() == user_name.lower():
            return str(role.get("name", "")).rsplit("/", 1)[-1] or None
    return None


def deployed_names(summary: dict) -> Dict[str, str]:
    """App name, output and staging schema names and the bundle root, as deployed (dev prefixes the schemas)."""
    resources = summary.get("resources") or {}
    schemas = resources.get("schemas") or {}
    return {
        "app_name": str(((resources.get("apps") or {}).get(APP_KEY) or {}).get("name") or ""),
        "output_schema": str((schemas.get("metric_views") or {}).get("name") or ""),
        "staging_schema": str((schemas.get("staging") or {}).get("name") or ""),
        "root_path": str((summary.get("workspace") or {}).get("root_path") or ""),
    }


def settings_items(catalog: str, names: Dict[str, str], source_schemas: List[str]) -> Dict[str, str]:
    """Settings the install writes: the output and staging locations, and the scope of the first source schema."""
    items = {
        "output_catalog": catalog,
        "output_schema": names["output_schema"],
        "staging_catalog": catalog,
        "staging_schema": names["staging_schema"],
    }
    if source_schemas:
        scope_catalog, scope_schema = source_schemas[0].split(".", 1)
        items.update({"default_catalog": scope_catalog, "default_schema": scope_schema})
    return items


class Cli:
    """The Databricks CLI with one profile. dry_run prints commands that would change the workspace."""

    def __init__(self, profile: str, dry_run: bool = False, cwd: Path = REPO):
        self.profile, self.dry_run, self.cwd = profile, dry_run, cwd

    def run(self, args: List[str], *, changes: bool = False, timeout: int = 3600) -> subprocess.CompletedProcess:
        cmd = ["databricks", *args, "-p", self.profile]
        if changes and self.dry_run:
            print("  would run:", " ".join(cmd))
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return subprocess.run(cmd, cwd=self.cwd, capture_output=True, text=True, timeout=timeout)

    def json(self, args: List[str]) -> Any:
        proc = self.run([*args, "-o", "json"])
        if proc.returncode != 0:
            raise RuntimeError(f"databricks {' '.join(args)} failed: {(proc.stderr or proc.stdout).strip()[-400:]}")
        return json.loads(proc.stdout or "null")


def step(number: int, total: int, title: str) -> None:
    print(f"\n[{number}/{total}] {title}")


def _tail(proc: subprocess.CompletedProcess, lines: int = 8) -> str:
    text = ((proc.stdout or "") + (proc.stderr or "")).strip().splitlines()
    return "\n".join("  " + line for line in text[-lines:]) or "  ok"


def ensure_job_service_principal(w: Any, *, job_sp: str, create_name: str, dry_run: bool) -> str:
    """Application ID of the job service principal, created when asked, with the Workspace access entitlement."""
    from databricks.sdk.service.iam import ComplexValue, Patch, PatchOp, PatchSchema

    if job_sp:
        found = list(w.service_principals.list(filter=f'applicationId eq "{job_sp}"'))
        if not found:
            raise SystemExit(f"--job-sp {job_sp}: no service principal with that application ID in the workspace")
    else:
        found = list(w.service_principals.list(filter=f'displayName eq "{create_name}"'))
        if not found:
            if dry_run:
                print(f"  would create the service principal {create_name} with {WORKSPACE_ACCESS}")
                return "00000000-0000-0000-0000-000000000000"
            created = w.service_principals.create(
                display_name=create_name, active=True, entitlements=[ComplexValue(value=WORKSPACE_ACCESS)]
            )
            print(f"  created the service principal {create_name} ({created.application_id})")
            return str(created.application_id)
    sp = found[0]
    if WORKSPACE_ACCESS not in {e.value for e in (sp.entitlements or [])}:
        if dry_run:
            print(f"  would add {WORKSPACE_ACCESS} to {sp.display_name}")
        else:
            w.service_principals.patch(
                sp.id,
                operations=[Patch(op=PatchOp.ADD, path="entitlements", value=[{"value": WORKSPACE_ACCESS}])],
                schemas=[PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP],
            )
            print(f"  added {WORKSPACE_ACCESS} to {sp.display_name}")
    print(f"  job service principal: {sp.display_name} ({sp.application_id})")
    return str(sp.application_id)


def app_call(token: str, url: str, method: str, path: str, body: Optional[dict] = None) -> tuple[int, Any]:
    req = urllib.request.Request(
        url.rstrip("/") + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode(errors="replace")[:300]


def wait_for_app(call: Callable[..., tuple[int, Any]], sleep: Callable[[float], None] = time.sleep) -> bool:
    deadline = time.monotonic() + HEALTH_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        try:
            status, body = call("GET", "/api/health")
            if status == 200 and isinstance(body, dict) and body.get("db") == "ok":
                return True
        except OSError:
            pass
        sleep(10)
    return False


def configure_app(call: Callable[..., tuple[int, Any]], items: Dict[str, str]) -> List[str]:
    """Write the Settings and copy the discovery scope into the Default pipeline. Returns the problems."""
    problems: List[str] = []
    status, body = call("PUT", "/api/config", {"items": [{"key": k, "value": v} for k, v in items.items()]})
    if status != 200:
        return [f"PUT /api/config returned {status}: {body}"]
    status, body = call("GET", "/api/pipelines")
    default = (
        next((p for p in (body or {}).get("pipelines", []) if p.get("is_default")), None) if status == 200 else None
    )
    if default is None:
        return [f"the Default pipeline was not found (GET /api/pipelines returned {status})"]
    scope = {k: v for k, v in items.items() if k in (default.get("settings") or {})}
    if scope:
        status, body = call("PUT", f"/api/pipelines/{default['id']}", {"settings": {**default["settings"], **scope}})
        if status != 200:
            problems.append(f"PUT /api/pipelines/{default['id']} returned {status}: {body}")
    return problems


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-t", "--target", required=True, choices=["dev", "prod"])
    parser.add_argument("--profile", required=True, help="Databricks CLI profile of the deployer")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", required=True, help="Catalog of the output and staging schemas")
    parser.add_argument("--source-schema", action="append", default=[], metavar="CATALOG.SCHEMA")
    jobs = parser.add_mutually_exclusive_group()
    jobs.add_argument("--job-sp", default="", help="prod: application ID of an existing job service principal")
    jobs.add_argument("--create-job-sp", default="", metavar="NAME", help="prod: create (or reuse) this job SP")
    parser.add_argument("--account-id", default="", help="lets the app create discovery pipeline jobs (prod)")
    parser.add_argument("--pii-group", action="store_true", help="add the job identity to databricks_pii_access")
    parser.add_argument("--var", action="append", default=[], metavar="KEY=VALUE", help="other bundle variables")
    parser.add_argument("--skip-build", action="store_true", help="use the frontend already built in app/frontend")
    parser.add_argument("--dry-run", action="store_true", help="print the plan, change nothing")
    args = parser.parse_args(argv)

    for item in args.source_schema:
        if item.count(".") != 1:
            raise SystemExit(f"--source-schema must be catalog.schema: {item!r}")
    if args.target == "prod" and not (args.job_sp or args.create_job_sp):
        raise SystemExit("prod runs the jobs as a service principal: pass --job-sp <application-id> or --create-job-sp")
    if args.create_job_sp and not args.account_id:
        raise SystemExit("--create-job-sp needs --account-id: the deployer needs the Service Principal User role on it")
    if args.job_sp and not _UUID.match(args.job_sp):
        raise SystemExit(f"--job-sp must be an application ID (a UUID): {args.job_sp!r}")

    from databricks.sdk import WorkspaceClient

    total = 8
    cli = Cli(args.profile, dry_run=args.dry_run)
    w = WorkspaceClient(profile=args.profile)
    me = w.current_user.me().user_name or ""
    follow_ups: List[str] = []

    step(1, total, "Job identity")
    extra: Dict[str, str] = {}
    if args.target == "prod":
        job_principal = ensure_job_service_principal(
            w, job_sp=args.job_sp, create_name=args.create_job_sp, dry_run=args.dry_run
        )
        extra["run_as_service_principal_id"] = job_principal
        if args.account_id and args.dry_run:
            print(f"  would give {me} the Service Principal User role on the job service principal")
        elif args.account_id:
            grants = _load_script("grant_identities")
            print("  " + grants.grant_service_principal_user(w, args.account_id, me, job_principal))
    else:
        job_principal = me
        print(f"  dev: the jobs run as the deployer ({me})")

    step(2, total, "Check the inputs")
    values = bundle_vars(args, extra)
    project = values.get("lakebase_project_id", "automated-uc-metric-views")
    branch = values.get("lakebase_branch_id", "production")

    def owner_role() -> Optional[str]:
        try:
            return owner_role_for(cli.json(["postgres", "list-roles", f"projects/{project}/branches/{branch}"]), me)
        except RuntimeError:
            return None

    new_project = False
    if args.target == "dev" and "lakebase_database_owner" not in values:
        found = owner_role()
        if found:
            values["lakebase_database_owner"] = found
        else:
            new_project = True
    problems = _load_script("check_deploy_inputs").check(args.target, values)
    if new_project:
        # A new project creates the deployer's owner role; the deploy step reads it from the project.
        problems = [p for p in problems if not p.startswith("lakebase_database_owner")]
    if problems:
        print("\n".join("  " + p for p in problems), file=sys.stderr)
        return 1
    validate = cli.run(["bundle", "validate", "-t", args.target, *var_flags(values)])
    if validate.returncode != 0:
        print(_tail(validate, 12), file=sys.stderr)
        return 1
    print(f"  deployer {me}, target {args.target}: inputs and bundle are valid")

    step(3, total, "Build the frontend")
    if args.skip_build:
        print("  skipped (--skip-build)")
    elif args.dry_run:
        print("  would run: npm ci && npm run build (app/frontend)")
    else:
        for cmd in (["npm", "ci"], ["npm", "run", "build"]):
            proc = subprocess.run(cmd, cwd=REPO / "app" / "frontend", capture_output=True, text=True)
            if proc.returncode != 0:
                print(_tail(proc), file=sys.stderr)
                return 1
        print("  built app/frontend/dist")

    step(4, total, "Deploy the bundle")
    deploy = cli.run(["bundle", "deploy", "-t", args.target, *var_flags(values)], changes=True)
    for _ in range(ROLE_PROPAGATION_RETRIES):
        # A Service Principal User role granted a moment ago can take a little while to reach the Jobs API.
        if deploy.returncode == 0 or "servicePrincipal.user" not in (deploy.stdout or "") + (deploy.stderr or ""):
            break
        print("  waiting for the Service Principal User role to reach the Jobs API")
        time.sleep(30)
        deploy = cli.run(["bundle", "deploy", "-t", args.target, *var_flags(values)], changes=True)
    if deploy.returncode != 0 and args.target == "dev" and "lakebase_database_owner" not in values:
        found = owner_role()
        if found:
            print(f"  the project is created; the database owner is the deployer's role {found}")
            values["lakebase_database_owner"] = found
            deploy = cli.run(["bundle", "deploy", "-t", args.target, *var_flags(values)], changes=True)
    if deploy.returncode != 0:
        print(_tail(deploy, 20), file=sys.stderr)
        return 1
    print(_tail(deploy, 3))

    step(5, total, "Start the app")
    started = cli.run(["bundle", "run", APP_KEY, "-t", args.target, *var_flags(values)], changes=True)
    if started.returncode != 0:
        print(_tail(started, 20), file=sys.stderr)
        return 1
    if args.dry_run:
        print("\nDry run: the remaining steps need the deployed app.")
        return 0
    names = deployed_names(cli.json(["bundle", "summary", "-t", args.target, *var_flags(values)]))
    app = cli.json(["apps", "get", names["app_name"]])
    app_principal, app_url = app["service_principal_client_id"], app["url"]
    print(f"  {names['app_name']} is running at {app_url}")

    step(6, total, "Bundle root access for the jobs")
    if args.target == "prod" and "@" in me:
        root = cli.json(["workspace", "get-status", names["root_path"]])
        acl = {"access_control_list": [{"service_principal_name": job_principal, "permission_level": "CAN_READ"}]}
        perm = cli.run(["permissions", "update", "directories", str(root["object_id"]), "--json", json.dumps(acl)])
        print("  CAN_READ on the bundle root for the job service principal" if perm.returncode == 0 else _tail(perm))
    else:
        print("  not needed (the jobs run as the deployer, or the service principal deployed)")

    step(7, total, "Grants")
    grant_cmd = [
        sys.executable,
        str(SCRIPTS / "grant_identities.py"),
        "--profile", args.profile,
        "--warehouse-id", args.warehouse_id,
        "--app-principal", app_principal,
        "--job-principal", job_principal,
        "--catalog", args.catalog,
    ]  # fmt: skip
    for item in args.source_schema:
        grant_cmd += ["--source-schema", item]
    if args.account_id and args.target == "prod":
        grant_cmd += ["--account-id", args.account_id]
    if args.pii_group:
        grant_cmd += ["--pii-group"]
    grants = subprocess.run(grant_cmd, cwd=REPO, capture_output=True, text=True)
    print("\n".join("  " + line for line in grants.stdout.strip().splitlines()))
    failed = [line for line in grants.stderr.strip().splitlines() if line.startswith("FAILED")]
    if failed:
        print("\n".join("  " + line for line in failed))
        follow_ups.append(
            "Some grants failed (above): an account admin reruns scripts/grant_identities.py (docs/INSTALL.md, step 5)."
        )
    if args.target == "prod" and not args.account_id:
        follow_ups.append("Without --account-id the deployment has the Default discovery pipeline only.")
    if not args.pii_group:
        follow_ups.append(
            f"Discovery reads query text only if {job_principal} is an account admin or in databricks_pii_access "
            "(--pii-group adds it)."
        )

    step(8, total, "App settings")
    try:
        token = cli.json(["auth", "token"])["access_token"]
    except (RuntimeError, KeyError, TypeError):
        token = ""

    def call(method: str, path: str, body: Optional[dict] = None) -> tuple[int, Any]:
        return app_call(token, app_url, method, path, body)

    if not token:
        follow_ups.append("The profile has no OAuth token for the app: set the output location in Settings (step 6).")
    elif not wait_for_app(call):
        follow_ups.append("The app did not report a healthy database in time: set the output location in Settings.")
    else:
        items = settings_items(args.catalog, names, args.source_schema)
        problems = configure_app(call, items)
        if problems:
            follow_ups += problems
        else:
            print("  " + ", ".join(f"{k}={v}" for k, v in items.items()))

    print(f"\nInstalled. Open {app_url}")
    if follow_ups:
        print("Still to do:")
        print("\n".join(f"  - {item}" for item in follow_ups))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
