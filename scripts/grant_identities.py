#!/usr/bin/env python3
"""Apply the Unity Catalog grants that the bundle cannot manage.

The bundle (databricks.yml) owns the app, the jobs, the schemas and the Lakebase project. Grants on
system tables and on catalogs are outside it, so this script applies them. Every statement is a
GRANT, so re-running the script is safe.

Grants applied:
  app service principal:  USE CATALOG on the output catalog; USE CATALOG on system; USE SCHEMA and
                          SELECT on system.query and system.billing; SELECT on query.history,
                          billing.usage and billing.list_prices; optionally USE CATALOG, USE SCHEMA and
                          SELECT on source schemas it generates metric views from. No lineage grant: the
                          app never reads system.access (only the adoption job does).
  job identity:           USE CATALOG on the output catalog; the system-table grants above plus
                          system.access (USE SCHEMA) and SELECT on system.access.table_lineage; and, when
                          --source-schema is given, USE CATALOG, USE SCHEMA and SELECT on each source schema
                          (re-validation and EXPLAIN read them as the job) and BROWSE on each source catalog
                          (the job reads information_schema metadata for those catalogs).

Service principal role (with --account-id, when the job identity is a service principal):
  app service principal:  Service Principal User on the job service principal, so the app can create discovery
                          pipeline jobs that run as it (access-control rule set of the job principal).

Readable query text (with --pii-group):
  job identity:           member of the account group databricks_pii_access, which unmasks statement_text in
                          system.query.history. The group must exist in the account, and the caller needs the right
                          to change its members (an account admin, or a manager of the group).

Not applied here:
  - The job identity's privileges on the output schema (USE SCHEMA and SELECT, which cover DESCRIBE and
    EXPLAIN on the metric views) and on the staging schema. The prod target grants them in databricks.yml,
    because the job runs as the deployer in dev, and the deployer owns the schemas it created.

Principals: PUBLIC, `users` and `account users` are refused unless --allow-broad-principal is passed.

Usage:
  python3 scripts/grant_identities.py \\
      --warehouse-id <warehouse-id> \\
      --app-principal <app-service-principal-application-id> \\
      --job-principal <run-as-application-id-or-user-email> \\
      --catalog <output-catalog> \\
      [--source-schema <catalog>.<schema> ...] \\
      [--account-id <account-id>] [--pii-group] [--profile <cli-profile>] [--dry-run]

--app-principal: `databricks apps get <app-name> -o json` returns it as service_principal_client_id.
--job-principal: the run-as service principal (dev: your own user name).
--account-id: the Databricks account id; needed to let the app create pipeline jobs that run as the job principal.
--pii-group: add the job principal to databricks_pii_access, so discovery can read the query text.
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from typing import Any, Callable, Optional

_IDENT = re.compile(r"^[A-Za-z0-9_]+$")
_PRINCIPAL = re.compile(r"^[A-Za-z0-9@._+\-]+$")
# Principals that would grant access to everyone in the workspace or account. Refused unless asked for.
BROAD_PRINCIPALS = frozenset({"public", "users", "account users"})

LINEAGE_SCHEMA = "access"
LINEAGE_TABLE = "system.access.table_lineage"
APP_SYSTEM_SCHEMAS = ("query", "billing")
APP_SYSTEM_TABLES = (
    "system.query.history",
    "system.billing.usage",
    "system.billing.list_prices",
)

# A statement that has not finished within the execute call's wait is polled, but for a bounded time.
TERMINAL_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"})
POLL_INTERVAL_SECONDS = 5
MAX_WAIT_SECONDS = 300


def _quote_principal(value: str, *, allow_broad: bool = False) -> str:
    text = str(value or "").strip()
    if text.lower() in BROAD_PRINCIPALS and not allow_broad:
        raise SystemExit(
            f"Refusing broad principal {value!r}: it grants access to everyone. "
            "Pass --allow-broad-principal if that is really intended."
        )
    if not _PRINCIPAL.match(text):
        raise SystemExit(f"Unsupported principal name: {value!r}")
    return f"`{text}`"


def _ident(value: str, label: str) -> str:
    if not _IDENT.match(value):
        raise SystemExit(f"{label} must be a plain identifier without dots: {value!r}")
    return value


def build_statements(
    app_principal: str,
    job_principal: str,
    catalog: str,
    source_schemas: list[str],
    *,
    allow_broad_principal: bool = False,
) -> list[str]:
    catalog = _ident(catalog, "--catalog")
    app = _quote_principal(app_principal, allow_broad=allow_broad_principal)
    job = _quote_principal(job_principal, allow_broad=allow_broad_principal)

    def system_grants(principal: str, *, lineage: bool) -> list[str]:
        # Lineage (system.access) is read only by the adoption job, so only the job identity gets it.
        schemas = (LINEAGE_SCHEMA, *APP_SYSTEM_SCHEMAS) if lineage else APP_SYSTEM_SCHEMAS
        tables = (LINEAGE_TABLE, *APP_SYSTEM_TABLES) if lineage else APP_SYSTEM_TABLES
        stmts = [f"GRANT USE CATALOG ON CATALOG system TO {principal}"]
        stmts += [f"GRANT USE SCHEMA ON SCHEMA system.{schema} TO {principal}" for schema in schemas]
        stmts += [f"GRANT SELECT ON TABLE {table} TO {principal}" for table in tables]
        return stmts

    source_grants: list[str] = []
    source_catalogs: list[str] = []
    for item in source_schemas:
        parts = item.split(".")
        if len(parts) != 2:
            raise SystemExit(f"--source-schema must be catalog.schema: {item!r}")
        src_catalog, src_schema = (_ident(p, "--source-schema") for p in parts)
        if src_catalog not in source_catalogs:
            source_catalogs.append(src_catalog)
        source_grants += [
            f"GRANT USE CATALOG ON CATALOG {src_catalog} TO {{principal}}",
            f"GRANT USE SCHEMA ON SCHEMA {src_catalog}.{src_schema} TO {{principal}}",
            f"GRANT SELECT ON SCHEMA {src_catalog}.{src_schema} TO {{principal}}",
        ]

    statements = [f"GRANT USE CATALOG ON CATALOG {catalog} TO {app}"]
    statements += system_grants(app, lineage=False)
    statements += [stmt.format(principal=app) for stmt in source_grants]
    statements.append(f"GRANT USE CATALOG ON CATALOG {catalog} TO {job}")
    statements += system_grants(job, lineage=True)
    # BROWSE lets the job read information_schema metadata (table types, columns) of each source catalog.
    statements += [f"GRANT BROWSE ON CATALOG {src_catalog} TO {job}" for src_catalog in source_catalogs]
    statements += [stmt.format(principal=job) for stmt in source_grants]
    return statements


SERVICE_PRINCIPAL_USER_ROLE = "roles/servicePrincipal.user"
_SP_APPLICATION_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)


def is_service_principal_id(value: str) -> bool:
    return bool(_SP_APPLICATION_ID.match(str(value or "").strip()))


def rule_set_name(account_id: str, service_principal: str) -> str:
    """Access-control rule set of a service principal. Both ids are UUIDs (checked, they go into a resource path)."""
    for value, label in ((account_id, "account id"), (service_principal, "job principal")):
        if not is_service_principal_id(value):
            raise SystemExit(f"{label} must be a UUID: {value!r}")
    return f"accounts/{account_id}/servicePrincipals/{service_principal}/ruleSets/default"


def rule_set_member(principal: str) -> str:
    """Rule set member name: servicePrincipals/<application-id> for a service principal, users/<name> for a user."""
    return f"servicePrincipals/{principal}" if is_service_principal_id(principal) else f"users/{principal}"


def with_service_principal_user(rule_set: dict, principal: str) -> Optional[dict]:
    """The rule set with the principal added as Service Principal User, or None when it already is one.

    The update keeps every other rule and the etag the read returned (the API refuses a stale etag).
    """
    member = rule_set_member(principal)
    rules = [dict(rule) for rule in rule_set.get("grant_rules") or []]
    for rule in rules:
        if rule.get("role") == SERVICE_PRINCIPAL_USER_ROLE:
            principals = list(rule.get("principals") or [])
            if member in principals:
                return None
            rule["principals"] = principals + [member]
            break
    else:
        rules.append({"role": SERVICE_PRINCIPAL_USER_ROLE, "principals": [member]})
    return {"name": rule_set["name"], "etag": rule_set.get("etag"), "grant_rules": rules}


def grant_service_principal_user(w: Any, account_id: str, app_principal: str, job_principal: str) -> str:
    """Let a principal (the app, or the deployer) run jobs as the job principal. Returns what was done."""
    from databricks.sdk.service.iam import RuleSetUpdateRequest

    name = rule_set_name(account_id, job_principal)
    current = w.account_access_control_proxy.get_rule_set(name=name, etag="").as_dict()
    updated = with_service_principal_user(current, app_principal)
    if updated is None:
        return f"ok: {app_principal} is already Service Principal User on {job_principal}"
    w.account_access_control_proxy.update_rule_set(name=name, rule_set=RuleSetUpdateRequest.from_dict(updated))
    return f"ok: {app_principal} is Service Principal User on {job_principal}"


PII_GROUP = "databricks_pii_access"
# Account groups are read and changed through the workspace's account SCIM proxy; the workspace SCIM API refuses to
# change the members of an account group.
ACCOUNT_SCIM_GROUPS = "/api/2.0/account/scim/v2/Groups"
# Privileges that, held on the system catalog by `account users`, already give every principal the system-table
# access the script grants (catalog privileges are inherited by its schemas and tables).
SYSTEM_PRIVILEGES = frozenset({"USE CATALOG", "USE SCHEMA", "SELECT"})


def system_grants_covered(grant_rows: list) -> bool:
    """True when `account users` holds USE CATALOG, USE SCHEMA and SELECT on the system catalog.

    ``grant_rows`` are the rows of SHOW GRANTS ON CATALOG system: (principal, action type, object type, object).
    """
    held = {
        str(row[1]).upper()
        for row in grant_rows
        if len(row) >= 3 and str(row[0]).lower() == "account users" and str(row[2]).upper() == "CATALOG"
    }
    return SYSTEM_PRIVILEGES <= held


def is_system_grant(statement: str) -> bool:
    return any(f" ON {kind} system" in statement for kind in ("CATALOG", "SCHEMA", "TABLE"))


def pii_membership(group: Optional[dict], member_id: str) -> tuple[str, str]:
    """(action, message) for the job identity's membership of databricks_pii_access.

    ``group`` is the SCIM group as the workspace sees it (id, displayName, meta, members), or None. A workspace-local
    group of that name does not unmask query text, so it is refused rather than used.
    """
    if group is None:
        return "missing", (
            f"no group {PII_GROUP} in this workspace: an account admin creates the account group and assigns it "
            "to the workspace, then rerun with --pii-group"
        )
    if ((group.get("meta") or {}).get("resourceType") or "") == "WorkspaceGroup":
        return "local", (
            f"{PII_GROUP} is a workspace-local group, which does not unmask query text: use the account group"
        )
    if any(str(m.get("value")) == str(member_id) for m in group.get("members") or []):
        return "member", f"ok: the job principal is already a member of {PII_GROUP}"
    return "add", f"ok: the job principal is a member of {PII_GROUP}"


def _scim_member_id(w: Any, principal: str) -> str:
    """Workspace SCIM id of the job principal: a service principal by application id, else a user by user name."""
    if is_service_principal_id(principal):
        found = list(w.service_principals.list(filter=f'applicationId eq "{principal}"', attributes="id"))
    else:
        found = list(w.users.list(filter=f'userName eq "{principal}"', attributes="id"))
    if not found:
        raise RuntimeError(f"the job principal {principal} is not in this workspace")
    return str(found[0].id)


def add_to_pii_group(w: Any, job_principal: str) -> str:
    """Make the job principal a member of databricks_pii_access. Returns what was done; raises when it cannot."""
    _quote_principal(job_principal)
    member_id = _scim_member_id(w, job_principal)
    groups = list(w.groups.list(filter=f'displayName eq "{PII_GROUP}"', attributes="id,displayName,meta"))
    group = groups[0].as_dict() if groups else None
    if group is not None and ((group.get("meta") or {}).get("resourceType") or "") != "WorkspaceGroup":
        group["members"] = (w.api_client.do("GET", f"{ACCOUNT_SCIM_GROUPS}/{group['id']}") or {}).get("members") or []
    action, message = pii_membership(group, member_id)
    if group is None or action in ("missing", "local"):
        raise RuntimeError(message)
    if action == "add":
        w.api_client.do(
            "PATCH",
            f"{ACCOUNT_SCIM_GROUPS}/{group['id']}",
            body={
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "add", "path": "members", "value": [{"value": member_id}]}],
            },
        )
    return message


def _state_name(response: Any) -> str:
    status = getattr(response, "status", None)
    state = getattr(status, "state", None)
    return getattr(state, "value", None) or (str(state) if state else "UNKNOWN")


def wait_for_statement(
    client: Any,
    response: Any,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    max_wait: float = MAX_WAIT_SECONDS,
    interval: float = POLL_INTERVAL_SECONDS,
) -> tuple[Any, str]:
    """Poll a PENDING or RUNNING statement until it reaches a terminal state or max_wait passes.

    Returns the last response and its state. A statement still running at the deadline is reported as
    TIMED_OUT, which counts as a failure, so the script never reports a grant it did not confirm.
    """
    deadline = clock() + max_wait
    current = response
    while True:
        state = _state_name(current)
        if state in TERMINAL_STATES:
            return current, state
        if clock() >= deadline:
            return current, "TIMED_OUT"
        sleep(interval)
        current = client.statement_execution.get_statement(current.statement_id)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--app-principal", required=True)
    parser.add_argument("--job-principal", required=True)
    parser.add_argument("--catalog", required=True, help="Output catalog (bundle variable catalog)")
    parser.add_argument("--source-schema", action="append", default=[], metavar="CATALOG.SCHEMA")
    parser.add_argument("--profile")
    parser.add_argument("--account-id", help="Account id; grants the app Service Principal User on the job principal")
    parser.add_argument(
        "--pii-group",
        action="store_true",
        help=f"Add the job principal to the account group {PII_GROUP} (readable query text)",
    )
    parser.add_argument(
        "--allow-broad-principal",
        action="store_true",
        help="Allow PUBLIC, `users` or `account users` as a principal (grants access to everyone)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print the statements and exit")
    args = parser.parse_args()

    statements = build_statements(
        args.app_principal,
        args.job_principal,
        args.catalog,
        args.source_schema,
        allow_broad_principal=args.allow_broad_principal,
    )
    sp_role = bool(args.account_id) and is_service_principal_id(args.job_principal)
    if args.dry_run:
        print("\n".join(f"{s};" for s in statements))
        if sp_role:
            print(
                f"-- rule set {rule_set_name(args.account_id, args.job_principal)}: add servicePrincipals/"
                f"{args.app_principal} to {SERVICE_PRINCIPAL_USER_ROLE}"
            )
        if args.pii_group:
            print(f"-- group {PII_GROUP}: add {args.job_principal}")
        return 0

    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()
    failures = 0
    shown = w.statement_execution.execute_statement(
        warehouse_id=args.warehouse_id, statement="SHOW GRANTS ON CATALOG system", wait_timeout="50s"
    )
    shown, state = wait_for_statement(w, shown)
    rows = (shown.result.data_array or []) if state == "SUCCEEDED" and shown.result else []
    if system_grants_covered(rows):
        statements = [s for s in statements if not is_system_grant(s)]
        print("ok: `account users` holds USE CATALOG, USE SCHEMA and SELECT on system; no system-table grant needed")
    for sql in statements:
        result = w.statement_execution.execute_statement(
            warehouse_id=args.warehouse_id, statement=sql, wait_timeout="50s"
        )
        result, state = wait_for_statement(w, result)
        if state != "SUCCEEDED":
            failures += 1
            message = result.status.error.message if result.status and result.status.error else ""
            print(f"FAILED ({state}): {sql} {message}", file=sys.stderr)
        else:
            print(f"ok: {sql}")
    if sp_role:
        try:
            print(grant_service_principal_user(w, args.account_id, args.app_principal, args.job_principal))
        except Exception as e:  # noqa: BLE001 - reported with the other failures
            failures += 1
            print(
                f"FAILED: Service Principal User for {args.app_principal} on {args.job_principal}: {e}", file=sys.stderr
            )
    elif is_service_principal_id(args.job_principal):
        print("note: pass --account-id to let the app create discovery pipeline jobs that run as the job principal")
    if args.pii_group:
        try:
            print(add_to_pii_group(w, args.job_principal))
        except Exception as e:  # noqa: BLE001 - reported with the other failures
            failures += 1
            print(f"FAILED: {PII_GROUP} membership for {args.job_principal}: {e}", file=sys.stderr)
    if failures:
        print(f"{failures} statement(s) failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
