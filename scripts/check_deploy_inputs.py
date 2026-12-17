#!/usr/bin/env python3
"""Refuse a deploy whose required inputs are missing or empty. Run it before `databricks bundle deploy`.

`bundle validate` already fails when a variable has no default and no value (warehouse_id and
run_as_service_principal_id in databricks.yml have none). It accepts an empty string, though, and an
empty warehouse_id or run-as application ID would only fail later, at deploy time, with an unclear error.
This script checks the values themselves:

  every target:  warehouse_id is set (a SQL warehouse id)
  dev only:      lakebase_database_owner is set (the deployer's Lakebase owner role slug; prod does not use it,
                 because its database is owned by the job role the bundle creates)
  prod only:     run_as_service_principal_id is set and is an application ID (a UUID)
                 run_as_lakebase_role_id is a Lakebase role slug (never a UUID or an email)

Values come from --var key=value (same as the CLI) or from BUNDLE_VAR_<name> environment variables,
in that order. A variable missing from both is reported as missing.

Usage:
  python3 scripts/check_deploy_inputs.py -t prod --var warehouse_id=<id> --var run_as_service_principal_id=<uuid>
  python3 scripts/check_deploy_inputs.py -t dev --var warehouse_id=<id>

Exit status: 0 when every check passes, 1 with one line per problem otherwise.
"""

from __future__ import annotations

import argparse
import os
import re
import sys

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_ROLE_SLUG_RE = re.compile(r"^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$")


def _value(name: str, cli_vars: dict[str, str]) -> str | None:
    if name in cli_vars:
        return cli_vars[name].strip()
    env = os.environ.get(f"BUNDLE_VAR_{name}")
    if env is not None:
        return env.strip()
    return None


def check(target: str, cli_vars: dict[str, str]) -> list[str]:
    """Problems with the deploy inputs for one target (empty list when the inputs are fine)."""
    problems: list[str] = []

    warehouse = _value("warehouse_id", cli_vars)
    if not warehouse:
        problems.append("warehouse_id is empty or missing: pass --var warehouse_id=<SQL warehouse id>.")

    if target == "dev" and not _value("lakebase_database_owner", cli_vars):
        problems.append(
            "lakebase_database_owner is empty or missing: pass --var lakebase_database_owner=<owner role id> "
            "(the Lakebase role slug that owns the database; see INSTALL step 4)."
        )

    if target == "prod":
        run_as = _value("run_as_service_principal_id", cli_vars)
        if not run_as:
            problems.append(
                "run_as_service_principal_id is empty or missing: the prod target runs both jobs as a "
                "service principal. Pass --var run_as_service_principal_id=<application id (UUID)>."
            )
        elif not _UUID_RE.match(run_as):
            problems.append(f"run_as_service_principal_id must be an application ID (a UUID), got {run_as!r}.")

        role = _value("run_as_lakebase_role_id", cli_vars)
        if role is not None and not _ROLE_SLUG_RE.match(role):
            problems.append(
                f"run_as_lakebase_role_id must be a lowercase Lakebase role slug such as aumv-job, got {role!r}. "
                "The application ID goes in run_as_service_principal_id."
            )

    return problems


def _parse_vars(items: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise SystemExit(f"--var must be key=value: {item!r}")
        key, value = item.split("=", 1)
        out[key.strip()] = value
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-t", "--target", default="dev", choices=["dev", "prod"])
    parser.add_argument("--var", action="append", default=[], metavar="KEY=VALUE")
    args = parser.parse_args(argv)

    problems = check(args.target, _parse_vars(args.var))
    if problems:
        for problem in problems:
            print(f"DEPLOY INPUT ERROR ({args.target}): {problem}", file=sys.stderr)
        return 1
    print(f"Deploy inputs look right for target {args.target}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
