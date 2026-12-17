#!/usr/bin/env python3
"""
DESTRUCTIVE: truncate every Automated UC Metric Views Lakebase data table except Settings and pipelines.

Clears the discovery patterns, runs, adoption state and mv_status tracking in the app's Lakebase
schema; ``discovery_config`` (the Settings UI) and ``discovery_pipelines`` (each pipeline has a job in
the workspace) are kept. Use it only for a deliberate reset.

Dry run is the default: the script prints the endpoint and the row count of every table it would
truncate, and changes nothing. Pass ``--yes`` to truncate.

Truncating ``mv_status`` orphans tracking: the metric views that were created in Unity Catalog stay
where they are, but the app has no record of them, so it cannot validate, finalize or roll
them back. Drop or re-create those views in Unity Catalog yourself if they must go.

There is no default endpoint. Set LAKEBASE_ENDPOINT to the Lakebase endpoint resource name
(``projects/<project>/branches/<branch>/endpoints/<endpoint>``); the script exits 2 without it.

Usage:
  LAKEBASE_ENDPOINT=projects/.../endpoints/... python3 scripts/truncate_discovery_data.py        # dry run
  LAKEBASE_ENDPOINT=projects/.../endpoints/... python3 scripts/truncate_discovery_data.py --yes  # truncate

Env:
  LAKEBASE_ENDPOINT              - required: Lakebase endpoint resource name
  DATABRICKS_CONFIG_PROFILE      - Databricks CLI profile (optional)
  AUMV_LAKEBASE_DATABASE_NAME    - Postgres database name (default automated_uc_metric_views)
"""

from __future__ import annotations

import argparse
import os
import sys

SCHEMA = "automated_uc_metric_views"
# discovery_config = Settings UI; never truncated here.
_SETTINGS_TABLE = "discovery_config"
# Tables the reset keeps: the Settings, and the pipelines (their jobs exist in the workspace).
_KEPT_TABLES = (_SETTINGS_TABLE, "discovery_pipelines")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--yes", action="store_true", help="truncate the tables (without it, dry run only)")
    args = parser.parse_args(argv)

    endpoint = os.environ.get("LAKEBASE_ENDPOINT", "").strip()
    if not endpoint:
        print(
            "Set LAKEBASE_ENDPOINT to the Lakebase endpoint resource name "
            "(projects/<project>/branches/<branch>/endpoints/<endpoint>). There is no default.",
            file=sys.stderr,
        )
        return 2
    database = os.environ.get("AUMV_LAKEBASE_DATABASE_NAME", "automated_uc_metric_views")

    import psycopg2
    from databricks.sdk import WorkspaceClient

    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE")
    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()

    ep = w.postgres.get_endpoint(name=endpoint)
    host = ep.status.hosts.host  # type: ignore[union-attr]  # see report
    cred = w.postgres.generate_database_credential(endpoint=endpoint)
    user = w.current_user.me().user_name

    print(f"Endpoint: {endpoint}")
    print(f"Database: {database} (schema {SCHEMA})")

    conn = psycopg2.connect(
        host=host,
        dbname=database,
        user=user,
        password=cred.token,
        port=5432,
        sslmode="require",
    )
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s
          AND table_type = 'BASE TABLE'
          AND table_name <> ALL(%s)
        ORDER BY table_name
        """,
        (SCHEMA, list(_KEPT_TABLES)),
    )
    # Excluded in SQL and again here, so the kept tables are never truncated even if the query changes.
    names = [row[0] for row in cur.fetchall() if row[0] not in _KEPT_TABLES]
    fqns = [f"{SCHEMA}.{name}" for name in names]
    counts = {}
    for name, fqn in zip(names, fqns):
        cur.execute(f"SELECT COUNT(*) FROM {fqn}")
        counts[name] = cur.fetchone()[0]

    if not fqns:
        print(f"No tables to truncate in {SCHEMA} (excluding {', '.join(_KEPT_TABLES)}).")
    else:
        mode = "TRUNCATE" if args.yes else "DRY RUN (would truncate)"
        print(f"{mode}, {len(fqns)} tables:")
        for name in names:
            print(f"  {SCHEMA}.{name}: {counts[name]} rows")

    if not args.yes:
        if fqns:
            print("Nothing changed. Re-run with --yes to truncate these tables.")
        _print_settings_count(cur)
        cur.close()
        conn.close()
        return 0

    if fqns:
        try:
            # No CASCADE: the schema defines no foreign keys, and every table except the kept tables is
            # in this one statement. Omit RESTART IDENTITY: Lakebase credentials may not own sequences.
            cur.execute("TRUNCATE TABLE " + ", ".join(fqns))
            for fqn in fqns:
                print(f"TRUNCATED {fqn}")
        except Exception as e:  # noqa: BLE001 - reported, and the script exits with status 1
            print(f"ERROR TRUNCATE: {e}", file=sys.stderr)
            cur.close()
            conn.close()
            return 1

    _print_settings_count(cur)
    cur.close()
    conn.close()
    return 0


def _print_settings_count(cur) -> None:
    for table in _KEPT_TABLES:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {SCHEMA}.{table}")
            print(f"{table} preserved: {cur.fetchone()[0]} rows")
        except Exception as e:  # noqa: BLE001 - a table missing on an older schema is only reported
            print(f"{table} preserved: not counted ({e})")


if __name__ == "__main__":
    raise SystemExit(main())
