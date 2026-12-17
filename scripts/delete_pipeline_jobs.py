#!/usr/bin/env python3
"""
Delete the discovery pipeline jobs the app created for one deployment (run it before `bundle destroy`).

The bundle owns the Default pipeline's job. Every other pipeline has a job the app created, tagged
`aumv_app=<app name>/<Lakebase database>` and `aumv_pipeline_id=<id>`; `bundle destroy` does not know them. This
script lists the jobs with this deployment's tag and, with --yes, cancels their runs and deletes them. Jobs of other
deployments (another app name or database) are never touched. Dry run is the default.

Usage:
  python3 scripts/delete_pipeline_jobs.py --app-name <app> --database <lakebase-database> [--profile <p>]        # dry run
  python3 scripts/delete_pipeline_jobs.py --app-name <app> --database <lakebase-database> [--profile <p>] --yes  # delete
"""

from __future__ import annotations

import argparse
import sys
from typing import Any, List

APP_TAG = "aumv_app"
PIPELINE_TAG = "aumv_pipeline_id"


def deployment_tag(app_name: str, database: str) -> str:
    # Same value as src/pipeline_jobs.py pipeline_app_tag, which the app writes on every pipeline job.
    return f"{app_name}/{database}"


def pipeline_jobs(jobs: List[Any], tag: str) -> List[Any]:
    """Jobs whose settings carry this deployment's tag and a pipeline id."""
    out = []
    for job in jobs:
        tags = (getattr(job, "settings", None) and job.settings.tags) or {}
        if tags.get(APP_TAG) == tag and str(tags.get(PIPELINE_TAG) or "").strip():
            out.append(job)
    return out


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--app-name", required=True, help="Bundle variable app_name")
    parser.add_argument(
        "--database", required=True, help="Lakebase database name (bundle variable lakebase_database_name)"
    )
    parser.add_argument("--profile")
    parser.add_argument("--yes", action="store_true", help="Delete the jobs (default: list them only)")
    args = parser.parse_args(argv)

    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()
    tag = deployment_tag(args.app_name, args.database)
    found = pipeline_jobs(list(w.jobs.list(expand_tasks=False)), tag)
    if not found:
        print(f"No discovery pipeline jobs tagged {APP_TAG}={tag}.")
        return 0
    for job in found:
        print(f"{'DELETE' if args.yes else 'would delete'} job {job.job_id}: {job.settings.name}")
    if not args.yes:
        print("Nothing changed. Re-run with --yes to delete these jobs.")
        return 0
    failures = 0
    for job in found:
        try:
            w.jobs.cancel_all_runs(job_id=job.job_id)
            w.jobs.delete(job_id=job.job_id)
            print(f"DELETED job {job.job_id}")
        except Exception as e:  # noqa: BLE001 - reported, the others are still deleted
            failures += 1
            print(f"ERROR job {job.job_id}: {e}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
