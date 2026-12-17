"""Staging retention helpers for the discovery job.

The discovery notebook stages up to three intermediate tables, each partitioned by run_id: the scoped query history
(Delta fallback only, see df_materialize), the parsed unique statements (Delta fallback or forced), and the filtered
candidates (always Delta). The job removes its own partitions on success and on failure. A run that dies before that
cleanup (driver loss, cancellation, timeout) leaves its partitions behind, so after a successful run the notebook keeps
the newest STAGING_RUN_RETENTION runs, ranked by pipeline_runs.started_at, plus the runs of other pipelines still in
progress, and deletes the partitions of the others.
The functions here are pure, so the retention rule is testable without Spark.
"""

from __future__ import annotations

import re
from typing import Iterable, Sequence, Tuple

# Newest runs kept in each staging table (the current run is always kept on top of this).
STAGING_RUN_RETENTION = 5

# Same rule the notebook applies before a run_id is interpolated into SQL (_assert_safe_run_id_sql).
_RUN_ID_RE = re.compile(r"[a-zA-Z0-9_-]+")


def _is_safe_run_id(run_id: str) -> bool:
    return bool(_RUN_ID_RE.fullmatch(run_id))


def select_retained_run_ids(
    run_stamps: Iterable[Tuple[str, object]],
    current_run_id: str,
    keep_n: int = STAGING_RUN_RETENTION,
    running_run_ids: Iterable[str] = (),
) -> list[str]:
    """Return the run_ids to keep: the current run, the runs still in progress, and the newest `keep_n` other runs.

    `run_stamps` holds (run_id, started_at) pairs from pipeline_runs. `running_run_ids` are runs of other pipelines
    still in progress: their partitions are in use, however many newer runs there are. Ids that fail the run_id rule
    are skipped, so they are never interpolated into SQL. Rows with a missing timestamp rank oldest.
    """
    if not _is_safe_run_id(current_run_id):
        raise ValueError(f"Invalid current run_id for staging retention: {current_run_id!r}")
    if keep_n < 1:
        raise ValueError(f"keep_n must be at least 1, got {keep_n}")
    ranked = [
        (str(run_id), stamp)
        for run_id, stamp in run_stamps
        if run_id and str(run_id) != current_run_id and _is_safe_run_id(str(run_id))
    ]
    # Newest first. A missing timestamp (None) ranks below every real one.
    ranked.sort(key=lambda item: (item[1] is not None, item[1] or 0), reverse=True)
    kept = [run_id for run_id, _ in ranked[:keep_n]]
    running = [str(run_id) for run_id in running_run_ids if run_id and _is_safe_run_id(str(run_id))]
    return sorted({current_run_id, *kept, *running})


def build_retention_delete_sql(table_backticked: str, keep_run_ids: Sequence[str]) -> str:
    """Build `DELETE ... WHERE run_id NOT IN (...)` for one staging table.

    `table_backticked` is the job's own backticked three-part name (validated identifiers). Every kept run_id is
    checked against the run_id rule before it is quoted. An empty keep list is refused, because it would delete
    every partition including the current run.
    """
    if not keep_run_ids:
        raise ValueError("Refusing staging retention with an empty keep list")
    for run_id in keep_run_ids:
        if not _is_safe_run_id(run_id):
            raise ValueError(f"Invalid run_id for staging retention: {run_id!r}")
    literals = ", ".join(f"'{run_id}'" for run_id in keep_run_ids)
    return f"DELETE FROM {table_backticked} WHERE run_id NOT IN ({literals})"
