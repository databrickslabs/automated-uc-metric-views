"""Materialize a Spark DataFrame once per run, for the discovery notebook.

On serverless, DataFrame.cache() computes the frame immediately and keeps a snapshot, so later steps read the
snapshot instead of re-running the source scan or the Pandas UDF. On classic compute the cache is lazy, so one count()
fills it before the first downstream read. Where the cache is unavailable (older client,
unsupported frame, runtime without the feature), the frame is written to a Delta staging table partitioned by run_id
and read back. Both paths return a frame that later steps read the same way.

Pure Python: the Spark calls come in as callables, so the fallback rule is testable without a cluster.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Callable, Tuple

logger = logging.getLogger(__name__)

MODE_CACHE = "cache"
MODE_DELTA = "delta"


def is_serverless_runtime() -> bool:
    """True on serverless compute, where DATABRICKS_RUNTIME_VERSION is a client version (for example client.5.0)."""
    return str(os.environ.get("DATABRICKS_RUNTIME_VERSION", "")).startswith("client.")


def materialize(
    df: Any,
    *,
    delta_fallback: Callable[[Any], Any],
    force_delta: bool = False,
    serverless: bool | None = None,
) -> Tuple[Any, str]:
    """Return (frame, mode) with mode `cache` or `delta`.

    `force_delta` skips the cache (used by the materialize_parsed_delta option). If `df.cache()` raises for any
    reason (unsupported frame, unsupported client, Spark Connect error), the frame goes to `delta_fallback`, which
    must write it to staging and return the frame re-read from there.
    """
    if force_delta:
        return delta_fallback(df), MODE_DELTA
    try:
        cached = df.cache()
        cached = cached if cached is not None else df
        if not (serverless if serverless is not None else is_serverless_runtime()):
            # Classic compute caches lazily: count() touches every partition, so the snapshot is complete before
            # the first downstream read. isEmpty() or first() would cache one partition only. Serverless caches
            # eagerly inside cache(), so no extra pass is needed there.
            cached.count()
    except Exception as cache_err:  # noqa: BLE001 - Delta staging is the fallback
        logger.warning("DataFrame cache unavailable, staging to Delta instead: %s", cache_err)
        return delta_fallback(df), MODE_DELTA
    return cached, MODE_CACHE


def release_frame(frame: Any, mode: str) -> None:
    """Release a cached snapshot. Delta-mode frames hold nothing to release. Never raises."""
    if mode != MODE_CACHE:
        return
    try:
        frame.unpersist()
    except Exception as release_err:  # noqa: BLE001 - the cache is released with the Spark session
        logger.warning("DataFrame unpersist failed (cache is released with the Spark session): %s", release_err)
