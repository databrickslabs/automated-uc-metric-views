"""Discovery job compute: list node types (KX-style) and patch Jobs API before run_now."""

from __future__ import annotations

import dataclasses
import logging
import os
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute as compute_svc
from databricks.sdk.service.compute import ListClustersFilterBy, State
from databricks.sdk.service.jobs import Task

logger = logging.getLogger(__name__)

_NODE_TYPES_CACHE: Optional[Tuple[float, Dict[str, Any]]] = None
_NODE_TYPES_LOCK = threading.Lock()
_NODE_TYPES_TTL_SEC = 300.0


def _enum_str(val: Any) -> str:
    if val is None:
        return ""
    if hasattr(val, "value"):
        return str(val.value)
    return str(val)


# Server-side filter uses Clusters API 2.0 list + cluster_states=RUNNING (REST-equivalent).
_LIST_CLUSTERS_MAX = max(1, min(500, int(os.getenv("DISCOVERY_LIST_CLUSTERS_MAX", "200"))))


def _cluster_state_name(state: Any) -> str:
    """Normalize API/SDK state to a short upper name (handles Enum or string from JSON)."""
    if state is None:
        return ""
    if isinstance(state, str):
        s = state.strip().upper()
        return s.rsplit(".", 1)[-1] if "." in s else s
    if hasattr(state, "value"):
        return str(state.value).upper()
    s = str(state).upper()
    return s.rsplit(".", 1)[-1] if "." in s else s


def list_clusters() -> Dict[str, Any]:
    """List RUNNING clusters only (API filter), capped for large workspaces.

    Discovery runs as the app service principal, so the listing uses the app identity only.
    """
    failures: List[str] = []
    rows: List[Dict[str, Any]] = []
    run_filter = ListClustersFilterBy(cluster_states=[State.RUNNING])
    for label, ws in (("service_principal", WorkspaceClient()),):
        try:
            for c in ws.clusters.list(page_size=100, filter_by=run_filter):
                if not c.cluster_id:
                    continue
                # Defensive: API should only return RUNNING
                if _cluster_state_name(c.state) != "RUNNING":
                    continue
                rows.append(
                    {
                        "cluster_id": c.cluster_id,
                        "cluster_name": (c.cluster_name or "").strip() or c.cluster_id,
                        "state": _enum_str(c.state),
                        "spark_version": (c.spark_version or "").strip(),
                        "num_workers": int(c.num_workers or 0),
                    }
                )
                if len(rows) >= _LIST_CLUSTERS_MAX:
                    break
            rows.sort(key=lambda x: (x["cluster_name"] or x["cluster_id"]).lower())
            return {
                "clusters": rows,
                "count": len(rows),
                "source": label,
                "capped": len(rows) >= _LIST_CLUSTERS_MAX,
                "filter": "RUNNING",
            }
        except Exception as exc:  # noqa: BLE001 - each listing source may fail; the response reports it
            failures.append(f"{label}:{exc}")
            logger.warning("list_clusters failed (%s): %s", label, exc)
            break

    out: Dict[str, Any] = {"clusters": [], "count": 0, "source": "none", "failures": failures[:3]}
    if failures:
        out["warning"] = "Could not list clusters; check Jobs/Clusters API permissions for the app identity."
    return out


def _fetch_node_types(ws: WorkspaceClient) -> List[Any]:
    resp = ws.clusters.list_node_types()
    if not resp or not resp.node_types:
        return []
    return list(resp.node_types)


def list_node_types() -> Dict[str, Any]:
    """Node types via the app service principal (discovery runs as the SP); cache results briefly."""
    now = time.time()
    with _NODE_TYPES_LOCK:
        global _NODE_TYPES_CACHE
        if _NODE_TYPES_CACHE is not None:
            ts, data = _NODE_TYPES_CACHE
            if (now - ts) < _NODE_TYPES_TTL_SEC:
                return data

    raw: List[Any] = []
    source = "none"
    failures: List[str] = []

    clients: List[Tuple[str, WorkspaceClient]] = []
    try:
        clients.append(("service_principal", WorkspaceClient()))
    except Exception as exc:  # noqa: BLE001 - each listing source may fail; the response reports it
        failures.append(f"service_principal:init:{exc}")
        logger.warning("list_node_types service_principal client init failed: %s", exc)

    for mode, ws in clients:
        try:
            current = _fetch_node_types(ws)
            if current:
                raw = current
                source = mode
                break
            failures.append(f"{mode}:empty")
        except Exception as exc:  # noqa: BLE001 - each listing source may fail; the response reports it
            failures.append(f"{mode}:{exc}")
            logger.warning("list_node_types failed (%s): %s", mode, exc)

    items: List[Dict[str, Any]] = []
    for nt in raw:
        nid = str(nt.node_type_id or "")
        if not nid:
            continue
        if getattr(nt, "is_deprecated", False):
            continue
        mem_mb = int(nt.memory_mb or 0)
        cpus = float(nt.num_cores or 0)
        gpus = int(getattr(nt, "num_gpus", 0) or 0)
        category = str(nt.category or "Other")
        instance_id = str(nt.instance_type_id or nid)
        desc = str(nt.description or instance_id)
        display_order = int(nt.display_order or 9999)
        cpu_label = f"{cpus:.0f}" if cpus else "?"
        mem_label = f"{round(mem_mb / 1024)}GB" if mem_mb else "?"
        items.append(
            {
                "node_type_id": nid,
                "instance_type_id": instance_id,
                "category": category,
                "memory_gb": round(mem_mb / 1024, 1),
                "cpus": cpus,
                "gpus": gpus,
                "description": desc,
                "display_order": display_order,
                "label": f"{instance_id} ({cpu_label} CPU, {mem_label})",
            }
        )

    items.sort(key=lambda x: (x["category"], x["display_order"], x["cpus"], x["memory_gb"]))

    categories: Dict[str, List[Dict[str, Any]]] = {}
    for it in items:
        cat = it["category"]
        categories.setdefault(cat, []).append(it)

    result: Dict[str, Any] = {
        "node_types": items,
        "categories": categories,
        "count": len(items),
        "source": source,
    }
    if not items and failures:
        result["warning"] = "Node type discovery temporarily unavailable. Serverless remains available."
        result["failures"] = failures[:3]

    with _NODE_TYPES_LOCK:
        _NODE_TYPES_CACHE = (now, result)
    return result


def resolve_discovery_job_id(cfg: Optional[Dict[str, str]] = None) -> int:
    env = (os.getenv("DISCOVERY_JOB_ID") or "").strip()
    if not env:
        raise RuntimeError("DISCOVERY_JOB_ID env var must be set from the Databricks Apps job resource.")
    return int(env)


def resolve_adoption_job_id() -> Optional[int]:
    """Adoption job id from the app resource (ADOPTION_JOB_ID), or None when not bound."""
    raw = (os.getenv("ADOPTION_JOB_ID") or "").strip()
    return int(raw) if raw.isdigit() else None


def classic_spark_version() -> str:
    # Default: conservative LTS. Newer DBR 17.x+ LTS often uses scala2.13 in the API string (e.g. 17.3.x-scala2.13), not scala2.12.
    return os.getenv("DISCOVERY_CLASSIC_SPARK_VERSION", "15.4.x-scala2.12").strip() or "15.4.x-scala2.12"


def _first_on_demand_from_env() -> int:
    """First N nodes (incl. driver) use on-demand instances when the rest are Spot - avoids driver loss."""
    raw = (os.getenv("DISCOVERY_FIRST_ON_DEMAND") or "1").strip()
    try:
        n = int(raw)
    except ValueError:
        return 1
    return max(0, min(256, n))


def _cluster_spec_with_on_demand_driver(
    spec: compute_svc.ClusterSpec,
    ws: WorkspaceClient,
) -> compute_svc.ClusterSpec:
    n = _first_on_demand_from_env()
    if n <= 0:
        return spec
    cfg = ws.config
    try:
        if getattr(cfg, "is_aws", False):
            return dataclasses.replace(
                spec,
                aws_attributes=compute_svc.AwsAttributes(first_on_demand=n),
            )
        if getattr(cfg, "is_azure", False):
            return dataclasses.replace(
                spec,
                azure_attributes=compute_svc.AzureAttributes(first_on_demand=n),
            )
        if getattr(cfg, "is_gcp", False):
            return dataclasses.replace(
                spec,
                gcp_attributes=compute_svc.GcpAttributes(first_on_demand=n),
            )
    except Exception as exc:  # noqa: BLE001 - optional cloud attribute; the spec is used without it
        logger.warning("Could not set first_on_demand on cluster spec: %s", exc)
    return spec


def _select_notebook_task_index(tasks: List[Task]) -> int:
    preferred = (os.getenv("DISCOVERY_NOTEBOOK_TASK_KEY") or "").strip()
    if preferred:
        for i, t in enumerate(tasks or []):
            if t.task_key == preferred and t.notebook_task is not None:
                return i
    for i, t in enumerate(tasks or []):
        if t.notebook_task is not None:
            return i
    raise ValueError("Discovery job has no notebook task")


def _serverless_environment_key() -> Optional[str]:
    """When set (e.g. `default`), applied to the notebook task for serverless; must match job `environments`."""
    raw = (os.getenv("DISCOVERY_SERVERLESS_ENVIRONMENT_KEY") or "").strip()
    return raw or None


def patch_notebook_task_compute(
    task: Task,
    *,
    serverless: bool,
    node_type_id: Optional[str] = None,
    num_workers: int = 8,
    existing_cluster_id: Optional[str] = None,
    ws: Optional[WorkspaceClient] = None,
) -> Task:
    if serverless:
        repl: Dict[str, Any] = {
            "new_cluster": None,
            "existing_cluster_id": None,
            "job_cluster_key": None,
            # Serverless notebook tasks reject task-level libraries; dependencies are
            # installed by the notebook bootstrap / serverless environment instead.
            "libraries": None,
        }
        ek = _serverless_environment_key()
        if ek is not None:
            repl["environment_key"] = ek
        return dataclasses.replace(task, **repl)
    eid = (existing_cluster_id or "").strip()
    if eid:
        return dataclasses.replace(
            task,
            new_cluster=None,
            existing_cluster_id=eid,
            job_cluster_key=None,
            environment_key=None,
        )
    nid = (node_type_id or "").strip()
    if not nid:
        raise ValueError("node_type_id is required when discovery_compute_mode is classic")
    nw = max(1, min(256, int(num_workers or 8)))
    spec = compute_svc.ClusterSpec(
        spark_version=classic_spark_version(),
        node_type_id=nid,
        num_workers=nw,
        enable_elastic_disk=True,
        spark_conf={"spark.sql.shuffle.partitions": "auto"},
    )
    if ws is not None:
        spec = _cluster_spec_with_on_demand_driver(spec, ws)
        fod = _first_on_demand_from_env()
        if fod > 0:
            logger.info(
                "Classic cluster spec: spark_version=%s first_on_demand=%s",
                spec.spark_version,
                fod,
            )
    return dataclasses.replace(
        task,
        new_cluster=spec,
        existing_cluster_id=None,
        job_cluster_key=None,
        environment_key=None,
    )


def update_discovery_job_compute(
    ws: WorkspaceClient,
    job_id: int,
    *,
    serverless: bool,
    node_type_id: Optional[str] = None,
    num_workers: int = 8,
    existing_cluster_id: Optional[str] = None,
) -> None:
    job = ws.jobs.get(job_id)
    settings = job.settings
    if not settings or not settings.tasks:
        raise ValueError("Job has no tasks")

    tasks = list(settings.tasks)
    idx = _select_notebook_task_index(tasks)
    orig = tasks[idx]
    if orig.notebook_task is None:
        raise ValueError("Selected task is not a notebook task")
    new_task = patch_notebook_task_compute(
        orig,
        serverless=serverless,
        node_type_id=node_type_id,
        num_workers=num_workers,
        existing_cluster_id=existing_cluster_id,
        ws=ws,
    )
    tasks[idx] = new_task

    tk = orig.task_key
    eid = (existing_cluster_id or "").strip()

    # Build full settings from the current job (schedules, environments, git, name, …).
    new_settings = dataclasses.replace(settings, tasks=tasks)
    # jobs.update **merges**; omitting `new_cluster` in JSON does NOT delete the saved
    # new_cluster - the run keeps provisioning that classic cluster. jobs.reset replaces settings
    # in full so omitted keys (no new_cluster in Task.as_dict()) actually drop cluster compute.
    ws.jobs.reset(
        job_id=job_id,
        new_settings=new_settings,
    )
    logger.info(
        "Updated discovery job %s compute: serverless=%s existing_cluster_id=%s task_key=%s",
        job_id,
        serverless,
        eid or None,
        tk,
    )
