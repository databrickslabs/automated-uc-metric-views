"""Databricks job settings for discovery pipelines, built from the bundle's discovery job.

The bundle job is the Default pipeline and the template of every other one. A pipeline job is a copy of the template
with its own name, tags, schedule and pipeline_id parameter. The template's compute is not copied on a re-sync (Run
now patches compute per run), and the bundle-only fields (deployment, edit mode, schedule) are dropped. A pipeline
job runs as the template's service principal: the app cannot start jobs as a user, so a template that runs as its
deployer (bundle development mode) has no pipelines besides Default.

Settings are plain dicts in the Jobs API 2.2 shape (JobSettings.as_dict()). Everything here is pure.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from typing import Any, Mapping, Optional

JOB_NAME_PREFIX = "Automated UC Metric Views - discovery - "
DEFAULT_PIPELINE_CRON = "0 0 3 * * ?"
APP_TAG = "aumv_app"
PIPELINE_TAG = "aumv_pipeline_id"
PIPELINE_ID_PARAM = "pipeline_id"

# Task fields that select compute. Run now patches them per pipeline, so a re-sync keeps the job's own.
_COMPUTE_TASK_KEYS = ("new_cluster", "existing_cluster_id", "job_cluster_key", "environment_key", "libraries")
# Job fields that belong to the bundle job only, or that the pipeline sets itself.
_TEMPLATE_ONLY_KEYS = ("deployment", "edit_mode", "schedule", "trigger", "continuous", "tags", "name")
# Job fields that change what a run does; a change in the template triggers a re-sync of every pipeline job.
_FINGERPRINT_JOB_KEYS = (
    "run_as",
    "timeout_seconds",
    "email_notifications",
    "webhook_notifications",
    "notification_settings",
    "health",
)


class TemplateRunsAsUser(ValueError):
    """The template job has no run-as service principal, so the app cannot create pipeline jobs from it."""


_SP_APPLICATION_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)


def template_service_principal(template: Mapping[str, Any], effective_run_as: str = "") -> Optional[str]:
    """Application id of the service principal the template runs as, or None when it runs as a user.

    ``effective_run_as`` is the job's run_as_user_name from jobs.get: a job without a run_as block runs as its owner,
    which is a service principal when one deployed the bundle.
    """
    run_as = template.get("run_as") or {}
    name = str(run_as.get("service_principal_name") or "").strip()
    if name:
        return name
    owner = str(effective_run_as or "").strip()
    return owner if _SP_APPLICATION_ID.match(owner) else None


def pipeline_app_tag(app_name: str, lakebase_database: str) -> str:
    """Tag value that ties a pipeline job to one deployment (an app and its Lakebase database)."""
    return f"{app_name}/{lakebase_database}"


def job_schedule(cron: str, paused: bool) -> dict:
    """Jobs API schedule with an explicit pause status (a paused schedule keeps its cron)."""
    return {
        "quartz_cron_expression": cron,
        "timezone_id": "UTC",
        "pause_status": "PAUSED" if paused else "UNPAUSED",
    }


def _notebook_tasks(settings: Mapping[str, Any]) -> list:
    return [task for task in settings.get("tasks") or [] if task.get("notebook_task")]


def clone_job_settings(
    template: Mapping[str, Any],
    *,
    pipeline_id: int,
    pipeline_name: str,
    cron: str,
    paused: bool,
    app_tag: str,
    current: Optional[Mapping[str, Any]] = None,
    effective_run_as: str = "",
) -> dict:
    """Settings of a pipeline job: the template's tasks and run identity with the pipeline's own fields.

    ``current`` is the pipeline job's present settings on a re-sync: its compute (task compute fields and
    environments) is kept. Raises TemplateRunsAsUser when the template does not run as a service principal.
    """
    service_principal = template_service_principal(template, effective_run_as)
    if service_principal is None:
        raise TemplateRunsAsUser(
            "the discovery job runs as a user, so the app cannot create pipeline jobs; deploy with a run-as "
            "service principal (bundle target prod)"
        )
    settings = copy.deepcopy(dict(template))
    for key in _TEMPLATE_ONLY_KEYS:
        settings.pop(key, None)
    settings["name"] = f"{JOB_NAME_PREFIX}{pipeline_name}"
    settings["tags"] = {APP_TAG: app_tag, PIPELINE_TAG: str(pipeline_id)}
    settings["max_concurrent_runs"] = 1
    settings["queue"] = {"enabled": True}
    settings["schedule"] = job_schedule(cron, paused)
    settings["run_as"] = {"service_principal_name": service_principal}
    for task in _notebook_tasks(settings):
        params = dict(task["notebook_task"].get("base_parameters") or {})
        params[PIPELINE_ID_PARAM] = str(pipeline_id)
        task["notebook_task"]["base_parameters"] = params
    if current is not None:
        current_tasks = {task.get("task_key"): task for task in current.get("tasks") or []}
        for task in settings.get("tasks") or []:
            own = current_tasks.get(task.get("task_key"))
            if own is None:
                continue
            for key in _COMPUTE_TASK_KEYS:
                task.pop(key, None)
                if key in own:
                    task[key] = copy.deepcopy(own[key])
        if "environments" in current:
            settings["environments"] = copy.deepcopy(current["environments"])
    return settings


def template_fingerprint(template: Mapping[str, Any]) -> str:
    """Hash of what a pipeline job copies from the template: tasks without compute, and the run-shaping fields.

    Compute and the schedule are left out: the Default pipeline's Run now rewrites the template's compute, and each
    pipeline has its own schedule.
    """
    tasks = []
    for task in template.get("tasks") or []:
        kept = {key: value for key, value in task.items() if key not in _COMPUTE_TASK_KEYS}
        notebook = dict(kept.get("notebook_task") or {})
        params = dict(notebook.get("base_parameters") or {})
        params.pop(PIPELINE_ID_PARAM, None)
        if notebook:
            notebook["base_parameters"] = params
            kept["notebook_task"] = notebook
        tasks.append(kept)
    canonical = {"tasks": tasks, **{key: template.get(key) for key in _FINGERPRINT_JOB_KEYS}}
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, default=str).encode()).hexdigest()[:16]
