"""The Jobs API accepts the settings of a discovery pipeline job, built from a template job."""

import pytest

from src.pipeline_jobs import TemplateRunsAsUser, clone_job_settings, job_schedule, pipeline_app_tag


@pytest.fixture
def template(make_notebook, make_random):
    notebook = make_notebook()
    return {
        "name": f"aumv-it-template-{make_random(6)}",
        "max_concurrent_runs": 1,
        "tasks": [
            {
                "task_key": "discovery",
                "notebook_task": {"notebook_path": str(notebook.as_posix()), "base_parameters": {"pipeline_id": ""}},
            }
        ],
    }


def test_a_template_that_runs_as_a_user_gives_no_pipeline_job(template, ws):
    with pytest.raises(TemplateRunsAsUser):
        clone_job_settings(
            template, pipeline_id=2, pipeline_name="x", cron="0 0 3 * * ?", paused=True,
            app_tag="aumv/db", effective_run_as=ws.current_user.me().user_name,
        )  # fmt: skip


def test_pipeline_job_settings_round_trip_through_the_jobs_api(template, ws, env_or_skip, make_random):
    # The requests the app sends (app/backend/discovery_pipelines.py): the settings as the Jobs API 2.2 body.
    job_sp = env_or_skip("AUMV_TEST_JOB_SP")
    template = {**template, "run_as": {"service_principal_name": job_sp}}
    tag = pipeline_app_tag(f"aumv-it-{make_random(6)}", "db")
    settings = clone_job_settings(
        template, pipeline_id=7, pipeline_name=f"it-{make_random(6)}", cron="0 15 4 * * ?", paused=True, app_tag=tag
    )
    job_id = int(ws.api_client.do("POST", "/api/2.2/jobs/create", body=settings)["job_id"])
    try:
        got = ws.jobs.get(job_id=job_id).settings.as_dict()
        assert got["tags"] == {"aumv_app": tag, "aumv_pipeline_id": "7"}
        assert (
            got["schedule"]["pause_status"] == "PAUSED" and got["schedule"]["quartz_cron_expression"] == "0 15 4 * * ?"
        )
        assert got["queue"] == {"enabled": True} and got["run_as"] == {"service_principal_name": job_sp}
        assert got["tasks"][0]["notebook_task"]["base_parameters"]["pipeline_id"] == "7"
        body = {"job_id": job_id, "new_settings": {"schedule": job_schedule("0 15 4 * * ?", False)}}
        ws.api_client.do("POST", "/api/2.2/jobs/update", body=body)
        assert ws.jobs.get(job_id=job_id).settings.schedule.pause_status.value == "UNPAUSED"
    finally:
        ws.jobs.delete(job_id=job_id)
