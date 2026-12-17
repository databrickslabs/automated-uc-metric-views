"""The non-admin adoption summary names no source id in the schedule rationale."""

import copy

import app.backend.routes.management as management_module


def _summary():
    return {
        "refreshed_at": "2026-10-20T00:00:00Z",
        "usage": {"reads": 12},
        "materialization": {
            "schedule": {
                "rule": "daily",
                "rationale": [
                    "job 123456789 runs daily at 02:00 for 4 reads",
                    "dashboard 9f8e7d runs daily at 03:00",
                    "Reads spread across 9 hours",
                ],
            },
        },
    }


def test_non_admin_schedule_rationale_names_no_source_id():
    out = management_module._adoption_summary_for_response(_summary(), admin=False)
    rationale = out["materialization"]["schedule"]["rationale"]
    assert rationale == [
        "a scheduled job runs daily at 02:00 for 4 reads",
        "a scheduled dashboard runs daily at 03:00",
        "Reads spread across 9 hours",
    ]
    assert "123456789" not in str(out) and "9f8e7d" not in str(out)


def test_admin_keeps_the_source_ids_in_the_schedule_rationale():
    out = management_module._adoption_summary_for_response(_summary(), admin=True)
    assert out["materialization"]["schedule"]["rationale"][0] == "job 123456789 runs daily at 02:00 for 4 reads"


def test_non_admin_summary_without_a_schedule_rationale_is_unchanged_by_the_rationale_step():
    summary = {"refreshed_at": "x", "usage": {"reads": 1}, "materialization": {"schedule": {"rule": "daily"}}}
    out = management_module._adoption_summary_for_response(copy.deepcopy(summary), admin=False)
    assert out["materialization"] == {"schedule": {"rule": "daily"}}


def test_non_admin_summary_without_materialization_is_returned():
    out = management_module._adoption_summary_for_response({"usage": {"reads": 1}}, admin=False)
    assert out == {"usage": {"reads": 1}}


def test_the_stored_summary_is_not_mutated():
    summary = _summary()
    before = copy.deepcopy(summary)
    management_module._adoption_summary_for_response(summary, admin=False)
    assert summary == before
