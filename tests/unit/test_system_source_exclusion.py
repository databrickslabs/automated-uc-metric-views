"""System-catalog sources are excluded from candidate mining unless include_system_sources is set."""

from src.source_object_metadata import drop_system_source_groups


def _group(gid, tables):
    return {"group_id": gid, "source_tables": tables}


def test_system_only_group_is_dropped_by_default():
    groups = [_group("sys", ["system.query.history"]), _group("cust", ["demo.tpch.orders"])]
    kept = drop_system_source_groups(groups, include_system_sources=False)
    assert [g["group_id"] for g in kept] == ["cust"]


def test_group_touching_any_system_table_is_dropped_by_default():
    groups = [_group("mixed", ["demo.tpch.orders", "system.billing.usage"])]
    assert drop_system_source_groups(groups, include_system_sources=False) == []


def test_system_groups_kept_when_explicitly_included():
    groups = [_group("sys", ["system.query.history"]), _group("cust", ["demo.tpch.orders"])]
    kept = drop_system_source_groups(groups, include_system_sources=True)
    assert [g["group_id"] for g in kept] == ["sys", "cust"]


def test_string_source_tables_are_handled():
    groups = [{"group_id": "sys", "source_tables": "system.query.history"}]
    assert drop_system_source_groups(groups, include_system_sources=False) == []


def test_default_job_parameter_excludes_system_sources():
    from app.backend.discovery_job_params import NOTEBOOK_PARAM_DEFAULTS

    assert NOTEBOOK_PARAM_DEFAULTS["include_system_sources"] == "false"
