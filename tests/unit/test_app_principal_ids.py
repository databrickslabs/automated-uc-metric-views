"""Discovery excludes the probes of every app principal that ever ran the app, not only the current one.

The app persists its client id in discovery_config "app_principal_ids" when it triggers discovery. The key is
internal: it is never editable and never returned by GET /config."""

from app.backend.discovery_job_params import app_principal_ids_to_persist, editable_config_keys
from src.discovery_filters import (
    APP_PRINCIPAL_IDS_CONFIG_KEY,
    discovery_excluded_principals,
    encode_app_principal_ids,
    merge_app_principal_ids,
    parse_app_principal_ids,
)

OLD_APP = "aaaaaaaa-0000-4000-8000-000000000001"
CURRENT_APP = "bbbbbbbb-0000-4000-8000-000000000002"
HUMAN = "analyst@example.com"


def _excluded_by_principal(executed_by, excluded):
    """Mirrors the notebook filter: lower(executed_by) isin the excluded principals."""
    return executed_by.lower() in excluded


def test_key_name_is_stable():
    assert APP_PRINCIPAL_IDS_CONFIG_KEY == "app_principal_ids"


def test_key_is_not_an_editable_config_key():
    assert APP_PRINCIPAL_IDS_CONFIG_KEY not in editable_config_keys()


def test_parse_accepts_a_json_list_and_tolerates_bad_values():
    assert parse_app_principal_ids(f'["{OLD_APP}", " {CURRENT_APP} ", ""]') == sorted([OLD_APP, CURRENT_APP])
    assert parse_app_principal_ids(None) == []
    assert parse_app_principal_ids("") == []
    assert parse_app_principal_ids("not json") == []
    assert parse_app_principal_ids('{"a": 1}') == []


def test_merge_appends_the_current_principal_once():
    stored = encode_app_principal_ids([OLD_APP])
    merged = merge_app_principal_ids(stored, CURRENT_APP.upper())
    assert set(merged) == {OLD_APP, CURRENT_APP.upper()}
    assert merge_app_principal_ids(stored, OLD_APP.upper()) == [OLD_APP]


def test_discovery_excludes_every_stored_principal_and_the_widget():
    stored = encode_app_principal_ids([OLD_APP, CURRENT_APP])
    excluded = discovery_excluded_principals(stored, "")
    assert excluded == sorted([OLD_APP, CURRENT_APP])
    assert _excluded_by_principal(OLD_APP.upper(), excluded)
    assert _excluded_by_principal(CURRENT_APP, excluded)


def test_discovery_adds_the_widget_principal_to_the_stored_list():
    excluded = discovery_excluded_principals(encode_app_principal_ids([OLD_APP]), CURRENT_APP)
    assert set(excluded) == {OLD_APP, CURRENT_APP}


def test_humans_are_kept_when_principals_are_excluded():
    excluded = discovery_excluded_principals(encode_app_principal_ids([OLD_APP]), CURRENT_APP)
    assert not _excluded_by_principal(HUMAN, excluded)


def test_no_principals_excludes_nothing():
    assert discovery_excluded_principals(None, "") == []


def test_trigger_persists_the_app_principal_when_it_is_new(monkeypatch):
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", CURRENT_APP)
    key, value = app_principal_ids_to_persist({APP_PRINCIPAL_IDS_CONFIG_KEY: encode_app_principal_ids([OLD_APP])})
    assert key == APP_PRINCIPAL_IDS_CONFIG_KEY
    assert set(parse_app_principal_ids(value)) == {OLD_APP, CURRENT_APP}


def test_trigger_writes_a_first_principal_when_nothing_is_stored(monkeypatch):
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", CURRENT_APP)
    key, value = app_principal_ids_to_persist({})
    assert parse_app_principal_ids(value) == [CURRENT_APP]


def test_trigger_skips_the_write_when_the_principal_is_already_stored(monkeypatch):
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", CURRENT_APP)
    assert (
        app_principal_ids_to_persist({APP_PRINCIPAL_IDS_CONFIG_KEY: encode_app_principal_ids([CURRENT_APP.upper()])})
        is None
    )


def test_trigger_writes_nothing_without_a_client_id(monkeypatch):
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    assert app_principal_ids_to_persist({}) is None
