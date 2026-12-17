import sys
import types

import pytest
from fastapi import HTTPException
from starlette.requests import Request

import app.backend.auth as auth_module
import app.backend.db as db_module
from app.backend.discovery_compute import resolve_discovery_job_id
from app.backend.discovery_job_params import editable_config_keys, notebook_params_from_config
from src.config import DatabricksConfig
from src.llm_client import LLMClient

LAKEBASE_ENV_VARS = (
    "PGHOST",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "PGPORT",
    "PGSSLMODE",
    "PG_CONNECT_TIMEOUT",
    "LAKEBASE_ENDPOINT",
    "DATABRICKS_CLIENT_ID",
)


def _clear_env(monkeypatch, names):
    for name in names:
        monkeypatch.delenv(name, raising=False)


def _mock_psycopg2_available(monkeypatch):
    monkeypatch.setattr(db_module, "_psycopg2", object())


def _request(headers=None):
    header_items = []
    for key, value in (headers or {}).items():
        header_items.append((key.lower().encode("latin-1"), value.encode("latin-1")))
    return Request({"type": "http", "method": "GET", "path": "/", "headers": header_items})


def test_validate_lakebase_config_accepts_injected_pg_env(monkeypatch):
    _clear_env(monkeypatch, LAKEBASE_ENV_VARS)
    _mock_psycopg2_available(monkeypatch)
    monkeypatch.setenv("PGHOST", "lakebase.example")
    monkeypatch.setenv("PGDATABASE", "databricks_postgres")
    monkeypatch.setenv("PGUSER", "lakebase_role")
    monkeypatch.setenv("PGPASSWORD", "secret")

    db_module.validate_lakebase_config()
    params = db_module._get_conn_params()

    assert params["host"] == "lakebase.example"
    assert params["dbname"] == "databricks_postgres"
    assert params["user"] == "lakebase_role"
    assert params["password"] == "secret"


def test_validate_lakebase_config_rejects_partial_pg_env(monkeypatch):
    _clear_env(monkeypatch, LAKEBASE_ENV_VARS)
    _mock_psycopg2_available(monkeypatch)
    monkeypatch.setenv("PGHOST", "lakebase.example")

    with pytest.raises(db_module.LakebaseConfigError, match="Lakebase configuration is partial"):
        db_module.validate_lakebase_config()


def test_validate_lakebase_config_allows_sdk_generated_credentials_with_endpoint(monkeypatch):
    _clear_env(monkeypatch, LAKEBASE_ENV_VARS)
    _mock_psycopg2_available(monkeypatch)
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/test/branches/prod/endpoints/primary")

    db_module.validate_lakebase_config()


def test_validate_lakebase_config_requires_psycopg2(monkeypatch):
    _clear_env(monkeypatch, LAKEBASE_ENV_VARS)
    monkeypatch.setattr(db_module, "_psycopg2", None)
    monkeypatch.setenv("PGHOST", "lakebase.example")
    monkeypatch.setenv("PGDATABASE", "databricks_postgres")
    monkeypatch.setenv("PGUSER", "lakebase_role")
    monkeypatch.setenv("PGPASSWORD", "secret")

    with pytest.raises(db_module.LakebaseConfigError, match="psycopg2 is not available"):
        db_module.validate_lakebase_config()


def test_notebook_params_use_env_lakebase_endpoint(monkeypatch):
    _clear_env(monkeypatch, LAKEBASE_ENV_VARS)
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/test/branches/prod/endpoints/primary")
    monkeypatch.setenv("PGDATABASE", "automated_uc_metric_views")

    params = notebook_params_from_config({"lakebase_endpoint": "should_not_win"}, "run-123")

    assert params["run_id"] == "run-123"
    assert params["lakebase_endpoint"] == "projects/test/branches/prod/endpoints/primary"
    assert params["lakebase_database"] == "automated_uc_metric_views"
    assert params["arrow_max_records_per_batch"] == "16"
    assert params["max_parse_sql_chars"] == "50000"
    assert params["metadata_scope_mode"] == "observed"
    assert params["feature_support_bootstrap_n"] == "0"


def test_sdk_generated_conn_params_prefers_pguser_then_client_id(monkeypatch):
    _clear_env(monkeypatch, LAKEBASE_ENV_VARS)
    _mock_psycopg2_available(monkeypatch)
    monkeypatch.setenv("LAKEBASE_ENDPOINT", "projects/test/branches/prod/endpoints/primary")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "app-sp-id")

    class _Endpoint:
        class status:
            class hosts:
                host = "lakebase.example"

    class _Cred:
        token = "fresh-token"

    class _CurrentUser:
        user_name = "user@example.com"

    class _WorkspaceClient:
        def __init__(self):
            self.postgres = self
            self.current_user = self

        def get_endpoint(self, name):
            assert name == "projects/test/branches/prod/endpoints/primary"
            return _Endpoint()

        def generate_database_credential(self, endpoint):
            assert endpoint == "projects/test/branches/prod/endpoints/primary"
            return _Cred()

        def me(self):
            return _CurrentUser()

    fake_databricks = types.ModuleType("databricks")
    fake_sdk = types.ModuleType("databricks.sdk")
    fake_sdk.WorkspaceClient = _WorkspaceClient
    fake_databricks.sdk = fake_sdk
    monkeypatch.setitem(sys.modules, "databricks", fake_databricks)
    monkeypatch.setitem(sys.modules, "databricks.sdk", fake_sdk)

    params = db_module._sdk_generated_conn_params()

    assert params["host"] == "lakebase.example"
    assert params["dbname"] == "databricks_postgres"
    assert params["user"] == "app-sp-id"
    assert params["password"] == "fresh-token"


def test_editable_config_keys_exclude_deploy_time_wiring():
    keys = editable_config_keys()

    assert "discovery_job_id" not in keys
    assert "lakebase_endpoint" not in keys
    assert "llm_endpoint" not in keys
    assert "llm_chat_completions_url" not in keys
    assert "llm_gateway_model" not in keys


def test_resolve_discovery_job_id_uses_env_only(monkeypatch):
    monkeypatch.setenv("DISCOVERY_JOB_ID", "123456")

    assert resolve_discovery_job_id({"discovery_job_id": "999999"}) == 123456


def test_forwarded_user_token_has_no_pat_fallback_inside_databricks_apps(monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "dev-pat")
    monkeypatch.setenv("DATABRICKS_APP_NAME", "aumv")

    with pytest.raises(HTTPException) as exc_info:
        auth_module.current_user_token(_request())

    assert exc_info.value.status_code == 401


def test_current_user_token_uses_the_local_pat_outside_databricks_apps(monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "dev-pat")
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)

    assert auth_module.current_user_token(_request()) == "dev-pat"


def test_local_dev_bearer_token_is_explicit(monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "dev-pat")

    assert auth_module.get_local_dev_bearer_token() == "dev-pat"


def test_llm_client_uses_gateway_when_primary_mode_and_url_are_set():
    client = LLMClient(
        DatabricksConfig(
            workspace_url="https://dbc.example",
            token="token",
            text_gen_endpoint="serving-endpoint",
            llm_primary_mode="gateway",
            llm_gateway_url="https://ai-gateway.example/mlflow/v1/chat/completions",
            llm_gateway_model="system.ai.claude-opus-5-5",
            llm_gateway_workspace_id="12345",
        )
    )

    assert client._use_gateway is True
    assert client._url == "https://ai-gateway.example/mlflow/v1/chat/completions"
    assert client._headers["X-Databricks-Workspace-Id"] == "12345"


def test_llm_client_uses_unity_gateway_when_gateway_url_is_missing():
    client = LLMClient(
        DatabricksConfig(
            workspace_url="https://dbc.example",
            token="token",
            text_gen_endpoint="serving-endpoint",
            llm_primary_mode="gateway",
            llm_gateway_url=None,
        )
    )

    assert client._use_gateway is True
    assert client._url == "https://dbc.example/ai-gateway/mlflow/v1/chat/completions"
    assert client._gateway_model == "system.ai.claude-opus-5-5"


def test_llm_client_uses_serving_endpoint_without_workspace_or_gateway_url():
    client = LLMClient(
        DatabricksConfig(
            workspace_url="",
            token="token",
            text_gen_endpoint="serving-endpoint",
            llm_primary_mode="gateway",
            llm_gateway_url=None,
        )
    )

    assert client._use_gateway is False
    assert client._url.endswith("/serving-endpoints/serving-endpoint/invocations")


class _HttpResp:
    def __init__(self, status=200, body=None):
        self.status_code = status
        self.text = "denied" if status >= 400 else ""
        self._body = body or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)

    def json(self):
        return self._body


def test_gateway_403_falls_back_to_serving_endpoint_once(monkeypatch):
    client = LLMClient(
        DatabricksConfig(
            workspace_url="https://dbc.example",
            token="token",
            text_gen_endpoint="serving-endpoint",
            llm_primary_mode="gateway",
            llm_gateway_url=None,
        )
    )
    calls = []

    def fake_post(url, **kwargs):
        calls.append((url, kwargs["json"].get("model")))
        if len(calls) == 1:
            return _HttpResp(403)
        return _HttpResp(200, {"choices": [{"message": {"content": "Named"}}]})

    monkeypatch.setattr(client._session, "post", fake_post)

    assert client.generate("name this group") == "Named"
    assert calls == [
        ("https://dbc.example/ai-gateway/mlflow/v1/chat/completions", "system.ai.claude-opus-5-5"),
        ("https://dbc.example/serving-endpoints/serving-endpoint/invocations", None),
    ]
    assert client._use_gateway is False


def test_serving_403_after_gateway_fallback_is_raised_not_retried_again(monkeypatch):
    import requests

    client = LLMClient(
        DatabricksConfig(
            workspace_url="https://dbc.example",
            token="token",
            text_gen_endpoint="serving-endpoint",
            llm_primary_mode="gateway",
            llm_gateway_url=None,
        )
    )
    calls = []

    def always_403(url, **kwargs):
        calls.append(url)
        return _HttpResp(403)

    monkeypatch.setattr(client._session, "post", always_403)

    with pytest.raises(requests.HTTPError):
        client.generate("name this group")
    assert len(calls) == 2


def test_llm_client_generate_json_can_return_usage_metadata(monkeypatch):
    client = LLMClient(
        DatabricksConfig(
            workspace_url="https://dbc.example",
            token="token",
            text_gen_endpoint="serving-endpoint",
            llm_primary_mode="serving",
        )
    )

    class _Resp:
        def raise_for_status(self):
            return None

        def json(self):
            return {
                "choices": [{"message": {"content": '{"metric_view_name":"orders_metrics"}'}}],
                "usage": {
                    "prompt_tokens": 123,
                    "completion_tokens": 45,
                    "total_tokens": 168,
                },
            }

    monkeypatch.setattr(client._session, "post", lambda *args, **kwargs: _Resp())
    out = client.generate_json("name this", return_metadata=True)

    assert out["parsed"]["metric_view_name"] == "orders_metrics"
    assert out["usage"] == {
        "prompt_tokens": 123,
        "completion_tokens": 45,
        "total_tokens": 168,
    }
    assert out["backend"] == "serving"
    assert out["model"] == "serving-endpoint"
