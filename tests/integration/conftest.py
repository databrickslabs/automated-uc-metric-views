"""Integration tests: they run against a Databricks workspace with the databricks-labs-pytester fixtures.

Environment (CONTRIBUTING.md): DATABRICKS_HOST and the usual SDK authentication, DATABRICKS_WAREHOUSE_ID,
AUMV_TEST_CATALOG (where the tests create and drop their schemas), and the optional AUMV_TEST_LAKEBASE_ENDPOINT,
AUMV_TEST_JOB_SP and AUMV_TEST_APP_URL. A test whose variables are missing is skipped.
"""

import pytest

from src.version import PRODUCT, __version__


@pytest.fixture
def product_info():
    return PRODUCT, __version__


@pytest.fixture
def catalog(env_or_skip):
    return env_or_skip("AUMV_TEST_CATALOG")


@pytest.fixture
def bearer_token(ws):
    return ws.config.authenticate()["Authorization"].split(" ", 1)[1]


@pytest.fixture
def executor(ws, env_or_skip, bearer_token):
    """The Statement API client the app and the validation use, on the test warehouse."""
    from src.sql_executor import SQLExecutor

    return SQLExecutor(ws.config.host, env_or_skip("DATABRICKS_WAREHOUSE_ID"), bearer_token)
