"""One version string for the app, the jobs and every HTTP client (Labs telemetry)."""

import json
from pathlib import Path

from src.version import PRODUCT, USER_AGENT, __version__, register_user_agent

ROOT = Path(__file__).resolve().parents[2]


def test_user_agent_names_the_product_and_version():
    assert USER_AGENT == f"automated-uc-metric-views/{__version__}"
    assert PRODUCT == "automated-uc-metric-views"


def test_frontend_package_version_matches():
    pkg = json.loads((ROOT / "app" / "frontend" / "package.json").read_text())
    assert pkg["version"] == __version__


def test_http_clients_send_the_user_agent():
    from src.sql_executor import SQLExecutor

    ex = SQLExecutor("https://host", "wh", "token")
    assert ex._headers["User-Agent"] == USER_AGENT


def test_entry_points_and_jobs_register_the_sdk_user_agent():
    for rel in (
        "app/main.py",
        "app/backend/api.py",
        "app/notebooks/run_discovery.py",
        "app/notebooks/refresh_mv_adoption.py",
    ):
        assert "register_user_agent()" in (ROOT / rel).read_text(), rel


def test_register_user_agent_never_raises():
    register_user_agent()
    register_user_agent()
