import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# `app` (backend routes) imports from the repository root; the shared `src` package lives in app/src.
for _path in (ROOT, ROOT / "app"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))


import pytest  # noqa: E402


def pytest_configure(config):
    # Wall-clock budget tests: CI runs them without coverage, whose tracing slows Python 3.11 down.
    config.addinivalue_line("markers", "timing: wall-clock budget test, run without coverage")


from src.measure_tokens import set_measure_token_key  # noqa: E402

# Fixed per-session key for measure tokens, so token values are deterministic in tests. The discovery job and
# the app load a random key from Lakebase in production (discovery_config.token_key).
TEST_MEASURE_TOKEN_KEY = "test-measure-token-key-0123456789abcdef"
set_measure_token_key(TEST_MEASURE_TOKEN_KEY)


@pytest.fixture
def identities(monkeypatch):
    """Fake OBO identities: tok-admin (admins group), tok-app-manager (CAN_MANAGE), tok-owner, tok-other."""
    from tests.unit.identity_helpers import install_fake_identities

    auth = install_fake_identities(monkeypatch)
    yield auth
    with auth._CONTEXT_LOCK:
        auth._CONTEXT_CACHE.clear()


# Route-test clients shared by several modules. Their builders live next to the fakes they use.
@pytest.fixture
def wf(monkeypatch, identities):
    from tests.unit.test_identity_authorization import build_wf_client

    return build_wf_client(monkeypatch)


@pytest.fixture
def wf2(monkeypatch, identities):
    from tests.unit.test_route_access_guards import build_wf2_client

    return build_wf2_client(monkeypatch)


@pytest.fixture
def settings_client(monkeypatch, identities):
    from tests.unit.test_identity_authorization import build_settings_client

    return build_settings_client(monkeypatch)


# A skipped unit test hides whatever made it skip (a missing module, a broken import), so the unit suite fails on
# any skip. An integration test skips by design when the workspace resource it needs is not configured.
_SKIPPED: list = []


def pytest_runtest_logreport(report):
    if report.skipped and report.nodeid.startswith("tests/unit/"):
        _SKIPPED.append(report.nodeid)


def pytest_sessionfinish(session, exitstatus):
    if _SKIPPED and exitstatus == 0:
        session.exitstatus = 1
        print(f"\nFAILED: {len(_SKIPPED)} test(s) skipped; skips are not allowed: {_SKIPPED[:10]}")
