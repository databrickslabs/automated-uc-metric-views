"""LLM client: gateway refusals fall back to the serving endpoint, and a model that rejects the
temperature field is retried once without it.

requests.Response is falsy for every 4xx and 5xx status, so the status check must test for None.
These tests use real requests.Response objects and raise_for_status(), so the falsy case is covered.
"""

from __future__ import annotations

import json

import pytest
import requests

from src.config import DatabricksConfig
from src.llm_client import LLMClient

WORKSPACE = "https://ws.example.com"
GATEWAY_URL = f"{WORKSPACE}/ai-gateway/mlflow/v1/chat/completions"


def _response(status: int, body: dict | str, url: str) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp.url = url
    resp.reason = "test"
    text = body if isinstance(body, str) else json.dumps(body)
    resp._content = text.encode()
    resp.encoding = "utf-8"
    return resp


class _Session:
    """Replays scripted responses and records each POST (url and payload)."""

    def __init__(self, responses: list[requests.Response]):
        self._responses = list(responses)
        self.calls: list[tuple[str, dict]] = []

    def post(self, url, headers=None, json=None, timeout=None, stream=False):  # requests API
        self.calls.append((url, dict(json or {})))
        return self._responses.pop(0)


def _client(session: _Session, serving: str = "databricks-claude-opus-5-5") -> LLMClient:
    cfg = DatabricksConfig(
        workspace_url=WORKSPACE,
        token="t",
        text_gen_endpoint=serving,
        llm_primary_mode="gateway",
        llm_gateway_url=GATEWAY_URL,
        llm_gateway_model="system.ai.claude-opus-5-5",
        max_retries=3,
        retry_delay=0.0,
    )
    client = LLMClient(cfg)
    client._session = session
    return client


OK_BODY = {"choices": [{"message": {"content": "named"}}]}


def test_gateway_400_falls_back_to_serving_endpoint():
    session = _Session(
        [
            _response(400, {"error_code": "BAD_REQUEST", "message": "BAD_REQUEST: model not available"}, GATEWAY_URL),
            _response(200, OK_BODY, f"{WORKSPACE}/serving-endpoints/databricks-claude-opus-5-5/invocations"),
        ]
    )
    client = _client(session)
    assert client.generate("hello", temperature=0.0) == "named"
    assert session.calls[0][0] == GATEWAY_URL
    assert "/serving-endpoints/databricks-claude-opus-5-5/invocations" in session.calls[1][0]


def test_temperature_rejection_is_retried_once_without_temperature():
    message = "BAD_REQUEST: Model us.anthropic.claude-opus-5-5 does not support the temperature parameter."
    session = _Session(
        [
            _response(400, {"error_code": "BAD_REQUEST", "message": message}, GATEWAY_URL),
            _response(200, OK_BODY, GATEWAY_URL),
        ]
    )
    client = _client(session)
    assert client.generate("hello", temperature=0.0) == "named"
    assert len(session.calls) == 2
    assert "temperature" in session.calls[0][1]
    assert "temperature" not in session.calls[1][1]
    assert session.calls[1][1]["messages"][0]["content"] == "hello"


def test_other_400_is_not_retried_without_temperature():
    session = _Session(
        [
            _response(400, {"error_code": "BAD_REQUEST", "message": "bad prompt"}, GATEWAY_URL),
            _response(
                400,
                {"error_code": "BAD_REQUEST", "message": "bad prompt"},
                f"{WORKSPACE}/serving-endpoints/databricks-claude-opus-5-5/invocations",
            ),
        ]
    )
    client = _client(session)
    with pytest.raises(requests.exceptions.HTTPError):
        client.generate("hello", temperature=0.0)
    # One gateway call, then the serving fallback; no third call that drops temperature.
    assert len(session.calls) == 2
    assert all("temperature" in payload for _, payload in session.calls)


def test_temperature_stays_omitted_for_later_calls():
    message = "BAD_REQUEST: Model us.anthropic.claude-opus-5-5 does not support the temperature parameter."
    session = _Session(
        [
            _response(400, {"error_code": "BAD_REQUEST", "message": message}, GATEWAY_URL),
            _response(200, OK_BODY, GATEWAY_URL),
            _response(200, OK_BODY, GATEWAY_URL),
        ]
    )
    client = _client(session)
    client.generate("first", temperature=0.0)
    client.generate("second", temperature=0.0)
    # The second call goes straight out without temperature: no extra 400 round trip.
    assert len(session.calls) == 3
    assert "temperature" not in session.calls[2][1]


def test_reasoning_blocks_are_not_answer_text():
    from src.llm_client import _message_content_to_str

    content = [
        {"type": "reasoning", "summary": [{"type": "summary_text", "text": "thinking"}]},
        {"type": "text", "text": '{"names": ["a"]}'},
    ]
    assert _message_content_to_str(content) == '{"names": ["a"]}'
    assert _message_content_to_str([{"type": "text", "text": "x"}, "y"]) == "xy"


# ---- Cancelled calls stop retrying ----


def test_a_cancelled_call_makes_no_attempt():
    import threading

    from src.llm_client import LLMCancelled

    session = _Session([_response(200, OK_BODY, GATEWAY_URL)])
    client = _client(session)
    client.cancel_event = threading.Event()
    client.cancel_event.set()
    with pytest.raises(LLMCancelled):
        client.generate("hello")
    assert session.calls == []


def test_cancel_during_a_retry_backoff_stops_the_retries():
    import threading

    from src.llm_client import LLMCancelled

    cancel = threading.Event()

    class _CancelOnFirstCall(_Session):
        def post(self, url, headers=None, json=None, timeout=None, stream=False):
            cancel.set()  # the caller disconnects while the first attempt is in flight
            return super().post(url, headers=headers, json=json, timeout=timeout, stream=stream)

    session = _CancelOnFirstCall([_response(429, {"message": "slow down"}, GATEWAY_URL)] * 3)
    client = _client(session)
    client.cancel_event = cancel
    with pytest.raises(LLMCancelled):
        client.generate("hello")
    assert len(session.calls) == 1
