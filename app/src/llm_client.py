"""
LLM client for Databricks inference: Model Serving ``/invocations`` or AI Gateway
``/mlflow/v1/chat/completions`` (MLflow OpenAI-compatible).

Used for:
  - MV DDL generation
  - UC Metric View definition generation
  - Business context extraction for pattern labels
"""

import json
import logging
import re
import time
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import Timeout as RequestsTimeout
from urllib3.util.retry import Retry

from .config import DatabricksConfig
from .cost_tracking import extract_llm_usage
from .version import USER_AGENT

logger = logging.getLogger(__name__)


def _message_content_to_str(raw: Any) -> str:
    """OpenAI-compatible APIs may return content as str or list of parts."""
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw
    if isinstance(raw, list):
        parts: list[str] = []
        for part in raw:
            if isinstance(part, str):
                parts.append(part)
            elif isinstance(part, dict):
                # Only text blocks are answer text. Reasoning blocks (for example from claude-opus-5-5)
                # carry no "text" key and must not be parsed as the answer.
                if part.get("type") in (None, "text", "output_text") and "text" in part:
                    parts.append(str(part["text"]))
            else:
                parts.append(str(part))
        return "".join(parts)
    return str(raw)


# Unity Gateway (model services registered in Unity Catalog under system.ai), OpenAI-compatible.
UNITY_GATEWAY_CHAT_PATH = "/ai-gateway/mlflow/v1/chat/completions"
DEFAULT_GATEWAY_MODEL = "system.ai.claude-opus-5-5"
# Gateway answers that mean "use the serving endpoint instead" (model or region not available,
# principal not granted on the model service).
_GATEWAY_FALLBACK_STATUSES = frozenset({400, 401, 403, 404})


class LLMCancelled(RuntimeError):
    """Raised instead of another attempt once the caller has cancelled (its client disconnected)."""


class LLMClient:
    def __init__(self, config: DatabricksConfig, cancel_event: Any = None):
        self.config = config
        # Optional threading.Event. When set, no further attempt starts and a backoff wait ends at once.
        self.cancel_event = cancel_event
        primary_mode = (config.llm_primary_mode or "gateway").strip().lower()
        gateway = (config.llm_gateway_url or "").strip()
        if primary_mode not in {"gateway", "serving"}:
            logger.warning("Unknown llm_primary_mode=%r; defaulting to gateway", primary_mode)
            primary_mode = "gateway"
        if primary_mode == "gateway" and not gateway and (config.workspace_url or "").strip():
            # No explicit gateway URL: use this workspace's Unity Gateway.
            gateway = f"{config.workspace_url.rstrip('/')}{UNITY_GATEWAY_CHAT_PATH}"

        self._gateway_model = (config.llm_gateway_model or DEFAULT_GATEWAY_MODEL).strip()
        self._gateway_workspace_id = (config.llm_gateway_workspace_id or "").strip()
        self._serving_endpoint = (config.text_gen_endpoint or "").strip()

        self._use_gateway = primary_mode == "gateway" and bool(gateway)
        # Set after a model rejects the temperature field; later calls then omit it.
        self._omit_temperature = False
        if primary_mode == "gateway" and not gateway:
            logger.info(
                "LLM primary mode is gateway but LLM_GATEWAY_URL is empty; falling back to serving endpoint %s",
                self._serving_endpoint or "(unset)",
            )
        if not self._use_gateway and not self._serving_endpoint:
            raise RuntimeError("No LLM backend configured. Set LLM_GATEWAY_URL or bind a serving endpoint resource.")
        if self._use_gateway:
            self._url = gateway.rstrip("/")
            self._endpoint_label = f"ai_gateway model={self._gateway_model}"
        else:
            self._url = f"{config.workspace_url.rstrip('/')}/serving-endpoints/{self._serving_endpoint}/invocations"
            self._endpoint_label = f"serving/{self._serving_endpoint}"
        self._headers = {
            "Authorization": f"Bearer {config.token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": USER_AGENT,
        }
        # Avoid stale keep-alive through some proxies / gateways (reduces spurious RST).
        if self._use_gateway:
            self._headers["Connection"] = "close"
        if self._use_gateway and self._gateway_workspace_id:
            self._headers["X-Databricks-Workspace-Id"] = self._gateway_workspace_id

        self._session = requests.Session()
        # urllib3 retries for transient transport errors before our app-level loop runs.
        _retry = Retry(
            total=3,
            connect=3,
            read=2,
            backoff_factor=1.0,
            status_forcelist=(429, 502, 503, 504),
            allowed_methods=frozenset({"POST"}),
        )
        self._session.mount("https://", HTTPAdapter(max_retries=_retry))
        self._session.mount("http://", HTTPAdapter(max_retries=_retry))

    def _switch_to_serving(self) -> None:
        """Route the rest of this client's calls to the resource-bound serving endpoint."""
        self._use_gateway = False
        self._url = f"{self.config.workspace_url.rstrip('/')}/serving-endpoints/{self._serving_endpoint}/invocations"
        self._endpoint_label = f"serving/{self._serving_endpoint}"
        self._headers.pop("Connection", None)
        self._headers.pop("X-Databricks-Workspace-Id", None)

    def _sleep_before_retry(self, seconds: float) -> None:
        """Back off before the next attempt. A cancelled call stops here instead of retrying."""
        if self.cancel_event is None:
            time.sleep(seconds)
            return
        if self.cancel_event.wait(seconds):
            raise LLMCancelled("LLM call cancelled: the caller disconnected")

    def _log_url(self) -> str:
        try:
            p = urlparse(self._url)
            return f"{p.scheme}://{p.netloc}{p.path or ''}"
        except (TypeError, ValueError):
            return "(invalid url)"

    def generate(
        self,
        prompt: str,
        temperature: Optional[float] = None,
        max_tokens: Optional[int] = None,
        *,
        return_metadata: bool = False,
    ) -> str | Dict[str, Any]:
        """Send a prompt and return the text response."""
        max_tok = max_tokens or self.config.max_tokens
        temp = temperature if temperature is not None else self.config.temperature
        if self._use_gateway:
            payload: Dict[str, Any] = {
                "model": self._gateway_model,
                "messages": [{"role": "user", "content": prompt}],
                "max_tokens": max_tok,
                "temperature": temp,
            }
        else:
            payload = {
                "messages": [{"role": "user", "content": prompt}],
                "max_tokens": max_tok,
                "temperature": temp,
            }
        if self._omit_temperature:
            payload.pop("temperature", None)

        backoff = self.config.retry_delay
        timeout_sec = self.config.timeout
        for attempt in range(self.config.max_retries):
            if self.cancel_event is not None and self.cancel_event.is_set():
                raise LLMCancelled("LLM call cancelled: the caller disconnected")
            try:
                t0 = time.monotonic()
                logger.info(
                    "LLM POST attempt %d/%d %s timeout=%ss",
                    attempt + 1,
                    self.config.max_retries,
                    self._endpoint_label,
                    timeout_sec,
                )
                resp = self._session.post(
                    self._url,
                    headers=self._headers,
                    json=payload,
                    timeout=timeout_sec,
                    stream=False,
                )
                resp.raise_for_status()
                data = resp.json()
                ch0 = (data.get("choices") or [{}])[0]
                msg = ch0.get("message") or {}
                content = _message_content_to_str(msg.get("content"))
                elapsed = time.monotonic() - t0
                logger.info("LLM OK in %.1fs (%s)", elapsed, self._endpoint_label)
                if return_metadata:
                    return {
                        "text": content.strip(),
                        "usage": extract_llm_usage(data),
                        "backend": "gateway" if self._use_gateway else "serving",
                        "model": self._gateway_model if self._use_gateway else self._serving_endpoint,
                        "latency_sec": elapsed,
                    }
                return content.strip()

            except RequestsTimeout as e:
                logger.error(
                    "LLM timeout after %ss (%s): %s",
                    timeout_sec,
                    self._endpoint_label,
                    e,
                )
                raise RuntimeError(
                    f"LLM request timed out after {timeout_sec}s. "
                    "Increase discovery_config llm_timeout_sec or reduce prompt size."
                ) from e

            except requests.exceptions.HTTPError as e:
                # requests.Response is falsy for every 4xx/5xx, so test for None, not truthiness.
                status = e.response.status_code if e.response is not None else 0
                if status == 429 or status >= 500:
                    logger.warning(
                        "HTTP %d on attempt %d, retrying in %.1fs...",
                        status,
                        attempt + 1,
                        backoff,
                    )
                    self._sleep_before_retry(backoff)
                    backoff *= 2
                else:
                    body = ""
                    if e.response is not None:
                        try:
                            body = (e.response.text or "")[:500]
                        except Exception:  # noqa: BLE001 - reading the error body is best effort
                            body = ""
                    # The body is kept only for the temperature check below; logs carry status and length.
                    logger.error("HTTP error %s (%s): body_chars=%d", status, self._endpoint_label, len(body or ""))
                    if status == 400 and "temperature" in payload and "temperature parameter" in body:
                        # Some models (for example claude-opus-5-5) reject the temperature field. Retry once
                        # without it, and keep omitting it for this client; the model's default sampling applies.
                        logger.warning("Model %s rejects temperature; retrying without it", self._endpoint_label)
                        self._omit_temperature = True
                        payload = {k: v for k, v in payload.items() if k != "temperature"}
                        continue
                    if self._use_gateway and self._serving_endpoint and status in _GATEWAY_FALLBACK_STATUSES:
                        logger.warning(
                            "Unity Gateway refused model %s (HTTP %s); falling back to serving endpoint %s",
                            self._gateway_model,
                            status,
                            self._serving_endpoint,
                        )
                        self._switch_to_serving()
                        return self.generate(prompt, temperature, max_tokens, return_metadata=return_metadata)
                    raise
            except RequestsConnectionError as e:
                logger.error(
                    "LLM connection error (attempt %d/%d) url=%s: %s. "
                    "If this persists: confirm the app network can reach the configured LLM backend, "
                    "the app service principal can use it, and the deploy-time LLM env vars are correct.",
                    attempt + 1,
                    self.config.max_retries,
                    self._log_url(),
                    e,
                )
                self._sleep_before_retry(backoff)
                backoff = min(backoff * 2, 30.0)
            except Exception as e:  # noqa: BLE001 - every request error is retried with backoff
                logger.error("Request error on attempt %d (%s): %s", attempt + 1, self._endpoint_label, e)
                self._sleep_before_retry(backoff)
                backoff *= 1.5

        raise RuntimeError(f"LLM call failed after {self.config.max_retries} attempts")

    def generate_json(
        self,
        prompt: str,
        *,
        return_metadata: bool = False,
    ) -> Dict[str, Any]:
        """Send a prompt and parse a JSON object from the response."""
        llm_response: Any = self.generate(prompt, return_metadata=return_metadata)
        if return_metadata:
            raw = str((llm_response or {}).get("text") or "")
        else:
            raw = str(llm_response or "")
        match = re.search(r"\{.*\}", raw, re.DOTALL)
        if match:
            try:
                parsed = json.loads(match.group(0))
                if return_metadata:
                    return {
                        "parsed": parsed,
                        "usage": llm_response.get("usage") or {},
                        "backend": llm_response.get("backend"),
                        "model": llm_response.get("model"),
                        "latency_sec": llm_response.get("latency_sec"),
                    }
                return parsed
            except json.JSONDecodeError:
                pass

        logger.warning("Failed to parse JSON from LLM response: %s", raw[:200])
        if return_metadata:
            return {
                "parsed": {"raw_response": raw},
                "usage": llm_response.get("usage") or {},
                "backend": llm_response.get("backend"),
                "model": llm_response.get("model"),
                "latency_sec": llm_response.get("latency_sec"),
            }
        return {"raw_response": raw}
