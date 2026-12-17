"""Release version and user agent, the single source for the app, both jobs and HTTP clients."""

from __future__ import annotations

import logging

__version__ = "0.1.0"

PRODUCT = "automated-uc-metric-views"
USER_AGENT = f"{PRODUCT}/{__version__}"

logger = logging.getLogger(__name__)


def register_user_agent() -> None:
    """Tag Databricks SDK calls of this process with the product name and version (Labs telemetry)."""
    try:
        from databricks.sdk.config import with_user_agent_extra

        with_user_agent_extra(PRODUCT, __version__)
    except Exception as exc:  # noqa: BLE001 - telemetry must never stop the app or a job
        logger.info("Databricks SDK user agent not set: %s", exc)
