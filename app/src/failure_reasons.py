"""Generic failure reasons for validation results and adoption summaries.

Warehouse and driver error text can echo literal values from the statement that failed, so it never
goes into a stored row or an API response. Callers store ``"<generic reason> (error_id <id>)"``: the
generic reason says what kind of failure it was, and the error_id points at the full text, which is
logged server-side under the same id. Admins read the logs; other callers see only the reason.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

logger = logging.getLogger(__name__)

QUERY_FAILED = "query failed"
PERMISSION_DENIED = "permission denied"
PARSE_FAILED = "SQL does not parse"


def failure_reason(generic: str, detail: Any, *, context: str) -> str:
    """Generic reason plus an error_id. ``detail`` (exception or warehouse text) is logged, never returned."""
    error_id = uuid.uuid4().hex
    logger.warning("%s: %s error_id=%s detail=%s", context, generic, error_id, detail)
    return f"{generic} (error_id {error_id})"
