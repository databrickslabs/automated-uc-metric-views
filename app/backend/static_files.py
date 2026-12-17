"""Path guard for serving the React build: a request may only read files under the frontend root."""

from __future__ import annotations

from pathlib import Path
from typing import Optional


def safe_frontend_file(root: Path, full_path: str) -> Optional[Path]:
    """The file for *full_path* when it is a regular file inside *root*; otherwise None.

    Absolute paths, ``..`` segments and symlinks that escape the root all resolve outside the
    root and are rejected. The caller falls back to index.html.
    """
    try:
        resolved_root = Path(root).resolve()
        candidate = (resolved_root / str(full_path or "")).resolve()
    except (OSError, ValueError, RuntimeError):
        return None
    if not candidate.is_relative_to(resolved_root):
        return None
    if not candidate.is_file():
        return None
    return candidate
