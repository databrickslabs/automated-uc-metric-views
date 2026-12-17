"""Metric view group naming: deterministic fallback names and the LLM naming contract.

Pure functions only. The discovery job uses ``fallback_group_names`` and never calls an LLM. The app
names groups in the background (``app/backend/group_naming.py``) with one LLM request per batch of
``NAMING_BATCH_SIZE`` groups, built by ``build_naming_prompt`` and read by ``parse_naming_response``.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, Iterator, List, Mapping, Sequence, Tuple

from .measure_tokens import composed_token_from_measure
from .sql_masking import contains_literal, literal_tokens, mask_sql

# naming_source values on metric_view_candidates. NULL counts as named, so names that
# already exist are never overwritten.
NAMING_SOURCE_FALLBACK = "fallback"
NAMING_SOURCE_LLM = "llm"

NAMING_BATCH_SIZE = 6
MAX_NAME_CHARS = 120
MAX_DESCRIPTION_CHARS = 500
MAX_EXAMPLE_SQL_CHARS = 500
MAX_EXAMPLE_SQLS = 2
MAX_PROMPT_TABLES = 8
MAX_PROMPT_DIMENSIONS = 8
MAX_PROMPT_MEASURES = 6


def needs_naming(row: Mapping[str, Any]) -> bool:
    """True when the group still carries a deterministic fallback name."""
    return str(row.get("naming_source") or "").strip().lower() == NAMING_SOURCE_FALLBACK


def chunked(items: Sequence[Any], size: int) -> Iterator[List[Any]]:
    step = max(1, int(size))
    for start in range(0, len(items), step):
        yield list(items[start : start + step])


def _humanize(text: str) -> str:
    return re.sub(r"[_\s]+", " ", str(text or "")).strip()


def _short_table(fqn: str) -> str:
    return _humanize(str(fqn).rsplit(".", 1)[-1])


def _truncate(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 3].rstrip() + "..."


def describe_measure(measure: str, composed_components: Mapping[str, Sequence[str]] | None = None) -> str:
    """Readable label for a measure key: ``SUM o_totalprice``, ``COUNT *`` or ``ratio: SUM a / COUNT *``."""
    token = composed_token_from_measure(measure)
    if token is not None:
        parts = [describe_measure(c) for c in (composed_components or {}).get(token) or [] if str(c or "").strip()]
        return ("ratio: " + " / ".join(parts)) if parts else "composed ratio"
    fields = str(measure or "").split(",")
    func = fields[0].strip().upper()
    args = [f.split("#", 1)[0].replace("+", " + ").strip() for f in fields[1:] if f and f != "default"]
    col = ", ".join(a for a in args if a) or "*"
    return f"{func} {col}".strip()


def _short_measure(measure: str, composed_components: Mapping[str, Sequence[str]] | None) -> str:
    if composed_token_from_measure(measure) is not None:
        return "composed ratio"
    return describe_measure(measure, composed_components)


def fallback_group_names(group: Mapping[str, Any]) -> Tuple[str, str]:
    """Deterministic (display_name, description) from the main table, measures and dimensions."""
    raw_tables = [str(t) for t in group.get("source_tables") or [] if str(t or "").strip()]
    tables = [_short_table(t) for t in raw_tables]
    dims = [_humanize(d) for d in group.get("dimensions") or [] if str(d or "").strip()]
    measures = [str(m) for m in group.get("measures") or [] if str(m or "").strip()]
    composed = group.get("composed_components") or {}

    if not tables:
        table_part = "Unknown"
    else:
        table_part = tables[0].title()
        if len(tables) > 1:
            table_part += " + " + ", ".join(t.title() for t in tables[1:3])
            if len(tables) > 3:
                table_part += f" +{len(tables) - 3} more"

    name_parts = [table_part]
    if measures:
        name_parts.append(", ".join(_short_measure(m, composed) for m in measures[:2]))
    name = " - ".join(name_parts)
    if dims:
        name += " by " + ", ".join(dims[:2]) + (f" +{len(dims) - 2}" if len(dims) > 2 else "")
    display_name = _truncate(name, MAX_NAME_CHARS)

    if len(raw_tables) > 1:
        sentence = [f"Queries joining {', '.join(tables)}"]
    else:
        sentence = [f"Queries on {tables[0]}" if tables else "Queries"]
    if measures:
        sentence.append("computing " + ", ".join(describe_measure(m, composed) for m in measures[:3]))
    if dims:
        sentence.append("grouped by " + ", ".join(dims[:4]))
    description = _truncate(", ".join(sentence) + ".", MAX_DESCRIPTION_CHARS)
    return display_name, description


def _example_sqls(group: Mapping[str, Any]) -> List[str]:
    sqls = [str(s) for s in group.get("example_sqls") or [] if str(s or "").strip()]
    if not sqls and str(group.get("example_sql") or "").strip():
        sqls = [str(group["example_sql"])]
    return sqls[:MAX_EXAMPLE_SQLS]


_PROMPT_HEADER = (
    "For each numbered group below, infer the business purpose of these repeated queries "
    "(not a technical/SQL explanation). Reply with a JSON array only, one object per group, in order:\n"
    '[{"group_id":"<same as input>","name":"<5-8 words, no table names>","description":"<one sentence>"},...]\n\n'
)


def build_naming_prompt(groups: Sequence[Mapping[str, Any]]) -> str:
    """One prompt for a batch of groups. Example SQL is literal-masked, then truncated per snippet.

    Literals (customer names, account numbers, dates) never reach the model; the model sees ``?``.
    """
    lines: List[str] = []
    for index, group in enumerate(groups, 1):
        composed = group.get("composed_components") or {}
        snippets = [f"({i}) {mask_sql(sql)[:MAX_EXAMPLE_SQL_CHARS]}" for i, sql in enumerate(_example_sqls(group), 1)]
        tables = [_short_table(t) for t in group.get("source_tables") or []]
        table_text = ", ".join(tables[:MAX_PROMPT_TABLES])
        if len(tables) > MAX_PROMPT_TABLES:
            table_text += f" (+{len(tables) - MAX_PROMPT_TABLES})"
        dims = ", ".join(str(d) for d in (group.get("dimensions") or [])[:MAX_PROMPT_DIMENSIONS]) or "(none)"
        measures = (
            ", ".join(describe_measure(str(m), composed) for m in (group.get("measures") or [])[:MAX_PROMPT_MEASURES])
            or "(none)"
        )
        lines.append(
            f'{index}. group_id="{group.get("group_id", "")}"\n'
            f"   example_sql: {' | '.join(snippets) if snippets else '(no SQL)'}\n"
            f"   tables: {table_text or '(none)'}\n"
            f"   dimensions: {dims}\n"
            f"   measures: {measures}"
        )
    return _PROMPT_HEADER + "\n\n".join(lines)


def _json_array(raw: Any) -> List[Any]:
    text = str(raw or "").strip()
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z]*\n?", "", text)
        text = re.sub(r"\n?```$", "", text).strip()
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        match = re.search(r"\[.*\]", text, re.DOTALL)
        if not match:
            return []
        try:
            parsed = json.loads(match.group(0))
        except json.JSONDecodeError:
            return []
    return parsed if isinstance(parsed, list) else []


def _clean(value: Any, limit: int) -> str:
    return _truncate(" ".join(str(value or "").split()), limit)


def _group_literals(group: Mapping[str, Any]) -> set:
    """Literal values in the group's original SQL (every example, not only the ones sent)."""
    sqls = _example_sqls(group) + [str(group.get("example_sql") or "")]
    tokens: set = set()
    for sql in sqls:
        tokens |= literal_tokens(sql)
    return tokens


def parse_naming_response(raw: Any, groups: Sequence[Mapping[str, Any]]) -> Dict[str, Dict[str, str]]:
    """Map group_id -> {display_name, description} for every usable item in the LLM answer.

    Items match by ``group_id``. An item without any ``group_id`` may match by position. Names of
    4 characters or fewer are rejected; an empty or too-short description keeps the fallback text.
    A name or description that repeats a literal from the group's SQL is dropped entirely, so the
    deterministic fallback name stays (the model must not echo customer values).
    """
    items = _json_array(raw)
    by_id = {str(item.get("group_id", "")): item for item in items if isinstance(item, dict)}
    named: Dict[str, Dict[str, str]] = {}
    for index, group in enumerate(groups):
        gid = str(group.get("group_id") or "")
        if not gid:
            continue
        row = by_id.get(gid)
        if row is None and index < len(items) and isinstance(items[index], dict):
            if not str(items[index].get("group_id") or "").strip():
                row = items[index]
        if not row:
            continue
        name = _clean(row.get("name"), MAX_NAME_CHARS)
        if len(name) <= 3:
            continue
        description = _clean(row.get("description"), MAX_DESCRIPTION_CHARS)
        literals = _group_literals(group)
        if contains_literal(name, literals) or contains_literal(description, literals):
            continue
        named[gid] = {
            "display_name": name,
            "description": description if len(description) > 5 else "",
        }
    return named
