"""Redaction for callers who are not app admins.

Mined and generated SQL is shared with every app user so they can understand a candidate, but
filter literals can carry customer data (account numbers, names, dates). Non-admins get the
normalized form produced by ``src.ast_parser`` (every literal replaced by a placeholder); admins
get the full text.

Diagnostic payloads also carry infrastructure detail (workspace host, warehouse id, statement
text and warehouse responses). ``redact_payload`` walks nested dicts and lists, so the rule holds
at any depth, and drops those keys for non-admins. Other users' identities are not shown to
non-admins either: ``identity_view`` replaces them with an ``is_owner`` flag.
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Iterable

import yaml

from src.ddl_guard import DDLRejected, parse_metric_view_ddl, render_metric_view_yaml

# Literal masking lives in src.sql_masking so the adoption job can store masked SQL too. Re-exported
# here because the routes import mask_sql from this module.
from src.sql_masking import mask_expression_map, mask_sql, mask_text_literals

SQL_FIELDS = ("example_sql", "example_sql_snapshot", "original_sql", "rewritten_sql", "sql")

# Maps of ``name -> SQL expression`` (for example derived_expressions). Every value is masked.
EXPRESSION_MAP_KEYS = frozenset({"derived_expressions"})

# Generated or stored metric view YAML and DDL. Every expression inside is literal-masked for non-admins
# (see mask_metric_view_ddl); the structure stays valid YAML so owners can still read and edit metadata.
DDL_KEYS = frozenset({"ddl", "approved_ddl", "yaml", "create_sql", "metric_view_yaml"})
# Mined token -> {kind, name, expr}. The expr is SQL and the token is derived from mined SQL: both masked.
FIELD_MAP_KEYS = frozenset({"field_map"})
_ITEM_SECTIONS = ("dimensions", "fields", "measures")

# Shown to non-admins in place of raw warehouse or driver error text. Admins see the stored text.
GENERIC_FAILURE_TEXT = "The operation failed. Ask an app admin for the details."

# Keys that describe the infrastructure or carry raw statement text. Dropped at any depth.
INFRA_KEYS = frozenset(
    {
        "workspace_host",
        "warehouse_id",
        "statement_api_response_text",
        "statement_preview",
        "example_sql_preview",
        "compile_probe_sql",
        "compile_probe_sql_preview",
        "preview_compile_probe_sql_preview",
        "derived_expressions_preview",
        "expression_ast_sql_preview",
        "expression_ast_sql",
        "auth_source",
        # Materialization planner detail: can carry raw CREATE error text from the warehouse.
        "eligibility_reason",
        # Probe error text from the warehouse (generator table-type probe).
        "fallback_probe_error",
    }
)
# Inside a ``technical`` block, error text can echo literal values from the failed statement.
TECHNICAL_ONLY_DROP_KEYS = frozenset({"error_message", "error"})


def redact_payload(obj: Any, fields: Iterable[str] = SQL_FIELDS, *, _technical: bool = False) -> Any:
    """Recursively mask SQL fields and drop infrastructure keys. Returns a new structure."""
    fields = frozenset(fields)
    if isinstance(obj, list):
        return [redact_payload(item, fields, _technical=_technical) for item in obj]
    if not isinstance(obj, dict):
        return obj
    out: dict = {}
    for key, value in obj.items():
        name = str(key)
        if name in INFRA_KEYS or (_technical and name in TECHNICAL_ONLY_DROP_KEYS):
            continue
        if name in fields and isinstance(value, str) and value:
            out[key] = mask_sql(value)
            continue
        if name in EXPRESSION_MAP_KEYS and value:
            out[key] = mask_expression_map(value)
            continue
        if name in DDL_KEYS and isinstance(value, str) and value:
            out[key] = mask_metric_view_ddl(value)
            continue
        if name in FIELD_MAP_KEYS and value:
            out[key] = mask_field_map(value)
            continue
        out[key] = redact_payload(value, fields, _technical=_technical or name == "technical")
    return out


def _mask_nested_strings(value: Any) -> Any:
    if isinstance(value, str):
        return mask_sql(value) if value else value
    if isinstance(value, list):
        return [_mask_nested_strings(v) for v in value]
    if isinstance(value, dict):
        return {k: _mask_nested_strings(v) for k, v in value.items()}
    return value


def _mask_join_list(joins: Any) -> Any:
    if not isinstance(joins, list):
        return joins
    out = []
    for join in joins:
        if isinstance(join, dict):
            join = dict(join)
            if isinstance(join.get("on"), str) and join["on"]:
                join["on"] = mask_sql(join["on"])
            if isinstance(join.get("joins"), list):
                join["joins"] = _mask_join_list(join["joins"])
        out.append(join)
    return out


def mask_metric_view_doc(doc: dict) -> dict:
    """A parsed metric view document with every expression literal-masked (returns a new dict).

    Masked: the ``expr`` of every dimension, field and measure, the ``on`` of every join (nested joins
    included), the top-level ``filter``, and every string inside a ``window`` block. Names, the source,
    and the materialization block (names, schedule, cap) hold no SQL expression and are kept.
    """
    out = dict(doc)
    for section in _ITEM_SECTIONS:
        items = out.get(section)
        if not isinstance(items, list):
            continue
        masked_items = []
        for item in items:
            if isinstance(item, dict):
                item = dict(item)
                if isinstance(item.get("expr"), str) and item["expr"]:
                    item["expr"] = mask_sql(item["expr"])
                if "window" in item:
                    item["window"] = _mask_nested_strings(item["window"])
            masked_items.append(item)
        out[section] = masked_items
    if "joins" in out:
        out["joins"] = _mask_join_list(out["joins"])
    if isinstance(out.get("filter"), str) and out["filter"]:
        out["filter"] = mask_sql(out["filter"])
    return out


def mask_metric_view_ddl(ddl: Any) -> str:
    """Literal-masked copy of a metric view DDL, or of its YAML body, that stays valid YAML.

    A strict metric view statement is parsed, masked expression by expression, and re-rendered under
    the same ``CREATE ... AS $$`` head. A bare YAML mapping is masked the same way. Text that is neither
    falls back to the regex mask, which keeps no structure but never leaks a literal.
    """
    text = str(ddl or "")
    if not text.strip():
        return ""
    try:
        parsed = parse_metric_view_ddl(text)
    except DDLRejected:
        parsed = None
    if parsed is not None:
        head = text[: text.index("$$") + 2]
        return f"{head}\n{render_metric_view_yaml(mask_metric_view_doc(parsed.doc))}$$"
    try:
        body_doc = yaml.safe_load(text)
    except yaml.YAMLError:
        body_doc = None
    if isinstance(body_doc, dict):
        return render_metric_view_yaml(mask_metric_view_doc(body_doc))
    return mask_text_literals(text)


def mask_field_map(field_map: Any) -> Any:
    """Field map with every entry's ``expr`` literal-masked, and the mined token keys masked as well.

    Accepts the mapping or its JSON text (the same shape the stored column can take).
    """
    as_text = isinstance(field_map, str)
    if as_text:
        try:
            field_map = json.loads(field_map) if field_map.strip() else None
        except ValueError:
            return mask_text_literals(field_map)
    if not isinstance(field_map, dict):
        return json.dumps(field_map) if as_text else field_map
    out: dict = {}
    for token, entry in field_map.items():
        # Tokens are identifiers, not SQL: the regex mask removes any literal and keeps the shape.
        key = mask_text_literals(token) if isinstance(token, str) and token else token
        if isinstance(entry, dict):
            entry = dict(entry)
            if isinstance(entry.get("expr"), str) and entry["expr"]:
                entry["expr"] = mask_sql(entry["expr"])
        out[key] = entry
    return json.dumps(out) if as_text else out


def redact_rows(rows: Iterable[dict], fields: Iterable[str] = SQL_FIELDS) -> list[dict]:
    fields = tuple(fields)
    return [redact_payload(r, fields) for r in rows]


def identity_view(row: dict, field: str, *, is_admin: bool, identities: frozenset) -> dict:
    """Show ``field`` (a user identity) to admins; for others, blank it and add ``is_owner``."""
    out = dict(row)
    value = str(out.get(field) or "").strip().lower()
    out["is_owner"] = bool(value) and value in identities
    if not is_admin:
        out[field] = None
    return out


def restrict_fields(row: dict, fields: Iterable[str], *, allowed: bool, blank: Any = None) -> dict:
    """Blank the given fields unless the caller is allowed to see them."""
    if allowed:
        return row
    out = dict(row)
    for field in fields:
        if field in out:
            out[field] = blank
    return out


def new_error_id() -> str:
    """Correlation id returned to callers with a generic error; the full detail is logged under it."""
    return uuid.uuid4().hex


def error_text_for(text: Any, *, is_admin: bool, generic: str = GENERIC_FAILURE_TEXT) -> Any:
    """Stored error text for admins; a generic message for everyone else (empty text stays empty)."""
    if is_admin or not text:
        return text
    return generic
