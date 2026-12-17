"""Strict parsing of stored metric view DDL before the app service principal executes it.

The app stores caller-editable DDL in ``mv_status.ddl``. Before the SP runs it, the statement
must be exactly one ``CREATE OR REPLACE VIEW <catalog.schema.name> WITH METRICS LANGUAGE YAML
AS $$ ... $$`` statement whose target is the registered view inside the configured output
catalog and schema, and whose body is a YAML mapping.
"""

from __future__ import annotations

import copy
import json
import re
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

import yaml

_PART = r"(?:`[^`]+`|[A-Za-z0-9_\-]+)"


MAX_DDL_BODY_BYTES = 64 * 1024
MERGE_TAG = "tag:yaml.org,2002:merge"


class _StrictLoader(yaml.SafeLoader):
    """SafeLoader that refuses a mapping with a duplicate key at any depth, and anchors, aliases
    and merge keys (``<<``) anywhere.

    A duplicated key would otherwise let the later value silently replace the earlier one, so the
    reviewed text and the text the SP compiles could differ. Anchors and aliases let a small body
    expand into a large document (billion-laughs style), and a merge key hides keys inside another
    mapping, so none of them are accepted.
    """

    def compose_node(self, parent, index):
        if self.check_event(yaml.AliasEvent):
            event = self.get_event()
            raise yaml.composer.ComposerError(
                None, None, "YAML aliases are not allowed in the metric view body", event.start_mark
            )
        event = self.peek_event()
        if getattr(event, "anchor", None) is not None:
            raise yaml.composer.ComposerError(
                None, None, "YAML anchors are not allowed in the metric view body", event.start_mark
            )
        return super().compose_node(parent, index)


def _construct_mapping_no_duplicates(loader, node, deep=False):
    if not isinstance(node, yaml.MappingNode):
        raise yaml.constructor.ConstructorError(None, None, "expected a mapping", node.start_mark)
    for key_node, _value_node in node.value:
        if key_node.tag == MERGE_TAG:
            raise yaml.constructor.ConstructorError(
                None, None, "YAML merge keys (<<) are not allowed", key_node.start_mark
            )
    loader.flatten_mapping(node)
    seen: set = set()
    mapping: dict = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=True)
        if isinstance(key, bool) and isinstance(key_node.value, str):
            # YAML 1.1 reads an unquoted ``on`` key as True. Keep the text, so a join's ``on:``
            # condition is still seen by the expression checks.
            key = key_node.value
        try:
            hash(key)
        except TypeError as exc:
            raise yaml.constructor.ConstructorError(
                None, None, "unhashable mapping key in the YAML body", key_node.start_mark
            ) from exc
        if key in seen:
            raise yaml.constructor.ConstructorError(
                None, None, f"duplicate key {key!r} in the YAML body", key_node.start_mark
            )
        seen.add(key)
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_StrictLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping_no_duplicates)

# Keys a metric view YAML may carry at the top level. Anything else is refused, including
# ``parameters`` (a parameter can change what an expression means at query time).
TOP_LEVEL_KEYS = frozenset(
    {
        "version",
        "comment",
        "source",
        "filter",
        "joins",
        "dimensions",
        "fields",
        "measures",
        "materialization",
    }
)
ITEM_SECTIONS = ("dimensions", "fields", "measures")
# Agent metadata: the only item keys an owner may change on an existing field or measure.
METADATA_KEYS = frozenset({"display_name", "comment", "synonyms", "format"})
MATERIALIZATION_KEYS = frozenset({"schedule", "mode", "materialized_views"})
MATERIALIZED_VIEW_KEYS = frozenset({"name", "type", "dimensions", "measures", "cluster_by", "partition_by"})
# Per-mapping allowlists from the metric view YAML spec. Unknown keys are refused at every depth.
ITEM_KEYS = frozenset({"name", "expr", "comment", "display_name", "format", "synonyms", "window"})
WINDOW_KEYS = frozenset({"order", "range", "semiadditive", "offset"})
JOIN_KEYS = frozenset({"name", "source", "on", "using", "cardinality", "joins", "rely"})
RELY_KEYS = frozenset({"at_most_one_match"})
MATERIALIZATION_MODES = frozenset({"relaxed"})
MATERIALIZED_VIEW_TYPES = frozenset({"aggregated", "unaggregated"})
_SIMPLE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")

# Built-in functions a metric view expression may call. Standard functions parse to typed sqlglot
# nodes (SUM, DATE_TRUNC, COALESCE, ...) and are built-in by construction; this list gates the names
# sqlglot leaves as ``Anonymous``, plus the MEASURE() reference that composed measures use.
ALLOWED_FUNCTIONS = frozenset(
    {
        # metric view reference
        "measure",
        # aggregates
        "sum",
        "count",
        "avg",
        "min",
        "max",
        "count_if",
        "approx_count_distinct",
        "stddev",
        "stddev_samp",
        "stddev_pop",
        "variance",
        "var_samp",
        "var_pop",
        "median",
        "mode",
        "percentile_approx",
        "approx_percentile",
        "first",
        "first_value",
        "last",
        "last_value",
        "any_value",
        "collect_list",
        "collect_set",
        "array_agg",
        "max_by",
        "min_by",
        "bool_and",
        "bool_or",
        "every",
        "some",
        "corr",
        "covar_samp",
        "covar_pop",
        "skewness",
        "kurtosis",
        # dates and times
        "date_trunc",
        "trunc",
        "date_format",
        "to_date",
        "to_timestamp",
        "year",
        "month",
        "day",
        "dayofweek",
        "weekofyear",
        "quarter",
        "hour",
        "date_add",
        "date_sub",
        "datediff",
        "months_between",
        "current_date",
        "current_timestamp",
        "now",
        "date_part",
        "extract",
        "to_char",
        # conditionals and nulls
        "coalesce",
        "nullif",
        "if",
        "iff",
        "nvl",
        "nvl2",
        "ifnull",
        "isnull",
        "isnotnull",
        "isnan",
        "nanvl",
        "greatest",
        "least",
        # numeric
        "round",
        "floor",
        "ceil",
        "ceiling",
        "abs",
        "power",
        "pow",
        "sqrt",
        "ln",
        "log",
        "log10",
        "exp",
        "sign",
        "try_divide",
        "pmod",
        "mod",
        # strings
        "cast",
        "try_cast",
        "concat",
        "concat_ws",
        "lower",
        "upper",
        "lcase",
        "ucase",
        "trim",
        "ltrim",
        "rtrim",
        "substring",
        "substr",
        "left",
        "right",
        "length",
        "char_length",
        "regexp_replace",
        "regexp_extract",
        "split_part",
        "startswith",
        "endswith",
        "contains",
        "replace",
        "reverse",
        "repeat",
        "lpad",
        "rpad",
        "initcap",
        "translate",
        "instr",
        "locate",
        "position",
        # arrays and hashing
        "array_contains",
        "size",
        "array_size",
        "cardinality",
        "array_max",
        "array_min",
        "md5",
        "sha2",
        "hash",
        "unix_timestamp",
        "from_unixtime",
    }
)


def function_violations(tree) -> list[str]:
    """Names of function calls that are qualified (catalog.schema.fn) or not on the allowlist."""
    from sqlglot import exp

    found: list[str] = []
    for node in tree.find_all(exp.Dot):
        if isinstance(node.expression, exp.Func):
            found.append(f"{node.expression.sql(dialect='databricks')[:60]} (qualified function call)")
    for node in tree.find_all(exp.Anonymous):
        name = str(node.name or "")
        qualified = isinstance(node.parent, exp.Dot) and node.parent.expression is node
        if qualified or name.lower() not in ALLOWED_FUNCTIONS:
            found.append(f"{name or '<anonymous>'} (not an allowed built-in)")
    return found


_TARGET = rf"(?P<target>{_PART}(?:\s*\.\s*{_PART}){{0,2}})"

_METRIC_VIEW_HEAD = re.compile(
    rf"\A\s*CREATE\s+OR\s+REPLACE\s+VIEW\s+{_TARGET}\s+WITH\s+METRICS\s+LANGUAGE\s+YAML\s+AS\s+\$\$",
    re.IGNORECASE,
)
_ANY_CREATE_TARGET = re.compile(
    rf"\A\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW\s+{_TARGET}",
    re.IGNORECASE,
)
_PART_RE = re.compile(_PART)


class DDLRejected(ValueError):
    """The DDL is not an acceptable metric view statement."""


class DDLFunctionRejected(DDLRejected):
    """An expression calls a function outside the allowlist. The message names the function; the
    routes return generic text for non-admins (``DDLRejected`` with this type is the only one that does)."""

    def __init__(self, message: str, *, violations: list[str]):
        super().__init__(message)
        self.violations = list(violations)


@dataclass(frozen=True)
class MetricViewDDL:
    target: Tuple[str, str, str]
    yaml_text: str
    doc: Dict[str, Any]


def split_identifier(name: str) -> Tuple[str, ...]:
    """Split ``a.b.c`` or ```a`.`b`.`c``` into bare parts. Raises DDLRejected when malformed."""
    text = str(name or "").strip()
    parts = []
    pos = 0
    while pos < len(text):
        match = _PART_RE.match(text, pos)
        if not match:
            raise DDLRejected(f"Invalid identifier: {name!r}")
        raw = match.group(0)
        parts.append(raw[1:-1] if raw.startswith("`") else raw)
        pos = match.end()
        while pos < len(text) and text[pos].isspace():
            pos += 1
        if pos < len(text):
            if text[pos] != ".":
                raise DDLRejected(f"Invalid identifier: {name!r}")
            pos += 1
            while pos < len(text) and text[pos].isspace():
                pos += 1
    if not parts:
        raise DDLRejected(f"Invalid identifier: {name!r}")
    return tuple(parts)


def _norm(part: str) -> str:
    return str(part).strip().lower()


def quote_identifier(part: str) -> str:
    """Backtick-quote one identifier part (doubling any embedded backtick)."""
    return "`" + str(part).replace("`", "``") + "`"


def quote_fqn(name: str) -> str:
    """Backtick-quote a dotted identifier such as ``main.metric_views.sales_mv``."""
    return ".".join(quote_identifier(p) for p in split_identifier(name))


def parse_metric_view_ddl(ddl: str) -> MetricViewDDL:
    """Strict parse of a metric view CREATE statement; raises DDLRejected on any deviation."""
    text = str(ddl or "").strip()
    match = _METRIC_VIEW_HEAD.match(text)
    if not match:
        raise DDLRejected(
            "DDL must be a single CREATE OR REPLACE VIEW <catalog.schema.name> WITH METRICS "
            "LANGUAGE YAML AS $$ ... $$ statement"
        )
    if not text.endswith("$$") or len(text) < match.end() + 2:
        raise DDLRejected("DDL must end with the closing $$ and contain a YAML body")
    if len(text.encode("utf-8")) > MAX_DDL_BODY_BYTES:
        raise DDLRejected(f"The DDL is larger than {MAX_DDL_BODY_BYTES // 1024} KB")
    body = text[match.end() : -2]
    if "$$" in body:
        raise DDLRejected("The YAML body must not contain $$")
    parts = split_identifier(match.group("target"))
    if len(parts) != 3:
        raise DDLRejected("The metric view target must be catalog.schema.name")
    try:
        doc = yaml.load(body, Loader=_StrictLoader)
    except yaml.YAMLError as exc:
        raise DDLRejected(f"The YAML body does not parse: {str(exc)[:200]}") from exc
    except RecursionError as exc:
        raise DDLRejected("The YAML body is nested too deeply") from exc
    if not isinstance(doc, dict):
        raise DDLRejected("The YAML body must be a mapping")
    check_top_level_keys(doc)
    return MetricViewDDL(target=(parts[0], parts[1], parts[2]), yaml_text=body, doc=doc)


def check_top_level_keys(doc: dict) -> None:
    """Refuse parameters and any top-level key outside TOP_LEVEL_KEYS."""
    if "parameters" in doc:
        raise DDLRejected("parameters are not allowed in a metric view definition")
    unknown = sorted(str(key) for key in doc if key not in TOP_LEVEL_KEYS)
    if unknown:
        raise DDLRejected(f"Unknown top-level key(s) in the metric view YAML: {', '.join(unknown[:5])}")


def ddl_target(ddl: str) -> Optional[Tuple[str, ...]]:
    """Target identifier of any CREATE [MATERIALIZED] VIEW statement, or None."""
    match = _ANY_CREATE_TARGET.match(str(ddl or ""))
    if not match:
        return None
    return split_identifier(match.group("target"))


def check_target(ddl: str, *, mv_name: str, output_catalog: str, output_schema: str) -> None:
    """Require the DDL target to equal the registered mv_name and sit in the output schema."""
    target = ddl_target(ddl)
    if target is None or len(target) != 3:
        raise DDLRejected("DDL must create a three-part catalog.schema.name view")
    expected = split_identifier(mv_name)
    if len(expected) != 3:
        raise DDLRejected(f"Registered metric view name is not three-part: {mv_name!r}")
    if tuple(_norm(p) for p in target) != tuple(_norm(p) for p in expected):
        raise DDLRejected(f"DDL target {'.'.join(target)} does not match the registered view {mv_name}")
    if (_norm(expected[0]), _norm(expected[1])) != (_norm(output_catalog), _norm(output_schema)):
        raise DDLRejected(f"{mv_name} is outside the configured output schema {output_catalog}.{output_schema}")


# --- Source tables and expressions the app service principal will execute ----------------------
#
# Edited YAML and stored SQL decide which tables the SP reads and which expressions it compiles.
# These helpers make that surface explicit: plain sources and joins must be three-part names,
# expressions must be plain scalar SQL (no subqueries, table references or SELECT), and the SQL a
# view was mined from is parsed so every table it reads can be checked against the caller's token.

MAX_EXPRESSION_CHARS = 2000


def quote_string_literal(value) -> str:
    """Single-quoted SQL string literal. Backslashes are escaped as well as quotes."""
    text = str(value if value is not None else "")
    if "\x00" in text:
        raise DDLRejected("String literals must not contain NUL characters")
    return "'" + text.replace("\\", "\\\\").replace("'", "''") + "'"


def _forbidden_expression_nodes() -> tuple:
    from sqlglot import exp

    names = ("Query", "Subquery", "Table", "Exists", "Union", "Except", "Intersect")
    return tuple(getattr(exp, name) for name in names if hasattr(exp, name))


def check_expression(expr, *, label: str = "expression") -> None:
    """Allow only scalar SQL: no subqueries, table references, SELECT or statements."""
    from sqlglot import exp, parse_one

    text = str(expr if expr is not None else "").strip()
    if len(text) > MAX_EXPRESSION_CHARS:
        raise DDLRejected(f"{label} is longer than {MAX_EXPRESSION_CHARS} characters")
    try:
        tree = parse_one(text, read="databricks")
    except Exception as exc:  # anything unparseable is refused, not executed
        raise DDLRejected(f"{label} does not parse as a SQL expression") from exc
    if tree is None or isinstance(tree, (exp.Block, exp.Command)):
        raise DDLRejected(f"{label} must be a single SQL expression")
    forbidden = _forbidden_expression_nodes()
    if isinstance(tree, forbidden) or tree.find(*forbidden) is not None:
        raise DDLRejected(f"{label} must not contain subqueries, table references or SELECT")
    violations = function_violations(tree)
    if violations:
        raise DDLFunctionRejected(
            f"{label} calls a function that is not allowed in a metric view: {violations[0]}. "
            "Only Databricks built-in functions may be used (no UDFs).",
            violations=violations,
        )


def _plain_table(value, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DDLRejected(f"{label} must name a table as catalog.schema.table")
    parts = split_identifier(value)
    if len(parts) != 3:
        raise DDLRejected(f"{label} {value.strip()!r} must be a three-part catalog.schema.table name")
    return ".".join(parts)


def _text_field(value, label: str) -> str | None:
    """A YAML value that must be a string when present. Non-string values (numbers, lists, booleans)
    are refused rather than skipped, so no expression can hide behind a different YAML type."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise DDLRejected(f"{label} must be a string")
    return value


def is_simple_identifier(value) -> bool:
    """True for a plain name (letters, digits, underscores; not starting with a digit). Join aliases are
    emitted unquoted in the view's SQL, so only these names may reach it."""
    return isinstance(value, str) and _SIMPLE_IDENTIFIER_RE.match(value) is not None


def join_name(value, label: str = "join name") -> str:
    if not is_simple_identifier(value):
        raise DDLRejected(f"{label} must be a simple identifier (letters, digits and underscores)")
    return value


def _walk_join_sources(joins, out: list[str], exprs: list[tuple[str, str]], path: str = "joins") -> None:
    if joins is None:
        return
    if not isinstance(joins, list):
        raise DDLRejected("joins must be a list")
    for index, join in enumerate(joins):
        if not isinstance(join, dict):
            raise DDLRejected("each join must be a mapping")
        here = f"{path}[{index}]"
        _refuse_unknown_keys(join, JOIN_KEYS, here)
        join_name(join.get("name"), f"{here}.name")
        out.append(_plain_table(join.get("source"), f"{here}.source"))
        on = _text_field(join.get("on"), f"{here}.on")
        if on is not None:
            exprs.append((f"{here}.on", on))
        _check_using(join.get("using"), f"{here}.using")
        _check_rely(join.get("rely"), f"{here}.rely")
        _walk_join_sources(join.get("joins"), out, exprs, f"{here}.joins")


def _refuse_unknown_keys(mapping: dict, allowed: frozenset, label: str) -> None:
    unknown = sorted(str(key) for key in mapping if key not in allowed)
    if unknown:
        raise DDLRejected(f"{label} has unknown key(s): {', '.join(unknown[:5])}")


def _check_using(value, label: str) -> None:
    """``using`` names the join columns: a column name or a list of them, each a simple identifier."""
    if value is None:
        return
    names = [value] if isinstance(value, str) else value
    if not isinstance(names, list) or not names:
        raise DDLRejected(f"{label} must be a column name or a non-empty list of column names")
    for name in names:
        if not is_simple_identifier(name):
            raise DDLRejected(f"{label} entry {name!r} must be a simple identifier (letters, digits and underscores)")


def _check_rely(value, label: str) -> None:
    """``rely`` is a mapping whose only key is ``at_most_one_match`` (a boolean)."""
    if value is None:
        return
    if not isinstance(value, dict):
        raise DDLRejected(f"{label} must be a mapping")
    _refuse_unknown_keys(value, RELY_KEYS, label)
    if "at_most_one_match" in value and not isinstance(value["at_most_one_match"], bool):
        raise DDLRejected(f"{label}.at_most_one_match must be true or false")


def metric_view_doc_tables(doc: dict, *, planner_config: Optional[Dict[str, Any]] = None) -> list[str]:
    """Validate an edited metric view YAML and return every table it reads (source and joins).

    Raises DDLRejected for two-part or unqualified source or join tables, for SQL-query sources,
    for any unknown top-level key or duplicate item name, for any dimension, field, measure, window
    order, filter or join condition that is not a plain built-in expression, for a materialization
    block the planner cannot honor, and for references to fields that do not exist.
    """
    if not isinstance(doc, dict):
        raise DDLRejected("The YAML body must be a mapping")
    check_top_level_keys(doc)
    tables: list[str] = [_plain_table(doc.get("source"), "source")]
    exprs: list[tuple[str, str]] = []
    for key in ITEM_SECTIONS:
        items = doc.get(key) or []
        if not isinstance(items, list):
            raise DDLRejected(f"{key} must be a list")
        seen: set[str] = set()
        for index, item in enumerate(items):
            if not isinstance(item, dict):
                raise DDLRejected(f"{key}[{index}] must be a mapping")
            _refuse_unknown_keys(item, ITEM_KEYS, f"{key}[{index}]")
            name = item.get("name")
            if not isinstance(name, str) or not name.strip():
                raise DDLRejected(f"{key}[{index}] needs a name")
            if name in seen:
                raise DDLRejected(f"{key} defines {name!r} more than once")
            seen.add(name)
            expr = _text_field(item.get("expr"), f"{key}[{index}].expr")
            if expr is not None:
                exprs.append((f"{key}[{index}].expr", expr))
            for w_index, window in enumerate(_window_entries(item.get("window"), f"{key}[{index}].window")):
                order = _text_field(window.get("order"), f"{key}[{index}].window[{w_index}].order")
                if order is not None:
                    exprs.append((f"{key}[{index}].window[{w_index}].order", order))
    filter_text = _text_field(doc.get("filter"), "filter")
    if filter_text is not None:
        exprs.append(("filter", filter_text))
    _walk_join_sources(doc.get("joins"), tables, exprs)
    for label, text in exprs:
        check_expression(text, label=label)
    validate_materialization(doc, planner_config=planner_config)
    problems = reference_errors(doc)
    if problems:
        raise DDLRejected(problems[0])
    return list(dict.fromkeys(tables))


def _window_entries(window, label: str) -> list[dict]:
    if window is None:
        return []
    entries = window if isinstance(window, list) else [window]
    for entry in entries:
        if not isinstance(entry, dict):
            raise DDLRejected(f"{label} must be a mapping or a list of mappings")
        _refuse_unknown_keys(entry, WINDOW_KEYS, label)
    return entries


def _item_names(items) -> set[str]:
    return {str(item.get("name")) for item in items or [] if isinstance(item, dict) and item.get("name")}


def _names_available(doc: dict, section: str) -> set[str]:
    """Names a reference may use: the section itself plus ``fields`` (which both kinds may use)."""
    return _item_names(doc.get(section)) | _item_names(doc.get("fields"))


def _measure_references(expr: Optional[str]) -> list[str]:
    """Names passed to MEASURE() in an expression (the composed-measure reference form)."""
    from sqlglot import exp, parse_one

    try:
        tree = parse_one(str(expr or ""), read="databricks")
    except Exception:  # noqa: BLE001 - check_expression has already refused unparseable text
        return []
    refs: list[str] = []
    for node in tree.find_all(exp.Anonymous):
        if str(node.name or "").lower() == "measure":
            for arg in node.expressions:
                if getattr(arg, "name", ""):
                    refs.append(str(arg.name))
    return refs


def reference_errors(doc: dict) -> list[str]:
    """Problems with references between items: MEASURE() targets and window order dimensions.

    Removing a field that another field still uses is refused here, for owners and admins alike.
    Materialization grains are checked by validate_materialization against the same names.
    """
    measures = _names_available(doc, "measures")
    dimensions = _names_available(doc, "dimensions")
    problems: list[str] = []
    for section in ITEM_SECTIONS:
        for item in doc.get(section) or []:
            if not isinstance(item, dict):
                continue
            owner = str(item.get("name") or "?")
            for ref in _measure_references(item.get("expr")):
                if ref not in measures:
                    problems.append(
                        f"{owner} uses MEASURE({ref}), but no measure named {ref} is defined. "
                        "Restore it or remove the reference."
                    )
            for window in _window_entries(item.get("window"), f"{owner}.window"):
                order = window.get("order")
                if order is not None and str(order) not in dimensions:
                    problems.append(
                        f"{owner} orders its window by {order}, which is not a dimension in this metric view"
                    )
    return problems


def validate_materialization(doc: dict, *, planner_config: Optional[Dict[str, Any]] = None) -> None:
    """A materialization block must be one the planner could have produced, within the limits.

    The schedule must parse, refreshes per day are capped by ``max_refreshes_per_day``, the number of
    materialized views by ``max_materializations``, names must be simple identifiers and every
    referenced dimension or measure must exist in the document.
    """
    from .materialization_planner import expected_refreshes_per_day, parse_planner_config, valid_schedule

    block = doc.get("materialization")
    if block is None:
        return
    if not isinstance(block, dict):
        raise DDLRejected("materialization must be a mapping")
    unknown = sorted(str(key) for key in block if key not in MATERIALIZATION_KEYS)
    if unknown:
        raise DDLRejected(f"Unknown materialization key(s): {', '.join(unknown[:5])}")
    cfg = parse_planner_config(planner_config or {})
    schedule = block.get("schedule")
    if not isinstance(schedule, str) or not valid_schedule(schedule):
        raise DDLRejected(
            "materialization.schedule must be 'every N hours' (N from 1 to 24) or "
            "CRON '<quartz expression>' AT TIME ZONE 'UTC'"
        )
    refreshes = expected_refreshes_per_day(schedule)
    cap = int(cfg["max_refreshes_per_day"])
    if refreshes > cap:
        raise DDLRejected(
            f"materialization.schedule refreshes {refreshes} times a day; the limit is {cap} refreshes a day"
        )
    mode = block.get("mode", "relaxed")
    if mode not in MATERIALIZATION_MODES:
        raise DDLRejected(f"materialization.mode must be one of: {', '.join(sorted(MATERIALIZATION_MODES))}")
    views = block.get("materialized_views")
    if not isinstance(views, list) or not views:
        raise DDLRejected("materialization.materialized_views must be a non-empty list")
    if len(views) > int(cfg["max_materializations"]):
        raise DDLRejected(
            f"materialization has {len(views)} materialized views; the limit is {int(cfg['max_materializations'])}"
        )
    dimensions = _names_available(doc, "dimensions")
    measures = _names_available(doc, "measures")
    seen: set[str] = set()
    for index, view in enumerate(views):
        label = f"materialized_views[{index}]"
        if not isinstance(view, dict):
            raise DDLRejected(f"{label} must be a mapping")
        unknown_view = sorted(str(key) for key in view if key not in MATERIALIZED_VIEW_KEYS)
        if unknown_view:
            raise DDLRejected(f"{label} has unknown key(s): {', '.join(unknown_view[:5])}")
        name = view.get("name")
        if not isinstance(name, str) or not _SIMPLE_IDENTIFIER_RE.match(name):
            raise DDLRejected(f"{label}.name must be a simple identifier (letters, digits, underscores)")
        if name.lower() in seen:
            raise DDLRejected(f"materialized view name {name!r} is used more than once")
        seen.add(name.lower())
        if view.get("type") not in MATERIALIZED_VIEW_TYPES:
            raise DDLRejected(f"{label}.type must be one of: {', '.join(sorted(MATERIALIZED_VIEW_TYPES))}")
        for key, available in (("dimensions", dimensions), ("measures", measures)):
            refs = view.get(key) or []
            if not isinstance(refs, list):
                raise DDLRejected(f"{label}.{key} must be a list of names")
            for ref in refs:
                if not isinstance(ref, str) or ref not in available:
                    raise DDLRejected(f"{label}.{key} refers to {ref!r}, which is not defined in this metric view")
        cluster = view.get("cluster_by")
        if isinstance(cluster, dict):
            if set(cluster) - {"auto"} or not isinstance(cluster.get("auto", True), bool):
                raise DDLRejected(f"{label}.cluster_by must be {{auto: true|false}} or a list of field names")
        elif isinstance(cluster, list):
            for ref in cluster:
                if not isinstance(ref, str) or ref not in (dimensions | measures):
                    raise DDLRejected(f"{label}.cluster_by refers to {ref!r}, which is not defined")
        elif cluster is not None:
            raise DDLRejected(f"{label}.cluster_by must be {{auto: true|false}} or a list of field names")


# --- Owner edits versus admin edits ----------------------------------------------------------


def _stringify_keys(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _stringify_keys(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_stringify_keys(item) for item in value]
    return value


def _canonical(value: Any) -> str:
    return json.dumps(_stringify_keys(value), sort_keys=True, default=str)


def _items_by_name(items, section: str) -> dict:
    out: dict = {}
    for item in items or []:
        if not isinstance(item, dict) or not item.get("name"):
            raise DDLRejected(f"{section} entries must be mappings with a name")
        out[str(item["name"])] = item
    return out


def structural_edit_violations(stored: dict, edited: dict) -> list[str]:
    """Why an edit changes more than agent metadata. An empty list means metadata-only.

    Metadata is the top-level ``comment`` and ``display_name``, ``comment``, ``synonyms`` and
    ``format`` on fields and measures. Everything else must match the stored definition: source,
    joins (recursively), filter, materialization, version, window blocks, and every remaining
    field or measure name and expression. Removing a field or measure is not a violation here;
    ``reference_errors`` and ``validate_materialization`` refuse removals that break a reference.
    Additions and renames are violations because they add SQL.
    """
    reasons: list[str] = []
    skip = {"comment", *ITEM_SECTIONS}
    for key in sorted((set(stored) | set(edited)) - skip, key=str):
        if _canonical(stored.get(key)) != _canonical(edited.get(key)):
            reasons.append(f"{key} changed")
    for section in ITEM_SECTIONS:
        stored_items = _items_by_name(stored.get(section), section)
        edited_items = _items_by_name(edited.get(section), section)
        for name in edited_items:
            if name not in stored_items:
                reasons.append(f"{section} {name} added")
        for name, stored_item in stored_items.items():
            edited_item = edited_items.get(name)
            if edited_item is None:
                continue
            if _canonical(_structure(stored_item)) != _canonical(_structure(edited_item)):
                reasons.append(f"{section} {name} changed beyond its metadata")
    return reasons


def _structure(item: dict) -> dict:
    return {key: value for key, value in item.items() if key not in METADATA_KEYS}


class _NoAliasDumper(yaml.SafeDumper):
    """Re-rendered metric view YAML never carries anchors or aliases."""

    def ignore_aliases(self, data):  # PyYAML hook
        return True


def render_metric_view_yaml(doc: dict) -> str:
    """YAML text of a metric view document, in key order, without anchors."""
    return yaml.dump(doc, Dumper=_NoAliasDumper, sort_keys=False, allow_unicode=True, default_flow_style=False)


def render_metric_view_ddl(stored_ddl: str, doc: dict) -> str:
    """The stored statement's CREATE head (the target and the opening ``$$``) with the YAML of ``doc``."""
    text = str(stored_ddl or "")
    match = _METRIC_VIEW_HEAD.match(text)
    if not match:
        raise DDLRejected("DDL must be a single CREATE OR REPLACE VIEW <catalog.schema.name> statement")
    return f"{text[: match.end()]}\n{render_metric_view_yaml(doc)}$$"


def _pin_join_expressions(stored_joins, submitted_joins):
    """Submitted joins whose ``on`` is the stored ``on`` of the join with the same name (nested joins too)."""
    if not isinstance(submitted_joins, list):
        return submitted_joins
    stored_by_name = {
        str(join.get("name")): join for join in stored_joins or [] if isinstance(join, dict) and join.get("name")
    }
    out = []
    for join in submitted_joins:
        if isinstance(join, dict):
            join = dict(join)
            stored = stored_by_name.get(str(join.get("name")))
            if stored is not None:
                if "on" in stored:
                    join["on"] = copy.deepcopy(stored["on"])
                else:
                    join.pop("on", None)
                if "joins" in join or "joins" in stored:
                    join["joins"] = _pin_join_expressions(stored.get("joins"), join.get("joins"))
        out.append(join)
    return out


def _pin_expressions(stored: dict, submitted: dict) -> dict:
    """The submitted document with every expression taken from the stored one.

    Each field and measure keeps its stored ``expr`` (matched by name); each join keeps its stored
    ``on``; the top-level ``filter`` is the stored one. Whatever the submitted body says about SQL is
    dropped, so a masked ``?`` expression or a changed one has no effect. Names and metadata are untouched.
    """
    pinned = copy.deepcopy(submitted)
    for section in ITEM_SECTIONS:
        stored_items = {
            str(item.get("name")): item
            for item in stored.get(section) or []
            if isinstance(item, dict) and item.get("name")
        }
        for item in pinned.get(section) or []:
            if not isinstance(item, dict):
                continue
            stored_item = stored_items.get(str(item.get("name")))
            if stored_item is None:
                continue
            if "expr" in stored_item:
                item["expr"] = copy.deepcopy(stored_item["expr"])
            else:
                item.pop("expr", None)
    if "joins" in pinned:
        pinned["joins"] = _pin_join_expressions(stored.get("joins"), pinned["joins"])
    if "filter" in stored:
        pinned["filter"] = copy.deepcopy(stored["filter"])
    else:
        pinned.pop("filter", None)
    return pinned


def _merge_metadata(stored: dict, pinned: dict) -> dict:
    """The stored document with the submitted metadata applied, and fields absent from the submission removed."""
    merged = copy.deepcopy(stored)
    if "comment" in pinned:
        merged["comment"] = copy.deepcopy(pinned["comment"])
    else:
        merged.pop("comment", None)
    for section in ITEM_SECTIONS:
        if section not in merged:
            continue
        submitted_items = {
            str(item.get("name")): item
            for item in pinned.get(section) or []
            if isinstance(item, dict) and item.get("name")
        }
        kept = []
        for item in merged.get(section) or []:
            source = submitted_items.get(str(item.get("name")))
            if source is None:
                continue  # removed by the owner: refused later if anything still references it
            for key in METADATA_KEYS:
                if key in source:
                    item[key] = copy.deepcopy(source[key])
                else:
                    item.pop(key, None)
            kept.append(item)
        merged[section] = kept
    return merged


def owner_edit_document(stored: dict, submitted: dict) -> tuple[dict, list[str]]:
    """The document an owner's edit produces, built from the stored document, and why it is refused.

    Expressions in the submitted body are ignored (they are replaced by the stored ones). The result
    carries the submitted agent metadata and the removals of fields and measures, and nothing else. The
    reasons list is what ``structural_edit_violations`` still finds after the expressions are pinned: a new
    field, a changed source, join, window or any other structure. An empty list means the edit is allowed.
    """
    pinned = _pin_expressions(stored, submitted)
    return _merge_metadata(stored, pinned), structural_edit_violations(stored, pinned)


def resolve_table_name(name, *, default_catalog: str = "", default_schema: str = "") -> str:
    """Fully qualify a table name with the discovery defaults; raises when it cannot be resolved."""
    parts = split_identifier(str(name or ""))
    return ".".join(_resolve_parts(parts, default_catalog, default_schema))


def _resolve_parts(parts: tuple, default_catalog: str, default_schema: str) -> tuple:
    if len(parts) == 3:
        return tuple(parts)
    if len(parts) == 2 and default_catalog:
        return (default_catalog, parts[0], parts[1])
    if len(parts) == 1 and default_catalog and default_schema:
        return (default_catalog, default_schema, parts[0])
    raise DDLRejected(
        f"Table {'.'.join(parts)!r} is not fully qualified; set default_catalog and default_schema "
        "in Settings or rewrite the reference as catalog.schema.table"
    )


def _visible_cte_names(node) -> set[str]:
    """CTE names visible at ``node``: those defined by an enclosing WITH clause of the same statement.

    Scoped per statement and per WITH, so a CTE named like a real table in another statement or in a
    sibling subquery does not hide that table from the source checks.
    """
    from sqlglot import exp

    names: set[str] = set()
    current = node.parent
    while current is not None:
        # The WITH clause is found by node type: its arg key differs between sqlglot versions.
        for value in (getattr(current, "args", None) or {}).values():
            if isinstance(value, exp.With):
                names |= {str(cte.alias or "").lower() for cte in value.expressions if cte.alias}
        current = current.parent
    return names


def with_create_target(ddl: str, fqn: str) -> str:
    """The same metric view statement with its CREATE target replaced by ``fqn`` (quoted).

    Used when a generated name is taken and the view is renamed with a numeric suffix. The YAML body is
    untouched; only the target identifier changes. Raises DDLRejected when the DDL has no strict target.
    """
    text = str(ddl or "")
    match = _METRIC_VIEW_HEAD.match(text)
    if not match:
        raise DDLRejected("DDL must be a single CREATE OR REPLACE VIEW <catalog.schema.name> statement")
    return text[: match.start("target")] + quote_fqn(fqn) + text[match.end("target") :]


def tables_in_sql(sql, *, default_catalog: str = "", default_schema: str = "") -> list[str]:
    """Every base table a query reads, fully qualified. CTE names are not tables.

    Raises DDLRejected when the SQL does not parse or reads something that is not a named table
    (table functions, for example), so the caller can fail closed.
    """
    from sqlglot import exp, parse_one

    text = str(sql or "").strip()
    if not text:
        return []
    try:
        tree = parse_one(text, read="databricks")
    except Exception as exc:  # fail closed on SQL the app cannot read
        raise DDLRejected("a query does not parse, so the tables it reads cannot be checked") from exc
    if tree is None:
        return []
    out: list[str] = []
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            raise DDLRejected("a query reads a table reference that is not a named table")
        if (
            not table.args.get("db")
            and not table.args.get("catalog")
            and table.name.lower() in _visible_cte_names(table)
        ):
            continue
        parts = tuple(p for p in (table.catalog, table.db, table.name) if p)
        out.append(".".join(_resolve_parts(parts, default_catalog, default_schema)))
    return list(dict.fromkeys(out))
