"""Join cardinality guard: every join hop must be many-to-one from the source side.

A metric view joins each dimension table to the source with `source.<fk> = <alias>.<key>`. If the joined
key is not unique, the join silently takes the first matching row (or fans out), which gives wrong
numbers. Every hop, including nested snowflake hops, is therefore verified before DDL is emitted:

(a) a UC PRIMARY KEY or UNIQUE constraint whose columns are exactly the join key columns, or
(b) an exact probe on the SQL warehouse: no duplicate key tuple among non-null key rows
    (``SELECT 1 FROM t WHERE k IS NOT NULL ... GROUP BY k ... HAVING COUNT(*) > 1 LIMIT 1``).

A probe error or timeout means the hop is unverified. Results are cached per (table, key columns).

Each hop also has a direction (``hop_direction``), from uniqueness on both sides:

- many_to_one: the joined key is unique (the default metric view join).
- one_to_many: the joined key repeats, but the source-side key is unique. The joined table is a fact source
  that the engine aggregates on its own (``cardinality: one_to_many``, DBR 18.1+). Source rows are not repeated.
- many_to_many: neither side is unique. Refused.

An INNER hop also gets an orphan probe (``probe_inner_orphans``): source rows with no match are kept by the
LEFT OUTER join the view emits, so totals include them under NULL dimension values. That is a warning, not a refusal.

Modes (``join_cardinality_check`` config key): ``strict`` refuses non-unique and unverified hops,
``warn`` allows them and records warnings, ``off`` skips the check.

The functions take the constraint lookup and the probe as arguments, so they are unit-testable with
mocks and the warehouse integration reuses the same code.
"""

from __future__ import annotations

import inspect
import logging
import os
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from src.ddl_guard import quote_identifier, quote_string_literal, split_identifier
from src.discovery_filters import with_probe_marker

logger = logging.getLogger(__name__)

MODE_STRICT = "strict"
MODE_WARN = "warn"
MODE_OFF = "off"
MODES = (MODE_STRICT, MODE_WARN, MODE_OFF)

CODE_NOT_MANY_TO_ONE = "JOIN_NOT_MANY_TO_ONE"
CODE_UNVERIFIED = "JOIN_CARDINALITY_UNVERIFIED"
CODE_INNER_JOIN = "INNER_JOIN_SEMANTICS"

MANY_TO_ONE = "many_to_one"
ONE_TO_MANY = "one_to_many"
MANY_TO_MANY = "many_to_many"

_TERM = re.compile(r"^\s*(\w+)\.(\w+)\s*=\s*(\w+)\.(\w+)\s*$")

# The duplicate probe scans the joined table (or view) when no PRIMARY KEY or UNIQUE constraint proves the key. A probe
# that runs longer is cancelled and the hop is unverified, so a large table without constraints cannot hold the
# warehouse for the full statement cap.
PROBE_TIMEOUT_SEC = float(os.environ.get("AUMV_JOIN_PROBE_TIMEOUT_SECONDS") or 60)
_PK_HINT = "declare a PRIMARY KEY or UNIQUE constraint on the key to skip the probe"


def normalize_cardinality_mode(raw: Optional[str]) -> str:
    """strict | warn | off; blank defaults to strict; an unknown value is strict with a warning."""
    text = (raw or "").strip().lower()
    if not text:
        return MODE_STRICT
    if text in MODES:
        return text
    logger.warning("invalid join_cardinality_check %r; using strict", raw)
    return MODE_STRICT


def _hop_terms(join: Dict[str, Any]) -> Optional[Tuple[str, Tuple[str, ...], str, Optional[str], Tuple[str, ...]]]:
    """(joined table, joined key columns, ON text, parent alias, parent key columns) for one hop.

    The parent alias is the single alias on the other side of the ON terms (None when the terms disagree).
    """
    alias = str(join.get("name") or "")
    table = str(join.get("source") or "")
    on = str(join.get("on") or "")
    if not alias or not table or not on:
        return None
    cols: List[str] = []
    parent_cols: List[str] = []
    parents: Set[str] = set()
    for term in re.split(r"\s+AND\s+", on):
        m = _TERM.match(term)
        if not m:
            return None
        lq, lc, rq, rc = m.groups()
        if rq == alias and lq != alias:
            cols.append(rc)
            parent_cols.append(lc)
            parents.add(lq)
        elif lq == alias and rq != alias:
            cols.append(lc)
            parent_cols.append(rc)
            parents.add(rq)
        else:
            return None
    if not cols:
        return None
    parent = next(iter(parents)) if len(parents) == 1 else None
    return table, tuple(cols), on, parent, tuple(parent_cols)


def _key_text(cols: Sequence[str]) -> str:
    return cols[0] if len(cols) == 1 else "(" + ", ".join(cols) + ")"


def key_is_unique(
    table: str,
    cols: Sequence[str],
    *,
    constraints_fn: Callable[[str], Iterable[frozenset]],
    probe_fn: Callable[[str, Sequence[str]], Optional[bool]],
    cache: Dict[Tuple[str, Tuple[str, ...]], Optional[bool]],
) -> Tuple[Optional[bool], str]:
    """(unique?, evidence) for a key tuple; unique is None when unverified."""
    key = (table.lower(), tuple(sorted(c.lower() for c in cols)))
    if key in cache:
        return cache[key], "cache"
    wanted = frozenset(c.lower() for c in cols)
    try:
        constraints = [frozenset(c.lower() for c in cset) for cset in (constraints_fn(table) or [])]
    except Exception as exc:  # noqa: BLE001 - a constraint lookup failure is not evidence either way
        logger.warning("constraint lookup failed for %s: %s", table, exc)
        constraints = []
    if wanted in constraints:
        cache[key] = True
        return True, "constraint"
    try:
        has_duplicates = probe_fn(table, list(cols))
    except TimeoutError as exc:
        logger.warning("cardinality probe timed out for %s(%s): %s", table, ", ".join(cols), exc)
        cache[key] = None
        return None, "timeout"
    except Exception as exc:  # noqa: BLE001 - a failed probe is unknown cardinality, handled by the check mode
        logger.warning("cardinality probe failed for %s(%s): %s", table, ", ".join(cols), exc)
        has_duplicates = None
    if has_duplicates is None:
        cache[key] = None
        return None, "unverified"
    unique = not bool(has_duplicates)
    cache[key] = unique
    return unique, "probe"


def hop_direction(
    join: Dict[str, Any],
    *,
    parent_table: Optional[str],
    constraints_fn: Callable[[str], Iterable[frozenset]],
    probe_fn: Callable[[str, Sequence[str]], Optional[bool]],
    cache: Dict[Tuple[str, Tuple[str, ...]], Optional[bool]],
) -> Tuple[Optional[str], str]:
    """(direction, evidence) of one hop from key uniqueness on both sides.

    many_to_one when the joined key is unique; one_to_many when it repeats but the parent-side key is unique;
    many_to_many when neither is. The direction is None when a needed uniqueness check could not be verified,
    or when the ON clause is not a simple equality. ``parent_table`` is None when the parent alias is unknown
    (no source table given), which makes a repeated joined key many_to_many.
    """
    terms = _hop_terms(join)
    if terms is None:
        return None, "unparsed join condition"
    table, cols, _on, _parent, parent_cols = terms
    unique, evidence = key_is_unique(
        table,
        cols,
        constraints_fn=constraints_fn,
        probe_fn=probe_fn,
        cache=cache,
    )
    if unique is None:
        return None, evidence
    if unique:
        return MANY_TO_ONE, evidence
    if parent_table is None or not parent_cols:
        return MANY_TO_MANY, evidence
    parent_unique, parent_evidence = key_is_unique(
        parent_table,
        parent_cols,
        constraints_fn=constraints_fn,
        probe_fn=probe_fn,
        cache=cache,
    )
    if parent_unique is None:
        return None, parent_evidence
    return (ONE_TO_MANY if parent_unique else MANY_TO_MANY), f"{evidence}; parent {parent_evidence}"


def classify_joins(
    joins: Sequence[Dict[str, Any]],
    *,
    constraints_fn: Callable[[str], Iterable[frozenset]],
    probe_fn: Callable[[str, Sequence[str]], Optional[bool]],
    cache: Optional[Dict[Tuple[str, Tuple[str, ...]], Optional[bool]]] = None,
    primary_source: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """One record per join hop (nested hops included): name, table, direction, evidence and the problem, if any.

    ``problem`` is set for many_to_many and unverified hops. ``primary_source`` names the table behind the
    ``source`` alias, which gives the parent-side key for one_to_many detection.
    """
    cache = {} if cache is None else cache
    alias_tables: Dict[str, str] = {"source": primary_source} if primary_source else {}
    for join in joins:
        alias = str(join.get("name") or "")
        if alias and join.get("source"):
            alias_tables.setdefault(alias, str(join.get("source")))
    records: List[Dict[str, Any]] = []
    for join in joins:
        name = str(join.get("name") or join.get("source") or "?")
        terms = _hop_terms(join)
        parent_table = alias_tables.get(terms[3] or "") if terms else None
        direction, evidence = hop_direction(
            join,
            parent_table=parent_table,
            constraints_fn=constraints_fn,
            probe_fn=probe_fn,
            cache=cache,
        )
        record: Dict[str, Any] = {
            "join": name,
            "table": str(join.get("source") or ""),
            "direction": direction,
            "evidence": evidence,
            "problem": None,
        }
        if terms is None:
            record["problem"] = {
                "code": CODE_UNVERIFIED,
                "join": name,
                "table": str(join.get("source") or ""),
                "columns": [],
                "detail": f"join {name} ON {join.get('on')}: join condition is not a simple equality on the joined "
                f"table, so its cardinality cannot be verified",
            }
        elif direction is None:
            record["problem"] = {
                "code": CODE_UNVERIFIED,
                "join": name,
                "table": terms[0],
                "columns": list(terms[1]),
                "evidence": evidence,
                "detail": f"join {name} ON {terms[2]}: uniqueness of "
                f"{terms[0].rsplit('.', 1)[-1]}.{_key_text(terms[1])} could not be verified"
                + (f" (the probe timed out after {PROBE_TIMEOUT_SEC:g} s)" if "timeout" in str(evidence) else "")
                + f"; {_PK_HINT}",
            }
        elif direction == MANY_TO_MANY:
            short = terms[0].rsplit(".", 1)[-1]
            detail = f"join {name} ON {terms[2]}: {short}.{_key_text(terms[1])} is not unique"
            if parent_table is not None:
                detail += ", and neither side of the join is unique (many-to-many)"
            record["problem"] = {
                "code": CODE_NOT_MANY_TO_ONE,
                "join": name,
                "table": terms[0],
                "columns": list(terms[1]),
                "evidence": evidence,
                "detail": detail,
            }
        records.append(record)
    return records


def evaluate_join_cardinality(
    joins: Sequence[Dict[str, Any]],
    *,
    constraints_fn: Callable[[str], Iterable[frozenset]],
    probe_fn: Callable[[str, Sequence[str]], Optional[bool]],
    mode: str,
    cache: Optional[Dict[Tuple[str, Tuple[str, ...]], Optional[bool]]] = None,
    primary_source: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Problems found across all hops (flat list, so nested snowflake hops are included).

    one_to_many hops are not problems: the grain rules (src/measure_grain.py) decide what they may serve.
    """
    mode = normalize_cardinality_mode(mode)
    if mode == MODE_OFF or not joins:
        return []
    records = classify_joins(
        joins,
        constraints_fn=constraints_fn,
        probe_fn=probe_fn,
        cache=cache,
        primary_source=primary_source,
    )
    return [record["problem"] for record in records if record["problem"] is not None]


# ---- warehouse-backed evidence (executor.execute_fetchall(sql) -> rows) -------------------------------


def _split_table(table: str) -> Tuple[str, str, str]:
    """Validated catalog.schema.table parts (bare names; quoting happens at SQL build time)."""
    parts = split_identifier(table)
    if len(parts) != 3:
        raise ValueError(f"expected catalog.schema.table, got {table!r}")
    return parts[0], parts[1], parts[2]


def _column(name: str) -> str:
    """One validated column name, quoted for SQL."""
    parts = split_identifier(name)
    if len(parts) != 1:
        raise ValueError(f"expected a column name, got {name!r}")
    return quote_identifier(parts[0])


def fetch_unique_constraints(execute_fetchall: Callable[[str], List[List[Any]]], table: str) -> List[frozenset]:
    """Column sets of the table's PRIMARY KEY and UNIQUE constraints (UC information_schema)."""
    cat, sch, name = _split_table(table)
    sql = (
        f"SELECT tc.constraint_name, kcu.column_name "
        f"FROM {quote_identifier(cat)}.information_schema.table_constraints tc "
        f"JOIN {quote_identifier(cat)}.information_schema.key_column_usage kcu "
        f"ON tc.constraint_catalog = kcu.constraint_catalog "
        f"AND tc.constraint_schema = kcu.constraint_schema "
        f"AND tc.constraint_name = kcu.constraint_name "
        f"WHERE tc.table_catalog = {quote_string_literal(cat)} "
        f"AND tc.table_schema = {quote_string_literal(sch)} "
        f"AND tc.table_name = {quote_string_literal(name)} "
        f"AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')"
    )
    rows = execute_fetchall(with_probe_marker(sql))
    grouped: Dict[str, set] = {}
    for constraint_name, column_name in rows:
        grouped.setdefault(str(constraint_name), set()).add(str(column_name))
    return [frozenset(cols) for cols in grouped.values()]


def _accepts_on_poll(fn: Callable[..., Any]) -> bool:
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(p.name == "on_poll" or p.kind is inspect.Parameter.VAR_KEYWORD for p in params)


def timed_fetchall(executor: Any, timeout_sec: Optional[float] = None) -> Callable[[str], List[List[Any]]]:
    """``execute_fetchall`` for the uniqueness checks: a statement running past the timeout is cancelled and raises
    TimeoutError (the hop is then unverified). Executors without ``on_poll`` support run without the timeout."""
    limit = PROBE_TIMEOUT_SEC if timeout_sec is None else float(timeout_sec)

    def run(sql: str) -> List[List[Any]]:
        def on_poll(statement_id: Any, state: Any, elapsed: float) -> None:
            if elapsed > limit:
                cancel = getattr(executor, "_cancel", None)
                if statement_id and cancel is not None:
                    cancel(statement_id)
                raise TimeoutError(f"uniqueness probe passed {limit:g} seconds")

        execute = getattr(executor, "execute", None)
        if execute is None or not _accepts_on_poll(execute):
            return executor.execute_fetchall(sql)
        result = execute(sql, on_poll=on_poll)
        return (result or {}).get("result", {}).get("data_array", []) or []

    return run


def probe_has_duplicates(
    execute_fetchall: Callable[[str], List[List[Any]]],
    table: str,
    cols: Sequence[str],
) -> bool:
    """True when some non-null key tuple occurs more than once. Errors propagate (caller: unverified)."""
    cat, sch, name = _split_table(table)
    quoted = [_column(c) for c in cols]
    not_null = " AND ".join(f"{c} IS NOT NULL" for c in quoted)
    sql = (
        f"SELECT 1 FROM {quote_identifier(cat)}.{quote_identifier(sch)}.{quote_identifier(name)} WHERE {not_null} "
        f"GROUP BY {', '.join(quoted)} HAVING COUNT(*) > 1 LIMIT 1"
    )
    rows = execute_fetchall(with_probe_marker(sql))
    return bool(rows)


def check_joins_against_warehouse(
    joins: Sequence[Dict[str, Any]],
    execute_fetchall: Callable[[str], List[List[Any]]],
    *,
    mode: str,
    cache: Optional[Dict[Tuple[str, Tuple[str, ...]], Optional[bool]]] = None,
    primary_source: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Convenience wrapper: constraints first, then the warehouse probe."""
    return evaluate_join_cardinality(
        joins,
        constraints_fn=lambda table: fetch_unique_constraints(execute_fetchall, table),
        probe_fn=lambda table, cols: probe_has_duplicates(execute_fetchall, table, cols),
        mode=mode,
        cache=cache,
        primary_source=primary_source,
    )


def classify_joins_against_warehouse(
    joins: Sequence[Dict[str, Any]],
    execute_fetchall: Callable[[str], List[List[Any]]],
    *,
    primary_source: Optional[str],
    cache: Optional[Dict[Tuple[str, Tuple[str, ...]], Optional[bool]]] = None,
) -> List[Dict[str, Any]]:
    """classify_joins with the warehouse as evidence source (same cache as the cardinality guard)."""
    return classify_joins(
        joins,
        constraints_fn=lambda table: fetch_unique_constraints(execute_fetchall, table),
        probe_fn=lambda table, cols: probe_has_duplicates(execute_fetchall, table, cols),
        cache=cache,
        primary_source=primary_source,
    )


def probe_inner_orphans(
    execute_fetchall: Callable[[str], List[List[Any]]],
    source_table: str,
    join: Dict[str, Any],
) -> Optional[bool]:
    """True when some source row has no match in an INNER hop, None when the hop is not a top-level hop.

    Only hops whose ON clause names ``source`` on the parent side are probed (nested hops return None).
    A NULL key counts as no match, which is what the LEFT OUTER join in the view keeps.
    """
    terms = _hop_terms(join)
    if terms is None or terms[3] != "source":
        return None
    table, cols, _on, _parent, parent_cols = terms
    src = _split_table(source_table)
    joined = _split_table(table)
    on_sql = " AND ".join(f"s.{_column(pc)} = j.{_column(c)}" for pc, c in zip(parent_cols, cols))
    sql = (
        f"SELECT 1 FROM {quote_identifier(src[0])}.{quote_identifier(src[1])}.{quote_identifier(src[2])} s "
        f"LEFT ANTI JOIN {quote_identifier(joined[0])}.{quote_identifier(joined[1])}.{quote_identifier(joined[2])} j "
        f"ON {on_sql} LIMIT 1"
    )
    rows = execute_fetchall(with_probe_marker(sql))
    return bool(rows)
