"""Equivalence check: does a metric view reproduce an example query's result?

For each example query the rewriter produces a MEASURE() query on the metric view. This
module runs both and compares the results:

  - The original is pinned to Delta versions with AST edits (``VERSION AS OF``), not regex
    text edits. Versions are snapshotted before and after the run. If a source moved, the
    run is retried once; if it moves again the outcome is INCONCLUSIVE_DATA_CHANGED.
  - Results are capped at ROW_LIMIT rows. A truncated result is NOT_COMPARABLE_TOO_LARGE,
    never a pass. Two empty results prove nothing (INCONCLUSIVE_EMPTY), and a response with no
    result schema is an ERROR, never a match.
  - Comparison is order-insensitive and positional within a row. Numeric columns (by the
    result's type_name) use a relative tolerance; other values are compared exactly except
    for trailing spaces (CHAR padding is lost in metric view STRING fields); NULL equals NULL.
  - Metric view joins are LEFT OUTER. An original with INNER joins can legitimately differ,
    so a mismatch on such a query carries a hint about join semantics.

``probe_materialization`` reads the view's latest refresh and, once the refresh succeeded,
EXPLAINs the rewritten query to see which materialization served it.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Collection, Dict, List, Mapping, Optional, Sequence, Tuple, cast

from sqlglot import exp, parse_one

from .consumption_profile import as_utc
from .ddl_guard import quote_fqn
from .discovery_filters import with_probe_marker
from .failure_reasons import PARSE_FAILED, PERMISSION_DENIED, QUERY_FAILED, failure_reason
from .mv_query_rewriter import TOP_N_NOTE, strip_order_and_limit

logger = logging.getLogger(__name__)

MATCH = "MATCH"
MISMATCH = "MISMATCH"
NOT_COMPARABLE_TOO_LARGE = "NOT_COMPARABLE_TOO_LARGE"
INCONCLUSIVE_DATA_CHANGED = "INCONCLUSIVE_DATA_CHANGED"
INCONCLUSIVE_EMPTY = "INCONCLUSIVE_EMPTY"
INCONCLUSIVE = "INCONCLUSIVE"
STALE_MATERIALIZATION = "STALE_MATERIALIZATION"
ERROR = "ERROR"
ONE_TO_MANY = "one_to_many"

ROW_LIMIT = 10000
TOLERANCE = 1e-6
SAMPLE_ROWS = 10
FULL_COMPARE_TIMEOUT_SEC = 600
_INNER_JOIN_HINT = (
    "The original query uses INNER joins. Metric view joins are LEFT OUTER, so rows whose join "
    "key has no match are kept by the metric view and can change the result."
)
_DIALECT = "databricks"
_NUMERIC_TYPES = frozenset({"BYTE", "SHORT", "INT", "INTEGER", "LONG", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL"})
_MARKER_RE = re.compile(r"__materialization_mat_([A-Za-z0-9_]+?)___metric_view_mat_", re.IGNORECASE)


def _fqn(table: exp.Table) -> str:
    return ".".join(part for part in (table.catalog, table.db, table.name) if part)


def source_tables(ast: exp.Expr) -> List[str]:
    """Physical table FQNs read by a query (CTE names excluded), in first-seen order."""
    ctes = {cte.alias_or_name.lower() for cte in ast.find_all(exp.CTE)}
    out: List[str] = []
    for table in ast.find_all(exp.Table):
        name = _fqn(table)
        if not name or (not table.db and name.lower() in ctes):
            continue
        if name not in out:
            out.append(name)
    return out


def pin_versions(sql: str, versions: Mapping[str, int]) -> str:
    """SQL with ``VERSION AS OF`` set on every table in *versions*; AST based, no text patching."""
    ast = parse_one(sql, read=_DIALECT)
    for table in list(ast.find_all(exp.Table)):
        name = _fqn(table)
        if name in versions and table.args.get("version") is None:
            table.set(
                "version", exp.Version(this="VERSION", kind="AS OF", expression=exp.Literal.number(int(versions[name])))
            )
    return ast.sql(dialect=_DIALECT)


def has_inner_join(ast: exp.Expr) -> bool:
    """True when the query has a plain or INNER join (metric view joins are LEFT OUTER)."""
    for join in ast.find_all(exp.Join):
        if join.args.get("side") or str(join.args.get("kind") or "").upper() not in ("", "INNER"):
            continue
        return True
    return False


def snapshot_source_versions(executor: Any, tables: Sequence[str]) -> Dict[str, int]:
    """Latest Delta version per table; tables whose version cannot be read are left out."""
    versions: Dict[str, int] = {}
    for table in tables:
        try:
            versions[table] = int(executor.get_table_version(table))
        except Exception as exc:  # a missing version makes the run inconclusive later
            from src.sql_executor import is_permission_error

            if is_permission_error(exc):
                raise  # a privilege refusal is a clear ERROR reason, not an inconclusive run
            # A view has no Delta history: expected, and handled by watching the tables behind it.
            logger.info("No Delta version for %s: %s", table, str(exc)[:200])
    return versions


def _expand_unversioned(executor: Any, missing: Sequence[str]) -> Tuple[Dict[str, int], Dict[str, str], List[str]]:
    """Change markers for the sources that have no Delta version, and the sources left without one.

    A materialized view has no Delta history; its refresh time (``last_refreshed_at``) is watched instead. A view is
    expanded to the tables behind it, whose versions (or refresh times) are watched: no change during the pair means
    both queries read the same data. A source with no marker at all (definition unreadable, table-valued function,
    foreign table) stays unversioned, and its pair is run twice and must return identical results.
    Returns (versions, refresh times, unversioned sources).
    """
    from src.view_resolution import refresh_token, resolve_view_leaves

    versions: Dict[str, int] = {}
    tokens: Dict[str, str] = {}
    unversioned: List[str] = []
    if not missing:
        return versions, tokens, unversioned
    to_expand = []
    for table in missing:
        token = refresh_token(executor, table)
        if token:
            tokens[str(table)] = token
        else:
            to_expand.append(table)
    resolved = resolve_view_leaves(executor, to_expand) if to_expand else {"leaves": {}}
    for table in to_expand:
        key = str(table).replace("`", "").strip().lower()
        leaves = resolved["leaves"].get(key)
        if not leaves or leaves == [key]:
            unversioned.append(table)
            continue
        leaf_versions: Dict[str, int] = {}
        leaf_tokens: Dict[str, str] = {}
        for leaf in leaves:
            try:
                leaf_versions[leaf] = int(executor.get_table_version(leaf))
                continue
            except Exception as exc:  # noqa: BLE001 - a table behind a view may be a materialized view
                logger.info("No Delta version for %s behind %s: %s", leaf, table, type(exc).__name__)
            token = refresh_token(executor, leaf)
            if not token:
                break
            leaf_tokens[leaf] = token
        if len(leaf_versions) + len(leaf_tokens) < len(leaves):
            unversioned.append(table)
        else:
            versions.update(leaf_versions)
            tokens.update(leaf_tokens)
    return versions, tokens, unversioned


def _refresh_tokens(executor: Any, tables: Sequence[str]) -> Dict[str, Optional[str]]:
    from src.view_resolution import refresh_token

    return {t: refresh_token(executor, t) for t in tables}


def _comparable(value: Any) -> Any:
    """Order-insensitive form of a run payload, for the twice-run check of unversioned sources."""
    if isinstance(value, Mapping) and "rows" in value:
        return (tuple(value.get("columns") or []), sorted(repr(r) for r in value.get("rows") or []))
    if isinstance(value, Mapping):
        return {k: _comparable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return sorted(repr(_comparable(v)) for v in value)
    return value


def _result_frame(result: Mapping[str, Any]) -> Dict[str, Any]:
    result = result or {}
    columns = (result.get("manifest", {}).get("schema", {}) or {}).get("columns", []) or []
    rows = result.get("result", {}).get("data_array", []) or []
    truncated = bool(result.get("manifest", {}).get("truncated")) or bool(result.get("result", {}).get("truncated"))
    return {
        "columns": [c.get("name") for c in columns],
        "types": [str((c.get("type_name") or c.get("type_text") or "")).upper() for c in columns],
        "rows": rows,
        "truncated": truncated,
    }


def _is_numeric_pair(bt: str, mt: str) -> bool:
    return bt in _NUMERIC_TYPES or mt in _NUMERIC_TYPES


def _cells_equal(a: Any, b: Any, numeric: bool, tolerance: float) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if numeric:
        try:
            fa, fb = float(a), float(b)
        except (TypeError, ValueError):
            return str(a) == str(b)
        if fa == fb:
            return True
        return abs(fa - fb) <= tolerance * max(abs(fa), abs(fb))
    # Metric view string fields are always STRING, so CHAR(n) space padding from the source
    # is lost; trailing spaces are not a semantic difference.
    return str(a).rstrip(" ") == str(b).rstrip(" ")


def _sort_key(row: Sequence[Any], numeric: Optional[Sequence[bool]] = None) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    """Exact non-numeric cells first, then numeric cells rounded to 6 significant digits.

    Grouped results are unique on their non-numeric (dimension) cells, so rows pair on exact
    values; rounding only orders rows whose non-numeric cells are equal.
    """
    exact: List[str] = []
    rounded: List[str] = []
    for idx, cell in enumerate(row):
        is_numeric = numeric[idx] if numeric is not None and idx < len(numeric) else None
        if cell is None:
            (rounded if is_numeric else exact).append("\x00")
            continue
        if is_numeric is False:
            exact.append(str(cell).rstrip(" "))
            continue
        try:
            rounded.append(f"{float(cell):.6g}")
        except (TypeError, ValueError):
            exact.append(str(cell).rstrip(" "))
    return tuple(exact), tuple(rounded)


def compare_result_sets(
    baseline: Mapping[str, Any],
    candidate: Mapping[str, Any],
    tolerance: float = TOLERANCE,
) -> Dict[str, Any]:
    """Order-insensitive, type-aware comparison of two result frames (see module docstring)."""
    b_cols, m_cols = list(baseline.get("columns") or []), list(candidate.get("columns") or [])
    if len(b_cols) != len(m_cols):
        return {"match": False, "reason": f"column count differs: {len(b_cols)} vs {len(m_cols)}", "sample_diff": []}
    b_rows, m_rows = list(baseline.get("rows") or []), list(candidate.get("rows") or [])
    if len(b_rows) != len(m_rows):
        return {
            "match": False,
            "reason": f"row count differs: {len(b_rows)} vs {len(m_rows)}",
            "sample_diff": _sample(b_rows, m_rows, b_cols),
        }
    b_types = list(baseline.get("types") or [""] * len(b_cols))
    m_types = list(candidate.get("types") or [""] * len(m_cols))
    numeric = [
        _is_numeric_pair(b_types[i] if i < len(b_types) else "", m_types[i] if i < len(m_types) else "")
        for i in range(len(b_cols))
    ]

    b_sorted = sorted(b_rows, key=lambda r: _sort_key(r, numeric))
    m_sorted = sorted(m_rows, key=lambda r: _sort_key(r, numeric))
    bad: List[Tuple[int, int]] = []
    for r_idx, (brow, mrow) in enumerate(zip(b_sorted, m_sorted)):
        for c_idx in range(len(b_cols)):
            bv = brow[c_idx] if c_idx < len(brow) else None
            mv = mrow[c_idx] if c_idx < len(mrow) else None
            if not _cells_equal(bv, mv, numeric[c_idx], tolerance):
                bad.append((r_idx, c_idx))
                break
    if not bad:
        return {"match": True, "reason": None, "sample_diff": []}
    r_idx, c_idx = bad[0]
    return {
        "match": False,
        "reason": (f"values differ in {len(bad)} row(s); first at sorted row {r_idx + 1}, column {b_cols[c_idx]}"),
        "sample_diff": [
            {
                "row": r + 1,
                "column": b_cols[c],
                "baseline": b_sorted[r][c] if c < len(b_sorted[r]) else None,
                "mv": m_sorted[r][c] if c < len(m_sorted[r]) else None,
            }
            for r, c in bad[:SAMPLE_ROWS]
        ],
    }


def _sample(b_rows: List[Any], m_rows: List[Any], columns: List[Any]) -> List[Dict[str, Any]]:
    b_keys = {_sort_key(r) for r in b_rows}
    m_keys = {_sort_key(r) for r in m_rows}
    out: List[Dict[str, Any]] = []
    for row in b_rows:
        if _sort_key(row) not in m_keys and len(out) < SAMPLE_ROWS:
            out.append({"source": "baseline_only", "row": dict(zip(columns, row))})
    for row in m_rows:
        if _sort_key(row) not in b_keys and len(out) < SAMPLE_ROWS:
            out.append({"source": "mv_only", "row": dict(zip(columns, row))})
    return out


def _permission_reason(tables, detail: Any = None) -> str:
    """Generic permission reason with the source tables the view needs; the warehouse text stays in the log."""
    listed = ", ".join(str(t) for t in tables) or "the source tables"
    return failure_reason(
        f"{PERMISSION_DENIED}: you need SELECT on {listed} and CAN_USE on the SQL warehouse to validate this view",
        detail,
        context="validation permission",
    )


def run_equivalence(
    executor: Any,
    original_sql: str,
    rewritten_sql: str,
    *,
    row_limit: int = ROW_LIMIT,
    tolerance: float = TOLERANCE,
) -> Dict[str, Any]:
    """Run both queries and classify the outcome. Never raises; a permission refusal gets a plain reason."""
    from src.sql_executor import is_permission_error

    try:
        return _run_equivalence(executor, original_sql, rewritten_sql, row_limit=row_limit, tolerance=tolerance)
    except Exception as exc:  # noqa: BLE001 - every failure is an outcome, not an exception
        if is_permission_error(exc):
            try:
                tables = source_tables(parse_one(original_sql, read=_DIALECT))
            except Exception:  # noqa: BLE001
                tables = []
            return _outcome(ERROR, _permission_reason(tables, exc))
        return _outcome(ERROR, failure_reason(QUERY_FAILED, exc, context="validation"))


def _run_equivalence(
    executor: Any,
    original_sql: str,
    rewritten_sql: str,
    *,
    row_limit: int = ROW_LIMIT,
    tolerance: float = TOLERANCE,
) -> Dict[str, Any]:
    """Run both queries and classify the outcome. Never raises for query failures."""
    try:
        original_ast = parse_one(original_sql, read=_DIALECT)
    except Exception as exc:  # noqa: BLE001
        return _outcome(ERROR, failure_reason(PARSE_FAILED, exc, context="validation original SQL"))
    # Both sides are compared as full result sets, so ORDER BY, LIMIT and OFFSET go on both (a top-N snippet keeps
    # them for the reader; the rows it returns agree with the full set except for ties at the cut-off).
    top_n = _has_top_n(original_sql) or _has_top_n(rewritten_sql)
    try:
        rewritten_sql = strip_order_and_limit(rewritten_sql)
    except Exception as exc:  # noqa: BLE001
        return _outcome(ERROR, failure_reason(PARSE_FAILED, exc, context="validation rewritten SQL"))
    if isinstance(original_ast, exp.With):
        body = original_ast.this
    else:
        body = original_ast
    if isinstance(body, exp.Query):
        for key in ("order", "limit", "offset"):
            body.set(key, None)
    base_sql = original_ast.sql(dialect=_DIALECT)
    tables = source_tables(original_ast)
    inner_join = has_inner_join(original_ast)

    failure, pair = cast(
        Tuple[Any, Dict[str, Any]], run_pinned_pair(executor, base_sql, tables, rewritten_sql, row_limit=row_limit)
    )
    if failure is not None:
        return failure
    versions_used = pair["source_versions"]
    base_frame = pair["base"]
    mv_frame = pair["mv"]
    if not base_frame["columns"] or not mv_frame["columns"]:
        return _outcome(
            ERROR,
            "a query returned no result schema; nothing was compared",
            source_versions=versions_used,
        )
    if (
        base_frame["truncated"]
        or mv_frame["truncated"]
        or len(base_frame["rows"]) >= row_limit
        or len(mv_frame["rows"]) >= row_limit
    ):
        return _outcome(
            NOT_COMPARABLE_TOO_LARGE,
            f"result reached the {row_limit}-row comparison limit; not compared",
            source_versions=versions_used,
        )

    if not base_frame["rows"] and not mv_frame["rows"]:
        return _outcome(
            INCONCLUSIVE_EMPTY,
            "both queries returned no rows, so nothing was proven; validate with an example that returns data",
            source_versions=versions_used,
        )

    cmp = compare_result_sets(base_frame, mv_frame, tolerance=tolerance)
    result = {
        "outcome": MATCH if cmp["match"] else MISMATCH,
        "reason": None if cmp["match"] else cmp["reason"],
        "source_versions": versions_used,
        "baseline_row_count": len(base_frame["rows"]),
        "mv_row_count": len(mv_frame["rows"]),
        "sample_diff": cmp["sample_diff"] or None,
        "join_hint": None,
    }
    if top_n:
        result["note"] = TOP_N_NOTE
    for key in ("unpinned_sources", "source_refreshes"):
        if pair.get(key):
            result[key] = pair[key]
    if not cmp["match"] and inner_join:
        result["join_hint"] = _INNER_JOIN_HINT
    return result


def run_pinned_pair(
    executor: Any,
    base_sql: str,
    tables: Sequence[str],
    mv_sql: str,
    *,
    row_limit: int = ROW_LIMIT,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Run the original (pinned to the Delta versions read before the run) and the MEASURE query.

    Versions are read before and after the pair. A move is retried once; a second move is
    INCONCLUSIVE_DATA_CHANGED. Returns (failure, pair): failure is an outcome dict (never raised), or None
    with the two result frames and the versions used. The example comparison and the totals check share it.
    """

    def run(before: Dict[str, int]) -> Dict[str, Any]:
        pinned = pin_versions(base_sql, before)
        base_result = executor.execute(with_probe_marker(pinned), row_limit=row_limit)
        mv_result = executor.execute(with_probe_marker(mv_sql), row_limit=row_limit)
        return {"base": _result_frame(base_result), "mv": _result_frame(mv_result)}

    return _pinned_attempts(executor, tables, run, lambda exc, before: _run_failure(tables, exc, before))


def _pinned_attempts(
    executor: Any, tables: Sequence[str], run, on_error
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Run ``run(versions)`` with the source tables pinned to the versions read before it, retrying once on a move.

    Versions are read before and after the run. A move is retried once; a second move is INCONCLUSIVE_DATA_CHANGED.
    A failure of ``run`` becomes ``on_error(exc, versions)``. Returns (failure, payload): failure is an outcome dict
    (never raised), or None with ``run``'s payload and the versions used.
    """
    versions_used: Dict[str, int] = {}
    watch: Optional[List[str]] = None
    refreshed: List[str] = []
    unversioned: List[str] = []
    for attempt in range(2):
        if watch is None:
            before = snapshot_source_versions(executor, tables)
            leaf_versions, tokens_before, unversioned = _expand_unversioned(
                executor, [t for t in tables if t not in before]
            )
            watch = [t for t in tables if t in before] + sorted(leaf_versions)
            refreshed = sorted(tokens_before)
            before.update(leaf_versions)
        else:
            before = snapshot_source_versions(executor, watch)
            tokens_before = cast(Dict[str, str], _refresh_tokens(executor, refreshed))
            if len(before) < len(watch) or not all(tokens_before.values()):
                return _outcome(
                    INCONCLUSIVE_DATA_CHANGED, "could not read a Delta version for every source table"
                ), None
        pinned = {t: v for t, v in before.items() if t in tables}
        try:
            try:
                payload = run(pinned)
            except Exception as first:
                from src.sql_executor import is_permission_error

                if not pinned or isinstance(first, TimeoutError) or is_permission_error(first):
                    raise
                # A streaming table has Delta versions but refuses VERSION AS OF. The versions read before and after
                # the run still prove both queries read the same data, so the pair runs again without pins.
                pinned = {}
                payload = run(pinned)
            stable = not unversioned or _comparable(payload) == _comparable(run(pinned))
        except Exception as exc:  # noqa: BLE001
            return on_error(exc, before), None
        after = snapshot_source_versions(executor, watch)
        tokens_after = _refresh_tokens(executor, refreshed)
        versions_used = before
        if after == before and tokens_after == tokens_before and stable:
            extra: Dict[str, Any] = {"unpinned_sources": list(unversioned)} if unversioned else {}
            if tokens_before:
                extra["source_refreshes"] = dict(tokens_before)
            return None, {**payload, "source_versions": versions_used, **extra}
        logger.info("Source data moved during validation (attempt %d); retrying", attempt + 1)
    reason = "source tables changed while the queries ran, twice; rerun validation later"
    if unversioned:
        reason = (
            "source data changed while the queries ran, twice (no Delta version to pin for "
            + ", ".join(unversioned)
            + "); rerun validation later"
        )
    return _outcome(INCONCLUSIVE_DATA_CHANGED, reason, source_versions=versions_used), None


def _run_failure(tables: Sequence[str], exc: BaseException, source_versions: Dict[str, int]) -> Dict[str, Any]:
    """ERROR outcome for a failed run: a permission refusal gets the plain permission reason."""
    from src.sql_executor import is_permission_error

    if is_permission_error(exc):
        return _outcome(ERROR, _permission_reason(tables, exc), source_versions=source_versions)
    return _outcome(ERROR, failure_reason(QUERY_FAILED, exc, context="validation run"), source_versions=source_versions)


def _bare_query(sql: str) -> exp.Expr:
    """Parsed query with ORDER BY, LIMIT and OFFSET removed, so both sides are compared as full result sets."""
    ast = parse_one(sql, read=_DIALECT)
    body = ast.this if isinstance(ast, exp.With) else ast
    if isinstance(body, exp.Query):
        for key in ("order", "limit", "offset"):
            body.set(key, None)
    return ast


def _projections(ast: exp.Expr) -> List[exp.Expr]:
    body = ast.this if isinstance(ast, exp.With) else ast
    return list(body.expressions)


def _has_measure(projection: exp.Expr) -> bool:
    """A rewritten projection that calls MEASURE() is a measure; any other projection is a grouping key."""
    return any(func.name.upper() == "MEASURE" for func in projection.find_all(exp.Anonymous))


def _measure_equal(idx: int, tolerance: float) -> exp.Expr:
    """Null-safe equal, or both values cast to DOUBLE and within the relative tolerance (as compare_result_sets)."""
    a = exp.TryCast(this=exp.column(f"c{idx}", table="o"), to=exp.DataType.build("DOUBLE"))
    b = exp.TryCast(this=exp.column(f"c{idx}", table="m"), to=exp.DataType.build("DOUBLE"))
    within = exp.LTE(
        this=exp.func("ABS", exp.Sub(this=a.copy(), expression=b.copy())),
        expression=exp.Mul(
            this=exp.Literal.number(f"{tolerance:.10f}"),
            expression=exp.func("GREATEST", exp.func("ABS", a.copy()), exp.func("ABS", b.copy())),
        ),
    )
    both_numeric = exp.and_(a.copy().is_(exp.not_(exp.null())), b.copy().is_(exp.not_(exp.null())))
    return exp.or_(_trimmed_equal(idx), exp.and_(both_numeric, within))


def _trimmed_equal(idx: int) -> exp.Expr:
    """Null-safe equality on right-trimmed text, as compare_result_sets compares (CHAR padding is not a difference)."""

    def side(table: str) -> exp.Expr:
        return exp.func("RTRIM", exp.cast(exp.column(f"c{idx}", table=table), "STRING"))

    return exp.NullSafeEQ(this=side("o"), expression=side("m"))


def _differs(measures: Sequence[int], tolerance: float) -> exp.Expr:
    """A group differs when one side is missing or a measure column is not equal."""
    missing = [exp.column("__o", table="o").is_(exp.null()), exp.column("__m", table="m").is_(exp.null())]
    return exp.or_(*missing, *[exp.not_(_measure_equal(i, tolerance)) for i in measures])


def _side_cte(query: exp.Expr, n: int, flag: str) -> exp.Select:
    """``SELECT *, 1 AS <flag> FROM (<query>) AS t(c0..c{n-1})``: the positional columns of one result."""
    derived = exp.Subquery(
        this=query.copy(),
        alias=exp.TableAlias(this=exp.to_identifier("t"), columns=[exp.to_identifier(f"c{i}") for i in range(n)]),
    )
    return exp.select(exp.Star(), exp.alias_(exp.Literal.number(1), flag)).from_(derived)


def _full_check_sql(
    original: exp.Expr,
    rewritten: exp.Expr,
    n: int,
    keys: Sequence[int],
    measures: Sequence[int],
    tolerance: float,
    *,
    sample: bool,
) -> str:
    """The counts statement (rows on each side, differing groups, all groups) or, with *sample*, the differing groups."""
    if keys:
        on = exp.and_(*[_trimmed_equal(i) for i in keys])
    else:
        on = exp.true()
    joined = (
        exp.Select()
        .from_("o")
        .join("m", on=on, join_type="full outer")
        .with_("o", as_=_side_cte(original, n, "__o"))
        .with_("m", as_=_side_cte(rewritten, n, "__m"))
    )
    if sample:
        query = (
            joined.select(
                *[exp.column(f"c{i}", table="o").as_(f"b{i}") for i in range(n)],
                *[exp.column(f"c{i}", table="m").as_(f"v{i}") for i in range(n)],
                exp.column("__o", table="o"),
                exp.column("__m", table="m"),
            )
            .where(_differs(measures, tolerance))
            .limit(SAMPLE_ROWS)
        )
    else:
        query = joined.select(
            exp.func("COUNT", exp.column("__o", table="o")),
            exp.func("COUNT", exp.column("__m", table="m")),
            exp.func("COUNT_IF", _differs(measures, tolerance)),
            exp.Count(this=exp.Star()),
        )
    return query.sql(dialect=_DIALECT)


def _full_sample(frame: Mapping[str, Any], names: Sequence[str], tolerance: float) -> List[Dict[str, Any]]:
    """Up to SAMPLE_ROWS differing groups, in the shape of compare_result_sets; a group on one side only is listed whole."""
    n = len(names)
    types = frame["types"]
    numeric = [_is_numeric_pair(types[i], types[n + i]) for i in range(n)]
    out: List[Dict[str, Any]] = []
    for r_idx, row in enumerate(frame["rows"], start=1):
        base, mv = row[:n], row[n : 2 * n]
        in_base, in_mv = row[2 * n] is not None, row[2 * n + 1] is not None
        if not (in_base and in_mv):
            out.append(
                {"source": "baseline_only" if in_base else "mv_only", "row": dict(zip(names, base if in_base else mv))}
            )
            continue
        for c in range(n):
            if not _cells_equal(base[c], mv[c], numeric[c], tolerance):
                out.append({"row": r_idx, "column": names[c], "baseline": base[c], "mv": mv[c]})
    return out[:SAMPLE_ROWS]


def run_full_comparison(
    executor: Any,
    original_sql: str,
    rewritten_sql: str,
    *,
    timeout_sec: float = FULL_COMPARE_TIMEOUT_SEC,
    tolerance: float = TOLERANCE,
) -> Dict[str, Any]:
    """Compare the two full result sets in one warehouse statement, with no row cap (the full check).

    The statement joins the results FULL OUTER on the grouping keys (the rewritten projections without MEASURE(),
    null-safe) and counts the groups on each side and the groups that differ. A second statement, only when groups
    differ, returns up to SAMPLE_ROWS of them. Both run pinned to the same Delta versions as run_equivalence. A
    statement that runs past *timeout_sec* is cancelled and is INCONCLUSIVE. Never raises.
    """
    try:
        original_ast = _bare_query(original_sql)
        rewritten_ast = _bare_query(rewritten_sql)
    except Exception as exc:  # noqa: BLE001
        return _outcome(ERROR, failure_reason(PARSE_FAILED, exc, context="validation full check SQL"))
    tables = source_tables(original_ast)
    base_sql = original_ast.sql(dialect=_DIALECT)
    projections = _projections(rewritten_ast)
    n = len(projections)
    names = [p.alias_or_name for p in projections]
    measures = [i for i, p in enumerate(projections) if _has_measure(p)]
    keys = [i for i in range(n) if i not in measures]
    top_n = _has_top_n(original_sql) or _has_top_n(rewritten_sql)

    def on_poll(statement_id, state, elapsed):
        if elapsed > timeout_sec:
            cancel = getattr(executor, "_cancel", None)
            if statement_id and cancel is not None:
                cancel(statement_id)
            raise TimeoutError(f"comparison statement passed {timeout_sec} seconds")

    def run(before: Dict[str, int]) -> Dict[str, Any]:
        pinned = parse_one(pin_versions(base_sql, before), read=_DIALECT)
        count_sql = _full_check_sql(pinned, rewritten_ast, n, keys, measures, tolerance, sample=False)
        counts = _result_frame(executor.execute(with_probe_marker(count_sql), on_poll=on_poll))
        if not counts["rows"]:
            raise RuntimeError("the full comparison returned no counts")
        sample: List[Dict[str, Any]] = []
        if int(counts["rows"][0][2]) > 0:
            sample_sql = _full_check_sql(pinned, rewritten_ast, n, keys, measures, tolerance, sample=True)
            sample = _full_sample(
                _result_frame(executor.execute(with_probe_marker(sample_sql), on_poll=on_poll)), names, tolerance
            )
        return {"counts": [int(v) for v in counts["rows"][0][:4]], "sample": sample}

    def on_error(exc: BaseException, before: Dict[str, int]) -> Dict[str, Any]:
        if isinstance(exc, TimeoutError):
            return _outcome(
                INCONCLUSIVE,
                f"the full comparison did not finish within {int(timeout_sec)} seconds, so nothing was proven",
                source_versions=before,
            )
        return _run_failure(tables, exc, before)

    failure, payload = cast(Tuple[Any, Dict[str, Any]], _pinned_attempts(executor, tables, run, on_error))
    if failure is not None:
        return failure
    rows_base, rows_mv, differing, total = payload["counts"]
    if rows_base == 0 and rows_mv == 0:
        outcome, reason, sample = (
            INCONCLUSIVE_EMPTY,
            "both queries returned no rows, so nothing was proven; validate with an example that returns data",
            None,
        )
    elif differing == 0:
        outcome, reason, sample = MATCH, None, None
    else:
        outcome, reason, sample = MISMATCH, f"{differing} of {total} groups differ", payload["sample"] or None
    result = {
        **_outcome(outcome, reason, source_versions=payload["source_versions"]),
        "baseline_row_count": rows_base,
        "mv_row_count": rows_mv,
        "sample_diff": sample,
    }
    for key in ("unpinned_sources", "source_refreshes"):
        if payload.get(key):
            result[key] = payload[key]
    if top_n:
        result["note"] = TOP_N_NOTE
    if outcome == MISMATCH and has_inner_join(original_ast):
        result["join_hint"] = _INNER_JOIN_HINT
    return result


def _has_top_n(sql: str) -> bool:
    """True when the query's outer SELECT has ORDER BY, LIMIT or OFFSET (unparseable text is not top-N)."""
    try:
        ast = parse_one(sql, read=_DIALECT)
    except Exception:  # noqa: BLE001 - the caller reports the parse failure
        return False
    body = ast.this if isinstance(ast, exp.With) else ast
    return isinstance(body, exp.Query) and any(body.args.get(key) for key in ("order", "limit", "offset"))


def _outcome(outcome: str, reason: Optional[str], source_versions: Optional[Dict[str, int]] = None) -> Dict[str, Any]:
    return {
        "outcome": outcome,
        "reason": reason,
        "source_versions": source_versions or {},
        "baseline_row_count": None,
        "mv_row_count": None,
        "sample_diff": None,
        "join_hint": None,
    }


def parse_refresh_information(describe_rows: Sequence[Sequence[Any]]) -> Dict[str, Optional[str]]:
    """Status, time and schedule from DESCRIBE EXTENDED rows (``Refresh Information`` section)."""
    info: Dict[str, Optional[str]] = {"status": None, "refresh_time": None, "schedule": None}
    in_section = False
    for row in describe_rows:
        key = str(row[0] if row else "").strip()
        value = str(row[1]).strip() if len(row) > 1 and row[1] is not None else None
        if key.startswith("#"):
            in_section = key.lower().startswith("# refresh information")
            continue
        if not in_section or not key:
            continue
        low = key.lower()
        if "status" in low:
            info["status"] = value
        elif "schedule" in low:
            info["schedule"] = value
        elif "time" in low or low == "latest refresh":
            info["refresh_time"] = value
    return info


def refresh_status(executor: Any, mv_name: str) -> Dict[str, Optional[str]]:
    """Refresh information for a metric view's materialization; unknowns are None."""
    try:
        rows = executor.execute_fetchall(with_probe_marker(f"DESCRIBE EXTENDED {quote_fqn(mv_name)}"))
    except Exception as exc:  # noqa: BLE001
        logger.warning("DESCRIBE EXTENDED failed for %s: %s", mv_name, exc)
        return {"status": None, "refresh_time": None, "schedule": None}
    return parse_refresh_information(rows)


def served_by_from_plan(plan_text: str, expected_names: Sequence[str]) -> str:
    """'base' when the plan reads the view directly, a materialization name, or 'materialization'."""
    if not _MARKER_RE.search(plan_text or ""):
        return "base"
    for name in expected_names:
        if re.search(rf"\b{re.escape(name)}\b", plan_text):
            return name
    return "materialization"


def probe_materialization(
    executor: Any,
    mv_name: str,
    rewritten_sql: str,
    expected_names: Sequence[str],
) -> Dict[str, Any]:
    """Refresh state plus the materialization that serves the rewritten query."""
    info = refresh_status(executor, mv_name)
    status = str(info.get("status") or "").strip().lower()
    if status != "succeeded":
        return {"served_by": "pending", "refresh_status": info.get("status"), "refresh_time": info.get("refresh_time")}
    try:
        rows = executor.execute_fetchall(with_probe_marker(f"EXPLAIN EXTENDED {rewritten_sql}"))
        plan_text = "\n".join(str(r[0]) if r else "" for r in rows)
    except Exception as exc:  # noqa: BLE001
        return {
            "served_by": "unknown",
            "refresh_status": info.get("status"),
            "refresh_time": info.get("refresh_time"),
            "error": failure_reason(QUERY_FAILED, exc, context="materialization probe"),
        }
    return {
        "served_by": served_by_from_plan(plan_text, expected_names),
        "refresh_status": info.get("status"),
        "refresh_time": info.get("refresh_time"),
    }


def is_stale_materialization(
    served_by: str,
    refresh_time: Optional[str],
    source_last_update: Optional[str],
) -> bool:
    """A materialization that finished before a source last changed is stale, not wrong."""
    if served_by in ("base", "pending", "unknown", None, ""):
        return False
    refreshed = as_utc(refresh_time)
    changed = as_utc(source_last_update)
    if refreshed is None or changed is None:
        return False
    return changed > refreshed


def _commit_time(executor: Any, fqn: str) -> Optional[str]:
    try:
        rows = executor.execute_fetchall(with_probe_marker(f"DESCRIBE HISTORY {quote_fqn(fqn)} LIMIT 1"))
    except Exception:  # noqa: BLE001
        return None
    if not rows or len(rows[0]) < 2:
        return None
    return str(rows[0][1])


def latest_commit_time(executor: Any, fqn: str) -> Optional[str]:
    """Newest change of a source: its last Delta commit, a materialized view's last refresh, or the newest change
    behind a view; None when unreadable."""
    from src.view_resolution import refresh_token, resolve_view_leaves

    direct = _commit_time(executor, fqn) or refresh_token(executor, fqn)
    if direct is not None:
        return direct
    key = str(fqn).replace("`", "").strip().lower()
    leaves = resolve_view_leaves(executor, [fqn])["leaves"].get(key) or []
    times = [
        t
        for t in ((_commit_time(executor, leaf) or refresh_token(executor, leaf)) for leaf in leaves if leaf != key)
        if t
    ]
    return max(times) if times else None


# ---- totals check ----------------------------------------------------------------------------------------------
#
# A per-measure proof that does not depend on an example query. Each atomic measure of the view is compared
# with the same aggregate computed on its own table: the source for source-owned measures, and for a
# one_to_many join's table (rows that have a matching source row, a LEFT SEMI join) for those. Totals catch
# fan traps the static grain rules missed. Composed measures, lookup measures, nested one_to_many and
# measures on tables behind row filters or column masks are not totals-checked (the verdict says why).

TOTALS_NOT_CHECKED = "NOT_CHECKED"
_MEASURE_REF_RE = re.compile(r"MEASURE\(\s*`?([^)`]+?)`?\s*\)", re.IGNORECASE)


def _not_checked(reason: str) -> Dict[str, Any]:
    return {"outcome": TOTALS_NOT_CHECKED, "table": None, "reason": reason, "baseline": None, "mv": None}


def _unqualified(node: exp.Expr) -> exp.Expr:
    """Copy of an expression with every column qualifier removed (the FROM of a totals query is one table)."""
    out = node.copy()
    for col in out.find_all(exp.Column):
        for key in ("table", "db", "catalog"):
            col.set(key, None)
    return out


def _totals_groups(
    field_map: Mapping[str, Mapping[str, Any]], view_scope: Mapping[str, Any], blocked: set
) -> Tuple[Dict[str, dict], Dict[str, dict]]:
    """Measures to totals-check, grouped by the table they are computed on, and the verdicts already decided."""
    source = str(view_scope.get("source") or "").lower()
    joins = {str(j.get("name") or "").lower(): j for j in view_scope.get("joins") or [] if j.get("name")}
    groups: Dict[str, dict] = {}
    decided: Dict[str, dict] = {}
    for entry in field_map.values():
        if str(entry.get("kind")) != "measure":
            continue
        name = str(entry.get("name") or "")
        expr_text = str(entry.get("expr") or "")
        if "MEASURE(" in expr_text.upper():
            decided[name] = _not_checked("composed measure: proven through its component measures")
            continue
        try:
            node = parse_one(expr_text, read=_DIALECT)
        except Exception:  # noqa: BLE001 - an unparseable expression is reported, not guessed
            node = None
        if not isinstance(node, exp.AggFunc):
            decided[name] = _not_checked("not a single aggregate: not totals-checked")
            continue
        owner = str(entry.get("owner_table") or source).lower()
        grain = str(entry.get("grain") or "source")
        if grain in ("source", ""):
            if owner != source:
                decided[name] = _not_checked("reads a lookup table: not totals-checked")
                continue
            key, table, join = "source", source, None
        else:
            join = joins.get(grain)
            if "." in grain or grain == "mixed" or join is None:
                decided[name] = _not_checked("nested or several-table measure: not totals-checked")
                continue
            if str(join.get("cardinality") or "").lower() != ONE_TO_MANY or join.get("complex") or not join.get("on"):
                decided[name] = _not_checked("reads a lookup table: not totals-checked")
                continue
            table = str(join.get("table") or "").lower()
            if owner != table or not table:
                decided[name] = _not_checked("owner is not the join table: not totals-checked")
                continue
            key = grain
        if table in blocked:
            decided[name] = _not_checked(f"row filter or column mask on {table}: totals check skipped")
            continue
        group = groups.setdefault(key, {"table": table, "join": join, "items": []})
        group["items"].append((name, node))
    return groups, decided


def _totals_queries(group: Dict[str, Any], source: str, mv_name: str) -> Tuple[str, List[str], str]:
    """(original SQL, tables it reads, MEASURE query) for one group of measures."""
    names = [name for name, _node in group["items"]]
    select = exp.select(*[exp.alias_(_unqualified(node), name) for name, node in group["items"]])
    tables = [group["table"]]
    join = group.get("join")
    if join is None:
        select = select.from_(exp.to_table(group["table"]))
    else:
        select = select.from_(exp.alias_(exp.to_table(group["table"]), "t"))
        conjuncts = []
        for t_a, c_a, t_b, c_b in join.get("on") or []:
            # The child side is "t"; the other side (the source) is the EXISTS subquery alias "s".
            child_col, parent_col = (c_a, c_b) if str(t_a).lower() == group["table"] else (c_b, c_a)
            conjuncts.append(
                exp.EQ(this=exp.column(child_col, table="t"), expression=exp.column(parent_col, table="s"))
            )
        exists = (
            exp.select(exp.Literal.number(1)).from_(exp.alias_(exp.to_table(source), "s")).where(exp.and_(*conjuncts))
        )
        select = select.where(exp.Exists(this=exists))
        tables.append(source)
    mv_select = exp.select(
        *[exp.alias_(exp.Anonymous(this="MEASURE", expressions=[exp.to_identifier(name)]), name) for name in names]
    ).from_(exp.to_table(mv_name))
    return select.sql(dialect=_DIALECT), tables, mv_select.sql(dialect=_DIALECT)


def _totals_compare(
    names: List[str], base_frame: Dict[str, Any], mv_frame: Dict[str, Any], tolerance: float
) -> Dict[str, Dict[str, Any]]:
    """Verdict per measure from the two single-row frames (columns are paired by position, as in the examples)."""
    out: Dict[str, Dict[str, Any]] = {}
    b_rows, m_rows = base_frame.get("rows") or [], mv_frame.get("rows") or []
    if (
        len(names) != len(base_frame.get("columns") or [])
        or len(names) != len(mv_frame.get("columns") or [])
        or len(b_rows) != 1
        or len(m_rows) != 1
    ):
        for name in names:
            out[name] = {
                "outcome": ERROR,
                "table": None,
                "reason": "the totals query returned an unexpected shape",
                "baseline": None,
                "mv": None,
            }
        return out
    b_types, m_types = base_frame.get("types") or [], mv_frame.get("types") or []
    for idx, name in enumerate(names):
        a = b_rows[0][idx] if idx < len(b_rows[0]) else None
        b = m_rows[0][idx] if idx < len(m_rows[0]) else None
        numeric = _is_numeric_pair(
            b_types[idx] if idx < len(b_types) else "",
            m_types[idx] if idx < len(m_types) else "",
        )
        equal = _cells_equal(a, b, numeric, tolerance)
        out[name] = {
            "outcome": MATCH if equal else MISMATCH,
            "table": None,
            "reason": None if equal else "",
            "baseline": a,
            "mv": b,
        }
    return out


def run_totals_check(
    executor: Any,
    mv_name: str,
    field_map: Mapping[str, Mapping[str, Any]],
    view_scope: Optional[Mapping[str, Any]],
    *,
    blocked_tables: Collection[str] = (),
    expected_names: Sequence[str] = (),
    row_limit: int = ROW_LIMIT,
    tolerance: float = TOLERANCE,
) -> Dict[str, Dict[str, Any]]:
    """Verdict per measure of the view: MATCH, MISMATCH, STALE_MATERIALIZATION, ERROR, INCONCLUSIVE_* or NOT_CHECKED.

    Never raises. A MISMATCH reads "measure <name> total differs from <table>: <a> vs <b>"; the values are aggregates
    and are dropped from the stored copy (``public_totals_check``).
    """
    measures = [str(e.get("name") or "") for e in field_map.values() if str(e.get("kind")) == "measure"]
    if not view_scope or not view_scope.get("source"):
        return {name: _not_checked("view scope unavailable: the source table is unknown") for name in measures}
    source = str(view_scope.get("source")).lower()
    blocked = {str(t).lower() for t in blocked_tables}
    groups, verdicts = _totals_groups(field_map, view_scope, blocked)
    for key, group in groups.items():
        names = [name for name, _node in group["items"]]
        base_sql, tables, mv_sql = _totals_queries(group, source, mv_name)
        failure, pair = cast(
            Tuple[Any, Dict[str, Any]], run_pinned_pair(executor, base_sql, tables, mv_sql, row_limit=row_limit)
        )
        if failure is not None:
            for name in names:
                verdicts[name] = {
                    **failure,
                    "table": group["table"],
                    "outcome": failure["outcome"],
                    "reason": failure.get("reason"),
                    "baseline": None,
                    "mv": None,
                }
            continue
        compared = _totals_compare(names, pair["base"], pair["mv"], tolerance)
        stale_check = None
        for name in names:
            verdict = compared[name]
            verdict["table"] = group["table"]
            if verdict["outcome"] == MISMATCH:
                if stale_check is None:
                    stale_check = _stale_totals(executor, mv_name, mv_sql, expected_names, group["table"])
                if stale_check:
                    verdict.update(outcome=STALE_MATERIALIZATION, reason=stale_check)
                else:
                    verdict["reason"] = (
                        f"measure {name} total differs from {group['table']}: {verdict['baseline']} vs {verdict['mv']}"
                    )
            verdicts[name] = verdict
    for name in measures:
        verdicts.setdefault(name, _not_checked("no totals check for this measure"))
    return verdicts


def _stale_totals(executor: Any, mv_name: str, mv_sql: str, expected_names: Sequence[str], table: str) -> Optional[str]:
    """Reason text when a totals mismatch is explained by a materialization that predates the source data."""
    try:
        probe = probe_materialization(executor, mv_name, mv_sql, expected_names)
        changed = latest_commit_time(executor, table)
    except Exception:  # noqa: BLE001 - the mismatch stands when the probe cannot run
        return None
    if is_stale_materialization(probe.get("served_by") or "", probe.get("refresh_time"), changed):
        return "served by a materialization refreshed before the source data last changed; run the refresh and validate again"
    return None


def composed_component_names(entry: Mapping[str, Any]) -> List[str]:
    """Names of the measures a composed measure reads (its ``MEASURE(name)`` references)."""
    return [m.group(1).strip() for m in _MEASURE_REF_RE.finditer(str(entry.get("expr") or ""))]


def where_columns(sql: Any) -> set:
    """Column names in the WHERE clause of a rewritten query (empty when there is none or it does not parse)."""
    try:
        ast = parse_one(str(sql or ""), read=_DIALECT)
    except Exception:  # noqa: BLE001 - an unparseable rewrite proves nothing through its WHERE
        return set()
    where = ast.find(exp.Where)
    return {col.name for col in where.find_all(exp.Column)} if where is not None else set()


def field_proofs(
    field_map: Mapping[str, Mapping[str, Any]],
    records: Sequence[Mapping[str, Any]],
    totals: Mapping[str, Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    """How each field of the view is proven: one entry per measure and dimension.

    ``proven_by`` is ``example`` (``example`` is the 1-based position of the first MATCH record that uses the field),
    ``totals`` (the measure's own totals MATCH), ``components`` (a composed measure whose components are all proven)
    or None. A dimension is used by a MATCH record when it is in GROUP BY or in the WHERE clause of the rewrite. Only
    MATCH records count: a NOT_COVERED or ORIGINAL_FAN_OUT record proves nothing.
    """
    measures = [e for e in field_map.values() if e.get("kind") == "measure"]
    dimensions = [e for e in field_map.values() if e.get("kind") == "dimension"]
    dimension_names = {str(e.get("name")) for e in dimensions}
    measure_example: Dict[str, int] = {}
    dimension_example: Dict[str, int] = {}
    for position, rec in enumerate(records, start=1):
        if rec.get("outcome") != MATCH:
            continue
        for name in rec.get("measures") or []:
            measure_example.setdefault(str(name), position)
        used = set(rec.get("dimensions") or []) | (where_columns(rec.get("rewritten_sql")) & dimension_names)
        for name in used:
            dimension_example.setdefault(str(name), position)

    proof: Dict[str, Dict[str, Any]] = {}
    for entry in measures:
        name = str(entry.get("name"))
        if name in measure_example:
            proof[name] = {"proven_by": "example", "example": measure_example[name]}
        elif (totals or {}).get(name, {}).get("outcome") == MATCH:
            proof[name] = {"proven_by": "totals", "example": None}
    for entry in dimensions:
        name = str(entry.get("name"))
        if name in dimension_example:
            proof[name] = {"proven_by": "example", "example": dimension_example[name]}

    composed = {
        str(e.get("name")): composed_component_names(e)
        for e in measures
        if "MEASURE(" in str(e.get("expr") or "").upper()
    }
    changed = True
    while changed:
        changed = False
        for name, components in composed.items():
            if name not in proof and components and all(c in proof for c in components):
                proof[name] = {"proven_by": "components", "example": None}
                changed = True

    out: List[Dict[str, Any]] = []
    for kind, entries in (("measure", measures), ("dimension", dimensions)):
        for entry in entries:
            name = str(entry.get("name"))
            found = proof.get(name) or {"proven_by": None, "example": None}
            out.append({"name": name, "kind": kind, **found})
    return sorted(out, key=lambda item: (item["kind"] != "measure", item["name"]))


def public_totals_check(verdicts: Mapping[str, Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Totals verdicts without the aggregate values (what is stored, and what non-admin callers see)."""
    out: Dict[str, Dict[str, Any]] = {}
    for name, verdict in verdicts.items():
        reason = verdict.get("reason")
        if verdict.get("outcome") == MISMATCH and verdict.get("table"):
            reason = f"measure {name} total differs from {verdict['table']}"
        out[name] = {"outcome": verdict.get("outcome"), "table": verdict.get("table"), "reason": reason}
    return out
