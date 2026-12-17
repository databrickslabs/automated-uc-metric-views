"""
Shared helpers for aggregate measure tokens (``FUNC,arg`` strings).

A plain column keeps its token (``col`` or ``table.col``). An aggregate over an
expression gets a derived token ``a+b#1a2b3c4d``:

  - the sorted, lowercased base column names joined with ``+`` (readable prefix);
  - ``#`` and the first 8 hex chars of HMAC-SHA256 over the normalized expression, keyed with the
    per-deployment token key, where each column is qualified by its physical table when it can be
    resolved. The hash keeps different formulas over the same columns apart, and the same formula over
    different tables apart.

The digest is keyed on purpose. An unkeyed hash of a literal-bearing expression can be checked against
guesses (a short literal and its sha1 reveal the literal), so the token only matches for holders of the
key. Mining (discovery) and validation (the app) must load the same key, so both call
``set_measure_token_key`` once at entry. Without a key the token functions raise.

The hash is never part of a column name: strip it before parsing columns.

GROUP BY expressions use the same keyed form (``o_orderdate#1a2b3c4d`` for ``date_trunc('MONTH', o_orderdate)``),
see ``expression_dimension_token``. A non-deterministic or unsupported GROUP BY expression has no keyed token: it
keeps the readable skeleton ``EXPR(<class>)``, which has no column prefix and no hash.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from typing import Iterable, List, Optional, Tuple, Union

from sqlglot import exp

from .ddl_guard import function_violations

DERIVED_HASH_RE = re.compile(r"#[0-9a-f]{8}$")
_DERIVED_ARG_PATTERN = r"^[A-Za-z_][A-Za-z0-9_.+]*#[0-9a-f]{8}$"
DERIVED_ARG_RE = re.compile(_DERIVED_ARG_PATTERN)
PLAIN_ARG_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$|^\*$|^1$")
ATOMIC_MEASURE_ARG_RE = re.compile(PLAIN_ARG_RE.pattern + "|" + _DERIVED_ARG_PATTERN)


def is_derived_measure_arg(arg: str) -> bool:
    """True for a canonical derived-expression token (``a+b#1a2b3c4d``)."""
    return bool(DERIVED_ARG_RE.match(str(arg or "").strip()))


def strip_measure_hash(arg: str) -> str:
    """Remove the ``#hash`` suffix of a derived token; plain tokens are returned unchanged."""
    return DERIVED_HASH_RE.sub("", str(arg or "").strip())


def measure_arg_leaves(arg: str) -> List[str]:
    """Column-level parts of one measure argument (hash stripped, ``+`` split)."""
    stripped = strip_measure_hash(arg)
    if "+" not in stripped:
        return [stripped] if stripped else []
    return [part.strip() for part in stripped.split("+") if part.strip()]


def display_measure_arg(arg: str) -> str:
    """Human-readable form of a measure argument for names and labels."""
    return strip_measure_hash(arg).replace("+", " + ")


_TOKEN_KEY: Optional[bytes] = None
TOKEN_KEY_UNSET_MESSAGE = (
    "measure token key is not set: the discovery job creates discovery_config.token_key on its first "
    "run, and the app and every notebook must load it before computing measure tokens"
)


def set_measure_token_key(key: Union[str, bytes]) -> None:
    """Install the per-deployment key for derived and composed measure tokens.

    Call once per entry point (the discovery notebook after it reads ``discovery_config.token_key``,
    the adoption notebook, and the app at startup). The key is never logged or returned.
    """
    global _TOKEN_KEY
    key_bytes = key.encode("utf-8") if isinstance(key, str) else bytes(key)
    if not key_bytes:
        raise ValueError("measure token key must not be empty")
    _TOKEN_KEY = key_bytes


def clear_measure_token_key() -> None:
    """Forget the installed key so the next keyed token raises ``MeasureTokenKeyMissing``.

    Worker entry points call this when they are handed no key, so a reused process never computes tokens
    under a key from an earlier call.
    """
    global _TOKEN_KEY
    _TOKEN_KEY = None


def measure_token_key_is_set() -> bool:
    """True when ``set_measure_token_key`` has run in this process."""
    return _TOKEN_KEY is not None


class MeasureTokenKeyMissing(RuntimeError):
    """Raised when a keyed token is needed but no measure token key is installed in this process.

    This is a configuration error, not a bad statement. Callers that catch per-statement failures must
    re-raise it so the run fails loudly instead of recording the statement as unparseable.
    """


def _keyed_digest(message: str) -> str:
    """First 8 hex chars of HMAC-SHA256 under the token key. Raises when no key is installed."""
    if _TOKEN_KEY is None:
        raise MeasureTokenKeyMissing(TOKEN_KEY_UNSET_MESSAGE)
    return hmac.new(_TOKEN_KEY, message.encode("utf-8"), hashlib.sha256).hexdigest()[:8]


def derived_measure_token(leaves: Iterable[str], normalized_expr: str) -> str:
    """Canonical derived token: sorted base column names, then ``#`` and an 8-hex keyed digest."""
    prefix = "+".join(sorted({leaf for leaf in leaves if leaf}))
    return f"{prefix}#{_keyed_digest(normalized_expr)}"


# ---------------------------------------------------------------------------
# GROUP BY expression dimensions, e.g. date_trunc('MONTH', o_orderdate)
# ---------------------------------------------------------------------------
#
# A deterministic scalar GROUP BY expression gets the derived token form: its sorted base column names, ``#`` and
# the keyed digest of the normalized expression. Identifiers and the truncation unit of date_trunc/trunc are
# lowercased, so ``DATE_TRUNC('MONTH', O.o_orderdate)`` and ``date_trunc('month', o_orderdate)`` agree once the
# columns are resolved. Literals stay in the hashed text, so a different literal is a different token.
#
# Everything else (aggregate, window, subquery, UDF, non-deterministic function) gets the skeleton
# ``EXPR(<SQL class>)``. It has no column prefix and no hash, so the spine keeps it downstream.

EXPRESSION_SKELETON_PREFIX = "EXPR("
_SIMPLE_LEAF_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SQL_DIALECT = "databricks"

# Built-ins whose value changes between evaluations (by SQL name). A GROUP BY on them is not a stable grain.
NON_DETERMINISTIC_SQL_FUNCS = frozenset(
    {
        "CURRENT_CATALOG",
        "CURRENT_DATE",
        "CURRENT_DATABASE",
        "CURRENT_SCHEMA",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "CURRENT_USER",
        "INPUT_FILE_BLOCK_LENGTH",
        "INPUT_FILE_BLOCK_START",
        "INPUT_FILE_NAME",
        "LOCALTIME",
        "LOCALTIMESTAMP",
        "MONOTONICALLY_INCREASING_ID",
        "NOW",
        "RAND",
        "RANDOM",
        "RANDN",
        "SESSION_USER",
        "SHUFFLE",
        "SPARK_PARTITION_ID",
        "UUID",
    }
)


def expression_skeleton_token(class_name: str) -> str:
    """Token of a GROUP BY expression that has no keyed token: ``EXPR(<class>)``."""
    return f"{EXPRESSION_SKELETON_PREFIX}{class_name})"


def is_expression_skeleton_token(token: str) -> bool:
    """True for an ``EXPR(<class>)`` skeleton token (a downstream GROUP BY expression)."""
    text = str(token or "").strip()
    return text.startswith(EXPRESSION_SKELETON_PREFIX) and text.endswith(")")


def is_keyed_expression_token(token: str) -> bool:
    """True for a keyed GROUP BY expression token (``leaves#hash8``)."""
    return bool(DERIVED_ARG_RE.match(str(token or "").strip()))


def _sql_function_name(func: exp.Func) -> str:
    if isinstance(func, exp.Anonymous):
        return str(func.name or "").upper()
    return func.sql_name().upper()


def scalar_expression_rejection(node: exp.Expr) -> Optional[str]:
    """Why a GROUP BY expression is not a deterministic scalar over columns, or None when it is one."""
    if not list(node.find_all(exp.Column)):
        return "no column"
    if node.find(exp.AggFunc) is not None:
        return "aggregate"
    if node.find(exp.Window) is not None:
        return "window function"
    if node.find(exp.Subquery, exp.Select, exp.Exists, exp.Union, exp.Except, exp.Intersect) is not None:
        return "subquery"
    if node.find(exp.Placeholder, exp.Parameter) is not None:
        return "parameter"
    if node.find(exp.Explode, exp.Posexplode, exp.Unnest) is not None:
        return "generator function"
    for func in node.find_all(exp.Func):
        if _sql_function_name(func) in NON_DETERMINISTIC_SQL_FUNCS:
            return "non-deterministic function"
    if function_violations(node):
        return "function not on the built-in allowlist"
    return None


def expression_dimension_token(node: exp.Expr) -> Optional[str]:
    """Keyed token of a deterministic scalar GROUP BY expression, or None when the expression is not one.

    ``node`` must already have its columns resolved to their physical tables (lowercase parts); the mining
    resolver does that before calling this. The token is the derived form, so the same expression gets the
    same token under any alias, identifier case or whitespace, and literals never appear in clear.
    """
    if scalar_expression_rejection(node) is not None:
        return None
    canonical = node.copy()
    for ident in canonical.find_all(exp.Identifier):
        ident.set("this", ident.name.lower())
    for func in canonical.find_all(exp.Anonymous):
        # Built-ins that sqlglot keeps as Anonymous (date_part, isnull) print the name as written.
        func.set("this", str(func.name or "").lower())
    for trunc in canonical.find_all(exp.TimestampTrunc, exp.DateTrunc):
        unit = trunc.args.get("unit")
        if isinstance(unit, exp.Var) or (isinstance(unit, exp.Literal) and unit.is_string):
            unit.set("this", unit.name.lower())
    leaves = {col.name.lower() for col in canonical.find_all(exp.Column) if col.name}
    if not leaves or not all(_SIMPLE_LEAF_RE.match(leaf) for leaf in leaves):
        return None
    normalized = re.sub(r"\s+", " ", canonical.sql(dialect=_SQL_DIALECT, identify=False)).strip()
    return derived_measure_token(leaves, normalized)


# ---------------------------------------------------------------------------
# Composed measures (ratios over mined aggregates), e.g. SUM(price) / COUNT(*)
# ---------------------------------------------------------------------------
#
# A composed projection gets the token ``compose#hash8``: the keyed digest over its template, in which
# every component aggregate is written as its canonical atomic measure (``[SUM,price]``). The
# same formula gives the same token in every query; a different formula gives another token.
#
# Its feature carries the component measures so merging and spine selection need no other
# lookup: ``C:compose(compose#1a2b3c4d|SUM,price|COUNT,*)``. In a merged group the measure is
# keyed ``COMPOSE,compose#1a2b3c4d`` and its components sit in ``composed_components``.

COMPOSED_FEATURE_PREFIX = "C:compose("
COMPOSED_MEASURE_FUNC = "COMPOSE"
_COMPOSED_TOKEN_RE = re.compile(r"^compose#[0-9a-f]{8}$")


def composed_measure_token(template: str) -> str:
    """Canonical token of a composed measure: ``compose#`` and 8 hex chars of the keyed digest of the template."""
    return f"compose#{_keyed_digest(str(template or ''))}"


def composed_feature(token: str, components: Iterable[str]) -> str:
    """``C:compose(token|component|...)`` feature string for a composed measure."""
    return COMPOSED_FEATURE_PREFIX + "|".join([token, *[str(c) for c in components]]) + ")"


def parse_composed_feature(feature: str) -> Optional[Tuple[str, List[str]]]:
    """(token, component measure strings) of a ``C:compose(...)`` feature, or None."""
    text = str(feature or "").strip()
    if not text.startswith(COMPOSED_FEATURE_PREFIX) or not text.endswith(")"):
        return None
    parts = [part.strip() for part in text[len(COMPOSED_FEATURE_PREFIX) : -1].split("|")]
    token = parts[0] if parts else ""
    if not _COMPOSED_TOKEN_RE.match(token):
        return None
    return token, [part for part in parts[1:] if part]


def composed_measure_key(token: str) -> str:
    """Measure key of a composed token inside a merged group (``COMPOSE,compose#hash8``)."""
    return f"{COMPOSED_MEASURE_FUNC},{token}"


def composed_token_from_measure(measure: str) -> Optional[str]:
    """Composed token of a ``COMPOSE,...`` measure key, or None for other measures."""
    text = str(measure or "").strip()
    prefix = f"{COMPOSED_MEASURE_FUNC},"
    if not text.startswith(prefix):
        return None
    token = text[len(prefix) :]
    return token if _COMPOSED_TOKEN_RE.match(token) else None
