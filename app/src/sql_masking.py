"""Literal masking for SQL text that non-admins may see or that is stored for them.

``mask_sql`` is the one algorithm used everywhere mined or generated SQL leaves the admin path:
the app's redaction (``app/backend/redact.py`` re-exports it), the adoption summaries that the
adoption job stores (``src/adoption.py``, ``app/notebooks/refresh_mv_adoption.py``), and the naming
prompt (``src/group_naming.py``). It lives under ``src`` so the job can import it without the app.

Every string and numeric literal becomes a placeholder: ``:?`` in the normalized form produced by
``src.ast_parser``, and ``?`` in the regex fallback used for text that does not parse.
"""

from __future__ import annotations

import json
import re
from typing import Any, List, Optional, Set, Tuple, cast

from sqlglot.dialects.databricks import Databricks

# Text longer than this is never masked: the caller gets the placeholder instead. It bounds the work the
# regex scan, the parser and the final tokenizer check do on one value.
MAX_MASK_INPUT_CHARS = 200_000
# sqlglot's AST path is quadratic on quote-heavy valid SQL (50K quote characters take over 10 s), so longer
# text skips the parser and gets the regex mask, which is linear.
MAX_PARSED_MASK_CHARS = 5_000
MASK_FAILED_PLACEHOLDER = "-- SQL hidden: literal values could not be masked safely"

# Numeric literals: integers, decimals, leading-dot decimals (.5), exponents (1e10, 1E-3) and the Spark
# suffixes L, S, Y, D, F, BD (10L, 1.5BD). An identifier that merely contains digits (col1) does not match.
# A dot is required before fraction digits and every alternative starts at a non-word boundary, so a
# long digit run is scanned once and cannot backtrack quadratically.
_NUMBER_LITERAL = re.compile(
    r"(?<![\w.])(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?(?:BD|[LSYDF])?(?![\w.])",
    re.IGNORECASE,
)
# Binary and hex literals: X'48656C' (the normalized form of 0x48656C) and 0x48656C. Both are data.
_HEX_LITERAL = re.compile(r"\b[xX]'[0-9A-Fa-f]*'|\b0[xX][0-9A-Fa-f]+\b")

# One left-to-right pass over the text. At each position the first matching alternative wins:
#   ``--`` line comments (to the end of the line) and ``/* */`` block comments (an unterminated one runs
#     to the end), so a quote inside a comment never opens a string;
#   quoted strings, single or double, with backslash escapes and doubled quotes, and an optional prefix
#     (r'..' raw, X'..' hex, N'..' national). An unterminated string runs to the end of the text;
#   backtick identifiers, kept opaque;
#   ``$tag$`` / ``$$`` openers (the body is found by ``_scan_tokens``);
#   word runs, whitespace runs and single characters (the fallthrough, so every character is consumed).
# Each alternative consumes a class of characters that the next alternative cannot start with, so the scan
# is linear in the length of the text.
_SCAN_TOKEN = re.compile(
    r"--[^\n]*"
    r"|/\*.*?(?:\*/|\Z)"
    r"|[rRxXnN]?'(?:[^'\\]|\\.?|'')*(?:'|\Z)"
    r'|"(?:[^"\\]|\\.?|"")*(?:"|\Z)'
    r"|`[^`]*(?:`|\Z)"
    r"|\$(?:[A-Za-z_]\w*)?\$"
    r"|\w+|\s+|[^\w\s'\"`$\-/]+|.",
    re.DOTALL,
)
_DOLLAR_OPEN = re.compile(r"\$(?:[A-Za-z_]\w*)?\$")
_QUOTE_START = re.compile(r"[rRxXnN]?['\"]")
_PREFIXED_QUOTE = re.compile(r"^([rRxXnN]?)(['\"])")
# Token types of the Databricks tokenizer that carry literal data. The final check fails on any of them.
_LEAKING_TOKEN_TYPES = frozenset(
    {
        "STRING",
        "NUMBER",
        "RAW_STRING",
        "HEX_STRING",
        "BIT_STRING",
        "BYTE_STRING",
        "NATIONAL_STRING",
        "NATIONAL_RAW_STRING",
        "HEREDOC_STRING",
        "UNICODE_STRING",
    }
)


def _scan_tokens(text: str) -> List[Tuple[str, str]]:
    """Split SQL text into ``("code" | "string" | "comment", text)`` pieces in one pass."""
    pieces: List[Tuple[str, str]] = []
    pos, size = 0, len(text)
    while pos < size:
        match = cast("re.Match[str]", _SCAN_TOKEN.match(text, pos))
        token = match.group(0)
        stop = match.end()
        if token.startswith(("--", "/*")):
            pieces.append(("comment", token))
        elif _DOLLAR_OPEN.fullmatch(token):
            close = text.find(token, stop)
            stop = size if close < 0 else close + len(token)
            pieces.append(("string", text[pos:stop]))
        elif _QUOTE_START.match(token):
            pieces.append(("string", token))
        else:
            pieces.append(("code", token))
        pos = stop
    return pieces


def _has_nested_block_comment(pieces: List[Tuple[str, str]]) -> bool:
    """True when a ``/* */`` comment contains a second ``/*``.

    The scanner closes a comment at the first ``*/``. Spark bracketed comments can nest, so the text after
    that point may still be comment text; such input fails closed instead of being masked.
    """
    return any(kind == "comment" and piece.startswith("/*") and "/*" in piece[2:] for kind, piece in pieces)


def _masked_text(text: str) -> Optional[str]:
    """Comments are dropped, strings become ``?``, then numeric and hex literals in the code become ``?``.

    Returns None when a block comment is nested, so the caller fails closed.
    """
    pieces = _scan_tokens(text)
    if _has_nested_block_comment(pieces):
        return None
    code = "".join("?" if kind == "string" else " " if kind == "comment" else piece for kind, piece in pieces)
    code = _HEX_LITERAL.sub("?", code)
    return _NUMBER_LITERAL.sub("?", code)


def _passes_final_check(masked: str) -> bool:
    """True when the masked text tokenizes with no literal token and no comment left.

    The tokenizer is sqlglot's Databricks dialect, the one the masked SQL is written in. A tokenizer
    error counts as a failure.
    """
    try:
        tokens = Databricks().tokenize(masked)
    except Exception:  # noqa: BLE001 - a text the tokenizer rejects is not proven safe
        return False
    for token in tokens:
        if token.comments or token.token_type.name in _LEAKING_TOKEN_TYPES:
            return False
    return True


def _checked(masked: str) -> str:
    """Fail closed: masked text that still carries a literal or a comment becomes the placeholder."""
    return masked if _passes_final_check(masked) else MASK_FAILED_PLACEHOLDER


def mask_text_literals(text: Any) -> str:
    """Regex-only mask: strings, hex and binary, and numeric literals become ``?``. Comments are removed.

    No parsing, so the text keeps its shape. Text over ``MAX_MASK_INPUT_CHARS`` returns the placeholder.
    """
    raw = str(text or "")
    if len(raw) > MAX_MASK_INPUT_CHARS:
        return MASK_FAILED_PLACEHOLDER
    masked = _masked_text(raw)
    return MASK_FAILED_PLACEHOLDER if masked is None else _checked(masked)


def mask_sql(sql: Any) -> str:
    """SQL with literals replaced by ``?``; falls back to a regex mask when parsing fails.

    Text over ``MAX_MASK_INPUT_CHARS`` returns the placeholder. Text over ``MAX_PARSED_MASK_CHARS`` and text
    with a nested block comment skip the parser. Every result passes the final check.
    """
    text = str(sql or "")
    if not text.strip():
        return ""
    if len(text) > MAX_MASK_INPUT_CHARS:
        return MASK_FAILED_PLACEHOLDER
    if len(text) > MAX_PARSED_MASK_CHARS:
        return mask_text_literals(text)
    if _has_nested_block_comment(_scan_tokens(text)):
        return MASK_FAILED_PLACEHOLDER
    try:
        from .ast_parser import parse_query

        parsed = parse_query(text, qualify_schema=False)
    except Exception:  # noqa: BLE001 - unparseable SQL still must not leak literals
        return mask_text_literals(text)
    if parsed.parse_method == "regex":
        # The regex fallback normalizes without masking every literal (it keeps quoted text in some
        # shapes), so the original text is masked with the literal mask instead.
        return mask_text_literals(text)
    normalized = parsed.normalized_sql
    # The parser keeps hex literals (0xFF comes back as X'FF'): they are masked here as well.
    return _checked(_HEX_LITERAL.sub("?", normalized))


def mask_expression_map(value: Any) -> Any:
    """Mask every SQL value of a ``name -> expression`` map. Accepts a dict or its JSON text."""
    if isinstance(value, str):
        try:
            parsed = json.loads(value) if value.strip() else None
        except ValueError:
            return mask_sql(value)
        if not isinstance(parsed, dict):
            return mask_sql(value)
        return json.dumps(mask_expression_map(parsed))
    if isinstance(value, dict):
        return {k: (mask_sql(v) if isinstance(v, str) and v else v) for k, v in value.items()}
    return value


def _string_bodies(piece: str) -> List[str]:
    """The text inside a string token, without prefix, quotes or dollar tags.

    The literal text and its backslash-unescaped form are both returned, so a name that repeats either
    is caught.
    """
    if piece.startswith("$"):
        opener = cast("re.Match[str]", _DOLLAR_OPEN.match(piece)).group(0)
        inner = piece[len(opener) :]
        if inner.endswith(opener):
            inner = inner[: -len(opener)]
        bodies = [inner]
    else:
        match = _PREFIXED_QUOTE.match(piece)
        if not match:
            return []
        quote = match.group(2)
        inner = piece[match.end() :]
        if inner.endswith(quote):
            inner = inner[:-1]
        bodies = [inner.replace(quote * 2, quote)]
    unescaped = re.sub(r"\\(.)", r"\1", bodies[0])
    if unescaped != bodies[0]:
        bodies.append(unescaped)
    return [body.strip() for body in bodies if body.strip()]


def literal_tokens(sql: Any) -> Set[str]:
    """Literal values present in the original SQL: string contents and numeric literal text.

    Used to check generated names and descriptions: a name that repeats a literal from the SQL
    may carry customer data, so the caller drops it.
    """
    tokens: Set[str] = set()
    code_parts: List[str] = []
    for kind, piece in _scan_tokens(str(sql or "")):
        if kind == "string":
            tokens.update(_string_bodies(piece))
            if re.match(r"[xX]'", piece):
                tokens.add(piece)
            code_parts.append(" ")
        elif kind == "code":
            code_parts.append(piece)
    text = "".join(code_parts)
    for match in _HEX_LITERAL.finditer(text):
        whole = match.group(0)
        tokens.add(whole)
        digits = re.sub(r"^[xX]?'|'$|^0[xX]", "", whole)
        if digits:
            tokens.add(digits)
    for match in _NUMBER_LITERAL.finditer(text):
        tokens.add(match.group(0))
    return tokens


def contains_literal(text: Any, tokens: List[str] | Set[str]) -> bool:
    """True when any literal token appears in ``text`` as a whole token (case-insensitive)."""
    haystack = str(text or "").lower()
    for token in tokens:
        needle = str(token or "").strip().lower()
        if not needle:
            continue
        pattern = r"(?<![\w.])" + re.escape(needle) + r"(?![\w.])"
        if re.search(pattern, haystack):
            return True
    return False
