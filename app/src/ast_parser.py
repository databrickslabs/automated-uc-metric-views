"""
SQL AST parser using sqlglot.

Parses raw SQL strings into normalized ASTs with:
- Databricks dialect support
- CTE inlining for structural comparison
- Alias resolution
- Literal replacement with placeholders
- Column qualification through CTEs via sqlglot optimizer
"""

import hashlib
import logging
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from sqlglot import exp, parse_one

if TYPE_CHECKING:
    from .lineage_resolver import ColumnLineageGraph
    from .schema_provider import SchemaProvider

logger = logging.getLogger(__name__)

REGEX_NORMALIZATIONS = [
    (re.compile(r"\b\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\b"), "?"),
    (re.compile(r"\b\d{4}-\d{2}-\d{2}\b"), "?"),
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"), "?"),
    (re.compile(r"\b\d+\.\d+\b"), "?"),
    (re.compile(r"\b\d+\b"), "?"),
    (re.compile(r"'[^']*'"), "?"),
    (re.compile(r'"[^"]*"'), "?"),
    (re.compile(r"IN\s*\([^)]+\)", re.IGNORECASE), "IN (?)"),
    (re.compile(r"LIMIT\s+\d+", re.IGNORECASE), "LIMIT ?"),
    (re.compile(r"OFFSET\s+\d+", re.IGNORECASE), "OFFSET ?"),
]


# sqlglot node classes that hold literal data. Each is replaced by a placeholder before SQL is emitted.
# Looked up by name so a class missing from one sqlglot release is skipped, not an import error.
_LITERAL_NODES = tuple(
    cls
    for cls in (
        getattr(exp, name, None)
        for name in (
            "Literal",
            "RawString",
            "HexString",
            "BitString",
            "ByteString",
            "National",
            "UnicodeString",
            "Heredoc",
            "HeredocString",
        )
    )
    if cls is not None
)


@dataclass
class ParsedQuery:
    original_sql: str
    normalized_sql: str
    fingerprint: str
    ast: Optional[exp.Expr]
    parse_method: str
    tables: list = field(default_factory=list)
    error: Optional[str] = None
    lineage_graph: Optional["ColumnLineageGraph"] = None


def parse_query(
    sql: str,
    schema_provider: "Optional[SchemaProvider]" = None,
    *,
    qualify_schema: bool = True,
) -> ParsedQuery:
    """Parse a SQL string into a normalized AST with metadata.

    When ``qualify_schema`` is False, skips sqlglot ``qualify()`` even if a
    schema_provider is supplied (avoids native qualify crashes on workers).
    """
    try:
        ast = parse_one(sql, read="databricks")
        return _normalize_ast(
            sql,
            ast,
            schema_provider=schema_provider,
            qualify_schema=qualify_schema,
        )
    except Exception as e:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        logger.debug("sqlglot parse failed, falling back to regex: %s", e)
        return _normalize_regex(sql, str(e))


def _qualify_ast(
    ast: exp.Expr,
    schema_provider: "Optional[SchemaProvider]" = None,
) -> exp.Expr:
    """Best-effort column qualification through CTEs and subqueries.

    With ``schema_provider``, passes a UC-shaped nested schema into sqlglot
    ``qualify()`` so ambiguous joins can resolve to catalog columns. Without
    it, uses an empty schema (CTE/subquery lineage only).
    """
    try:
        from sqlglot.optimizer.qualify import qualify

        from .schema_provider import nested_schema_from_provider

        schema = nested_schema_from_provider(schema_provider)
        return qualify(ast, dialect="databricks", schema=schema)
    except Exception as exc:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        logger.debug("qualify() fell back to unqualified AST: %s", exc)
        return ast


def _normalize_ast(
    original_sql: str,
    ast: exp.Expr,
    schema_provider: "Optional[SchemaProvider]" = None,
    *,
    qualify_schema: bool = True,
) -> ParsedQuery:
    """Normalize via AST: replace literals with placeholders, extract metadata."""
    qualified_ast = _qualify_ast(ast, schema_provider=schema_provider) if qualify_schema else ast

    lineage_graph = None
    try:
        from .lineage_resolver import build_lineage_graph

        pre_sql = qualified_ast.sql(dialect="databricks", pretty=False)
        pre_fp = hashlib.sha256(pre_sql.encode()).hexdigest()
        lineage_graph = build_lineage_graph(qualified_ast, pre_fp)
    except Exception as exc:  # noqa: BLE001 - the lineage graph is optional; resolution falls back without it
        logger.debug("build_lineage_graph skipped: %s", exc)

    def _replace_literals(node):
        # Every node sqlglot builds for literal data: plain, raw r'..', hex, bit, byte, national,
        # unicode and heredoc forms. Parameters whose value is not a plain name carry text too.
        if isinstance(node, _LITERAL_NODES):
            return exp.Placeholder(this="?")
        if isinstance(node, exp.Parameter) and not isinstance(node.this, (exp.Identifier, exp.Var)):
            return exp.Placeholder(this="?")
        return node

    normalized_ast = qualified_ast.transform(_replace_literals)
    # Comments are text that the author wrote, not SQL structure: they can carry customer data
    # (-- acct 4455667788), so none is kept in the normalized form.
    for node in normalized_ast.walk():
        node.comments = None
    normalized_sql = normalized_ast.sql(dialect="databricks", pretty=False)
    fingerprint = hashlib.sha256(normalized_sql.encode()).hexdigest()

    if lineage_graph is not None:
        lineage_graph.query_fingerprint = fingerprint

    tables = sorted({t.name for t in ast.find_all(exp.Table) if t.name and not t.name.startswith("_")})

    return ParsedQuery(
        original_sql=original_sql,
        normalized_sql=normalized_sql,
        fingerprint=fingerprint,
        ast=qualified_ast,
        parse_method="sqlglot",
        tables=tables,
        lineage_graph=lineage_graph,
    )


def _normalize_regex(original_sql: str, error: str) -> ParsedQuery:
    """Fallback normalization via regex when sqlglot fails."""
    normalized = original_sql.upper()
    for pattern, replacement in REGEX_NORMALIZATIONS:
        normalized = pattern.sub(replacement, normalized)
    normalized = re.sub(r"\s+", " ", normalized).strip()

    fingerprint = hashlib.sha256(normalized.encode()).hexdigest()

    table_pattern = re.compile(r"FROM\s+([\w.]+)|JOIN\s+([\w.]+)", re.IGNORECASE)
    tables = sorted({m[0] or m[1] for m in table_pattern.findall(original_sql) if m[0] or m[1]})

    return ParsedQuery(
        original_sql=original_sql,
        normalized_sql=normalized,
        fingerprint=fingerprint,
        ast=None,
        parse_method="regex",
        tables=tables,
        error=error,
    )
