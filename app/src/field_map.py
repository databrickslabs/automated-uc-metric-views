"""Field map: mined tokens -> metric view field names.

The generator builds a metric view skeleton whose dimensions and measures carry the mined
token they came from (``_token``). After naming, qualification, and column-binding drops,
``build_field_map`` turns the surviving entries into::

    {token: {"kind": "dimension" | "measure", "name": str, "expr": str,
             "owner_table": str, "grain": str}}

``owner_table`` is the physical table the field reads (``mixed`` when a measure reads several). ``grain`` is
``source`` or the dotted join path it reads through (for example ``orders.lineitem``). Both come from the grain
rules (src/measure_grain.py); a field without them defaults to the source table and ``source``.

Dimension tokens are the mined dimension token (``G:dim(token)`` without the wrapper).
Measure tokens are the mined ``FUNC,arg`` string (for example ``SUM,u.usage_quantity``),
which is the same key the mining pipeline uses. The rewriter maps example queries onto
these names, and the adoption and validation steps read them back.

``reconcile_field_map`` re-derives names and expressions from an edited YAML and drops
entries whose field no longer exists.
"""

from __future__ import annotations

from typing import Any, Dict, Optional, cast

import yaml as _yaml

DIMENSION = "dimension"
MEASURE = "measure"


def build_field_map(skeleton: Dict[str, Any]) -> Dict[str, Dict[str, str]]:
    """Field map from a skeleton doc whose dimension/measure entries carry ``_token``."""
    field_map: Dict[str, Dict[str, str]] = {}
    source = str(skeleton.get("source") or "")
    for kind, section in ((DIMENSION, "dimensions"), (MEASURE, "measures")):
        for item in skeleton.get(section) or []:
            if not isinstance(item, dict):
                continue
            token = item.get("_token")
            name = item.get("name")
            if not token or not name:
                continue
            field_map.setdefault(
                str(token),
                {
                    "kind": kind,
                    "name": str(name),
                    "expr": str(item.get("expr") or ""),
                    "owner_table": str(item.get("_owner_table") or source),
                    "grain": str(item.get("_grain") or "source"),
                },
            )
    return field_map


def yaml_fields(yaml_text: str) -> Dict[str, Dict[str, str]]:
    """Dimension and measure names and exprs from a metric view YAML text."""
    doc = _yaml.safe_load(yaml_text or "") or {}
    if not isinstance(doc, dict):
        return {}
    fields: Dict[str, Dict[str, str]] = {}
    for kind, section in ((DIMENSION, "dimensions"), (MEASURE, "measures")):
        for item in doc.get(section) or []:
            if isinstance(item, dict) and item.get("name"):
                fields[f"{kind}:{item['name']}"] = {
                    "kind": kind,
                    "name": str(item["name"]),
                    "expr": str(item.get("expr") or ""),
                }
    return fields


def reconcile_field_map(
    field_map: Optional[Dict[str, Dict[str, str]]],
    yaml_text: str,
) -> Dict[str, Dict[str, str]]:
    """Keep entries whose name still exists in the YAML of the same kind; refresh their expr.

    A renamed or removed field drops out of the map, so the rewriter reports it as
    NOT_COVERED instead of emitting a reference to a name the view no longer has.
    """
    current = yaml_fields(yaml_text)
    reconciled: Dict[str, Dict[str, str]] = {}
    for token, entry in (field_map or {}).items():
        if not isinstance(entry, dict):
            continue
        hit = current.get(f"{entry.get('kind')}:{entry.get('name')}")
        if hit is None:
            continue
        reconciled[token] = {
            "kind": hit["kind"],
            "name": hit["name"],
            "expr": hit["expr"],
            **{key: str(entry[key]) for key in ("owner_table", "grain") if entry.get(key)},
        }
    return reconciled


VIEW_SCOPE_SOURCE_ALIAS = "source"
ONE_TO_MANY = "one_to_many"


def _norm_table(value: Any) -> str:
    return ".".join(part.strip().strip("`\"") for part in str(value or "").strip().lower().split(".") if part.strip())


def _join_on_text(join: Dict[Any, Any]) -> Optional[str]:
    """The ON text of a join. YAML 1.1 reads an unquoted ``on:`` key as the boolean True, so both keys are read."""
    value = join.get("on") if "on" in join else join.get(True)
    return None if value is None else str(value)


def build_view_scope(doc_or_yaml: Any) -> Dict[str, Any]:
    """Tables and join keys a metric view reads: the scope the rewriter checks example queries against.

    Takes the YAML text or the parsed document. Returns::

        {"source": "cat.sch.orders",
         "joins": [{"name", "table", "parent", "cardinality", "on": [[table, col, table, col], ...], "complex"}]}

    ``on`` lists the equalities of each join's ON clause (or its USING names) as physical table and column pairs.
    ``parent`` is the table the join hangs off (the source or an enclosing join). ``cardinality`` is the YAML value
    (``one_to_many`` or None). ``complex`` is True when an ON clause is more than a conjunction of column equalities,
    so no example query can be matched to that join. A document without a source gives an empty scope.
    """
    from sqlglot import exp, parse_one

    from .query_normalize import and_conjuncts

    doc = _yaml.safe_load(doc_or_yaml) if isinstance(doc_or_yaml, str) else doc_or_yaml
    if not isinstance(doc, dict) or not doc.get("source"):
        return {}
    source = _norm_table(doc.get("source"))
    aliases: Dict[str, str] = {VIEW_SCOPE_SOURCE_ALIAS: source}

    def _collect(nodes: Any) -> None:
        for join in nodes or []:
            if isinstance(join, dict):
                if join.get("name"):
                    aliases[str(join["name"]).strip().lower()] = _norm_table(join.get("source"))
                _collect(join.get("joins"))

    _collect(doc.get("joins"))
    joins: list = []

    def _walk(nodes: Any, parent_table: str) -> None:
        for join in nodes or []:
            if not isinstance(join, dict):
                continue
            child = _norm_table(join.get("source"))
            pairs: list = []
            complex_on = False
            if join.get("using") is not None:
                names = join["using"] if isinstance(join["using"], list) else [join["using"]]
                pairs = [[parent_table, str(n).lower(), child, str(n).lower()] for n in names]
            elif _join_on_text(join) is not None:
                try:
                    tree = parse_one(cast(str, _join_on_text(join)), read="databricks")
                except Exception:  # noqa: BLE001 - an unparseable ON cannot be matched to any example join
                    tree = None
                for conjunct in and_conjuncts(tree) if tree is not None else []:
                    if not isinstance(conjunct, exp.EQ):
                        complex_on = True
                        break
                    left, right = conjunct.this, conjunct.expression
                    if not (isinstance(left, exp.Column) and isinstance(right, exp.Column)):
                        complex_on = True
                        break
                    tables = [aliases.get(str(c.table or "").lower()) for c in (left, right)]
                    if not all(tables):
                        complex_on = True
                        break
                    pairs.append([tables[0], left.name.lower(), tables[1], right.name.lower()])
                if tree is None:
                    complex_on = True
            else:
                complex_on = True
            cardinality = str(join.get("cardinality") or "").strip().lower() or None
            joins.append(
                {
                    "name": str(join.get("name") or "").strip().lower(),
                    "table": child,
                    "parent": parent_table,
                    "cardinality": cardinality,
                    "on": pairs,
                    "complex": complex_on,
                }
            )
            _walk(join.get("joins"), child)

    _walk(doc.get("joins"), source)
    return {"source": source, "joins": joins}
