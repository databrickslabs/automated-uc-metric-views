"""Measure grain: which metric view fields a candidate source can serve without fanning out.

A metric view joins each dimension table to its source. A measure on a table that repeats source rows counts
each of its rows once per source row: SUM(orders.o_totalprice) on a lineitem source counts every order once per
line item. This module decides, for one candidate source S, which dimensions and measures are safe:

- a dimension or filter column must come from S or from a many_to_one lookup (a repeated join key cannot
  duplicate a lookup row, but a one_to_many table can not be grouped by);
- a measure on S is always allowed;
- a measure on a one_to_many join is allowed: the engine aggregates that table at its own grain. It is emitted
  with ``cardinality: one_to_many`` and dotted paths (``orders.lineitem.l_extendedprice``), and only when the
  warehouse supports one_to_many (DBR 18.1+);
- a measure on a many_to_one lookup is allowed only for MIN, MAX and COUNT(DISTINCT), which a repeated row
  cannot change;
- anything else is refused (FAN_OUT_MEASURE, FAN_OUT_DIMENSION, ONE_TO_MANY_UNSUPPORTED or AMBIGUOUS_OWNER)
  with a plain-language reason. A composed measure whose component was refused is dropped too.

A one_to_many join must have only one_to_many descendants, and a many_to_one join only many_to_one ones.
Joins that break that rule are refused with their fields and removed, so the YAML the engine receives is valid.

Pure functions: the generator passes the skeleton, the hop directions (``join_cardinality.classify_joins``) and
the catalog columns. Member grains (the servable-impact ranking used to choose a source) come from the
member patterns' features, the same way the materialization planner reads them.
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple, cast

from sqlglot import exp, parse_one

from src.databricks_sql_emit import DATABRICKS_SQL_DIALECT
from src.join_cardinality import MANY_TO_ONE, ONE_TO_MANY
from src.measure_tokens import parse_composed_feature
from src.pattern_merger import _normalize_identifier_token, _normalize_measure_inner, _strip_identifier_quotes

SOURCE = "source"

# one_to_many is GA in DBR 18.1. A SQL warehouse reports dbr_version as null and a dbsql_version (YYYY.WW)
# instead. Warehouses are updated to the latest Databricks SQL release automatically, so a DBSQL version counts
# as supported; a warehouse that still rejects one_to_many is handled by the create-time fallback, which drops
# the one_to_many joins and their measures with a reason.
ONE_TO_MANY_MIN_DBR = (18, 1)

FAN_OUT_MEASURE = "FAN_OUT_MEASURE"
FAN_OUT_DIMENSION = "FAN_OUT_DIMENSION"
ONE_TO_MANY_UNSUPPORTED = "ONE_TO_MANY_UNSUPPORTED"
AMBIGUOUS_OWNER = "AMBIGUOUS_OWNER"

# A repeated row cannot change these, so they stay exact on a many_to_one lookup.
IDEMPOTENT_ON_LOOKUP = (exp.Min, exp.Max)

_WHERE_COLUMN_RE = re.compile(r"^\s*`?([A-Za-z_][A-Za-z0-9_.]*)`?")


def warehouse_supports_one_to_many(raw: Any) -> bool:
    """True when ``SELECT current_version()`` reports DBR 18.1+, or any Databricks SQL (warehouse) release.

    *raw* is the struct as the executor returns it (JSON text, or a dict). Unreadable input is not supported.
    """
    data = raw
    if isinstance(raw, str):
        try:
            data = json.loads(raw)
        except ValueError:
            return False
    if not isinstance(data, dict):
        return False
    dbr = re.match(r"^\s*(\d+)\.(\d+)", str(data.get("dbr_version") or ""))
    if dbr:
        return (int(dbr.group(1)), int(dbr.group(2))) >= ONE_TO_MANY_MIN_DBR
    return bool(re.match(r"^\s*\d{4}\.\d+", str(data.get("dbsql_version") or "")))


def canon_token(token: Any) -> str:
    """Comparison form of a mined token, the same one the materialization planner matches field map keys with."""
    text = str(token or "")
    normalized = _normalize_measure_inner(text) if "," in text else _normalize_identifier_token(text)
    return re.sub(r"[\s`\"]", "", normalized).lower()


def _short(name: str) -> str:
    return str(name or "").rsplit(".", 1)[-1]


def build_join_nodes(joins: Sequence[Dict[str, Any]], directions: Dict[str, str]) -> Dict[str, Dict[str, Any]]:
    """Alias -> node for every join hop: table, parent alias, dotted path, direction and whether it is valid.

    The parent of a hop is the first earlier alias its ON clause names (the same rule as the YAML nesting), or
    ``source``. A hop is valid when its parent is the source or has the same direction as the hop.
    """
    nodes: Dict[str, Dict[str, Any]] = {}
    for join in joins:
        alias = str(join.get("name") or "").strip()
        if not alias:
            continue
        on = str(join.get("on") or "")
        quals = {m.group(1).lower() for m in re.finditer(r"\b([A-Za-z_][A-Za-z0-9_]*)\.[A-Za-z_]", on)}
        parent = next((a for a in nodes if a in quals and a != alias.lower()), SOURCE)
        direction = directions.get(alias) or MANY_TO_ONE
        parent_node = cast(Dict[str, Any], nodes.get(parent))
        if parent == SOURCE:
            path = alias
            valid = True
        else:
            path = f"{parent_node['path']}.{alias}"
            valid = bool(parent_node["valid"]) and parent_node["direction"] == direction
        nodes[alias.lower()] = {
            "alias": alias,
            "table": str(join.get("source") or ""),
            "parent": parent,
            "path": path,
            "direction": direction,
            "valid": valid,
            "join": join,
        }
    return nodes


def _ancestors_valid(node: Dict[str, Any], nodes: Dict[str, Dict[str, Any]]) -> bool:
    current: Optional[Dict[str, Any]] = node
    while current is not None:
        if not current["valid"]:
            return False
        current = nodes.get(current["parent"]) if current["parent"] != SOURCE else None
    return True


class _Owners:
    """Resolves the owner of one column reference: SOURCE, a join alias, or an ambiguous marker."""

    def __init__(
        self,
        source: str,
        nodes: Dict[str, Dict[str, Any]],
        catalog: Optional[Dict[str, set]],
        alias_to_fqn: Optional[Callable[[str], Optional[str]]] = None,
    ):
        self.source = source
        self.nodes = nodes
        self.catalog = catalog or {}
        self.alias_to_fqn = alias_to_fqn
        self.by_path = {n["path"].lower(): alias for alias, n in nodes.items()}

    def _has(self, table: str, column: str) -> bool:
        return column in {str(c).lower() for c in (self.catalog.get(table) or ())}

    def owner(self, qualifier: str, column: str) -> str:
        """SOURCE, a join key in ``nodes``, or ``?`` when the reference cannot be placed."""
        col = column.lower()
        q = qualifier.lower()
        if not q:
            if not self.catalog:
                return SOURCE
            if self._has(self.source, col):
                return SOURCE
            owners = [alias for alias, n in self.nodes.items() if self._has(n["table"], col)]
            if len(owners) == 1:
                return owners[0]
            if len(owners) > 1:
                return "?"
            return SOURCE  # not in the catalog at all: column binding already decided this
        if q == SOURCE:
            return SOURCE
        if q in self.by_path:
            return self.by_path[q]
        if q in self.nodes:
            return q
        if self.alias_to_fqn is not None:
            # A table alias from the original SQL (u.usage_quantity): the physical table decides.
            fqn = (self.alias_to_fqn(q) or "").lower()
            if fqn and fqn == str(self.source).lower():
                return SOURCE
            owners_of_table = [alias for alias, n in self.nodes.items() if str(n["table"]).lower() == fqn]
            if fqn and len(owners_of_table) == 1:
                return owners_of_table[0]
        if not self.catalog and q == _short(self.source).lower():
            return SOURCE
        return "?"


def _owner_table_text(owner: str, nodes: Dict[str, Dict[str, Any]], source: str) -> str:
    if owner == SOURCE:
        return _short(source)
    return _short(nodes[owner]["table"]) if owner in nodes else owner


def _column_parts(col: exp.Column) -> Tuple[str, str]:
    parts = [str(p.name) for p in col.parts]
    return ".".join(parts[:-1]), parts[-1]


def _measure_refusal(
    expr_text: str,
    *,
    source: str,
    owners: _Owners,
    nodes: Dict[str, Dict[str, Any]],
    one_to_many_ok: Callable[[], bool],
    name: str,
) -> Tuple[Optional[Tuple[str, str]], Optional[Dict[str, Any]]]:
    """((grain, dotted path) or None, refusal or None) for one measure expression."""
    try:
        tree = parse_one(expr_text, read=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        tree = None
    if tree is None:
        return (SOURCE, SOURCE), None  # unparseable text is caught by the compile probe later
    aggregates: List[exp.Expr] = list(tree.find_all(exp.AggFunc)) or [tree]
    grains: List[Tuple[str, str]] = []
    for agg in aggregates:
        agg_sql = agg.sql(dialect=DATABRICKS_SQL_DIALECT) if agg is not tree else expr_text
        owner_ids: Set[str] = set()
        for col in agg.find_all(exp.Column):
            qualifier, column = _column_parts(col)
            owner_ids.add(owners.owner(qualifier, column))
        if not owner_ids:
            owner_ids = {SOURCE}
        if "?" in owner_ids:
            refusal = _refusal(
                AMBIGUOUS_OWNER,
                name,
                f"{agg_sql} uses a column that exists in more than one joined table, so its table cannot be told apart",
                "Qualify the column with its table alias in the source query.",
            )
            return None, refusal
        if len(owner_ids) > 1:
            # The engine takes one source per aggregation; arithmetic between aggregations is fine.
            tables = ", ".join(sorted(_owner_table_text(o, nodes, source) for o in owner_ids))
            code = (
                ONE_TO_MANY_UNSUPPORTED
                if any(o != SOURCE and nodes[o]["direction"] == ONE_TO_MANY for o in owner_ids)
                else FAN_OUT_MEASURE
            )
            return None, _refusal(
                code,
                name,
                f"{agg_sql} mixes columns from {tables}. One aggregation can read one table only.",
                "Split the expression into one aggregation per table, or create a view with the table that holds "
                "the measure as source.",
            )
        for owner in sorted(owner_ids):
            if owner == SOURCE:
                grains.append((SOURCE, SOURCE))
                continue
            node = nodes[owner]
            if not _ancestors_valid(node, nodes):
                return None, _refusal(
                    ONE_TO_MANY_UNSUPPORTED,
                    name,
                    f"{agg_sql} reads {node['alias']}, which sits under a join of a different cardinality. A "
                    f"one_to_many join can only have one_to_many joins below it, and a many_to_one join only "
                    f"many_to_one joins.",
                    f"Create a view with {_short(node['table'])} as source.",
                )
            if node["direction"] == ONE_TO_MANY:
                if not one_to_many_ok():
                    return None, _refusal(
                        ONE_TO_MANY_UNSUPPORTED,
                        name,
                        f"{agg_sql} reads {_short(node['table'])} through a one_to_many join, which this SQL "
                        f"warehouse does not support (DBR 18.1 or later is required).",
                        f"Create a view with {_short(node['table'])} as source, or run it on a SQL warehouse "
                        f"with DBR 18.1 or later.",
                    )
                grains.append((node["alias"], node["path"]))
                continue
            # many_to_one lookup: a repeated source row repeats the lookup row.
            if not _idempotent_aggregate(agg):
                return None, _refusal(
                    FAN_OUT_MEASURE,
                    name,
                    f"{agg_sql} is at the {_short(node['table'])} grain, but source {_short(source)} repeats "
                    f"each {_short(node['table'])} row, so it would be counted once per {_short(source)} row. "
                    f"Create a view with {_short(node['table'])} as source.",
                    f"Create a view with {_short(node['table'])} as source.",
                )
            grains.append((node["alias"], node["path"]))
    if not grains:
        return (SOURCE, SOURCE), None
    distinct = sorted(set(grains))
    if len(distinct) == 1:
        return distinct[0], None
    return ("mixed", " + ".join(sorted({path for _, path in distinct}))), None


def _idempotent_aggregate(agg: exp.Expr) -> bool:
    """MIN, MAX and COUNT(DISTINCT): the aggregate's value does not change when source rows repeat."""
    if isinstance(agg, IDEMPOTENT_ON_LOOKUP):
        return True
    return isinstance(agg, exp.Count) and isinstance(agg.this, exp.Distinct)


def _refusal(code: str, name: str, reason: str, hint: str) -> Dict[str, Any]:
    return {"code": code, "field": name, "reason": reason, "hint": hint}


def _dimension_refusal(
    expr_text: str,
    *,
    source: str,
    owners: _Owners,
    nodes: Dict[str, Dict[str, Any]],
    name: str,
) -> Tuple[Optional[Tuple[str, str]], Optional[Dict[str, Any]]]:
    try:
        tree = parse_one(expr_text, read=DATABRICKS_SQL_DIALECT)
    except Exception:  # noqa: BLE001 - sqlglot raises more than ParseError on unusual SQL; the caller falls back
        return (SOURCE, SOURCE), None
    grains: Set[Tuple[str, str]] = set()
    for col in tree.find_all(exp.Column):
        qualifier, column = _column_parts(col)
        owner = owners.owner(qualifier, column)
        if owner == "?":
            return None, _refusal(
                AMBIGUOUS_OWNER,
                name,
                f"column {column} exists in more than one joined table, so the dimension's table cannot be told apart",
                "Qualify the column with its table alias in the source query.",
            )
        if owner == SOURCE:
            grains.add((SOURCE, SOURCE))
            continue
        node = nodes[owner]
        if not _ancestors_valid(node, nodes):
            return None, _refusal(
                ONE_TO_MANY_UNSUPPORTED,
                name,
                f"dimension {name} reads {node['alias']}, which sits under a join of a different cardinality.",
                f"Create a view with {_short(node['table'])} as source.",
            )
        if node["direction"] == ONE_TO_MANY:
            return None, _refusal(
                FAN_OUT_DIMENSION,
                name,
                f"dimension {name} reads {_short(node['table'])}, a one_to_many join. A dimension cannot "
                f"reference a one_to_many join, because it would repeat the source rows.",
                f"Create a view with {_short(node['table'])} as source.",
            )
        grains.add((node["alias"], node["path"]))
    if not grains:
        return (SOURCE, SOURCE), None
    if len(grains) > 1:
        return ("mixed", " + ".join(sorted({path for _, path in grains}))), None
    return next(iter(grains)), None


def apply_grain_rules(
    skeleton: Dict[str, Any],
    *,
    primary_source: str,
    directions: Dict[str, str],
    catalog_columns: Optional[Dict[str, set]],
    one_to_many_supported: Callable[[], bool],
    alias_to_fqn: Optional[Callable[[str], Optional[str]]] = None,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Refuse the fields the candidate source cannot serve; annotate the kept ones with owner and grain.

    Returns (skeleton, refusals). Kept dimensions and measures get ``_owner_table`` and ``_grain`` (``source``
    or the dotted join path, ``mixed`` when one measure reads several). Refused fields are removed. one_to_many
    joins that no kept field reads are removed with their subtree, and kept ones get ``cardinality``.
    """
    joins = list(skeleton.get("joins") or [])
    nodes = build_join_nodes(joins, directions)
    owners = _Owners(primary_source, nodes, catalog_columns, alias_to_fqn)
    refusals: List[Dict[str, Any]] = []
    capability: Dict[str, bool] = {}

    def _supported() -> bool:
        if "value" not in capability:
            capability["value"] = bool(one_to_many_supported())
        return capability["value"]

    referenced: Set[str] = set()
    kept_dims: List[Dict[str, Any]] = []
    for item in skeleton.get("dimensions") or []:
        grain, refusal = _dimension_refusal(
            str(item.get("expr") or ""),
            source=primary_source,
            owners=owners,
            nodes=nodes,
            name=str(item.get("name") or ""),
        )
        if refusal is not None:
            refusals.append({**refusal, "kind": "dimension", "token": item.get("_token")})
            continue
        _annotate(item, cast(Tuple[str, str], grain), primary_source, nodes)
        referenced.update(_alias_chain(cast(Tuple[str, str], grain), nodes))
        kept_dims.append(item)

    kept_measures: List[Dict[str, Any]] = []
    refused_names: Dict[str, str] = {}
    for item in skeleton.get("measures") or []:
        if item.get("_composed"):
            kept_measures.append(item)
            continue
        grain, refusal = _measure_refusal(
            str(item.get("expr") or ""),
            source=primary_source,
            owners=owners,
            nodes=nodes,
            one_to_many_ok=_supported,
            name=str(item.get("name") or ""),
        )
        if refusal is not None:
            refusals.append({**refusal, "kind": "measure", "token": item.get("_token")})
            refused_names[str(item.get("name") or "").lower()] = refusal["code"]
            continue
        _annotate(item, cast(Tuple[str, str], grain), primary_source, nodes)
        referenced.update(_alias_chain(cast(Tuple[str, str], grain), nodes))
        kept_measures.append(item)

    # A composed measure stays only while every component it reads is a kept measure.
    final_measures: List[Dict[str, Any]] = []
    for item in kept_measures:
        if item.get("_composed"):
            refs = re.findall(r"MEASURE\(\s*`?([^)`]+)`?\s*\)", str(item.get("expr") or ""))
            broken = [r for r in refs if r.strip().lower() in refused_names]
            if broken:
                code = refused_names[broken[0].strip().lower()]
                refusals.append(
                    _refusal(
                        code,
                        str(item.get("name") or ""),
                        f"{item.get('name')} is a ratio of measures that include {broken[0]}, which was refused. "
                        f"A ratio without its component would be wrong.",
                        "Fix the component measure first (see its refusal), then generate again.",
                    )
                    | {"kind": "measure", "token": item.get("_token")}
                )
                continue
            _annotate_composed(item, kept_measures, nodes, primary_source)
        final_measures.append(item)

    # Drop one_to_many joins nothing reads, and every hop that is not valid, with their subtrees.
    dropped: Set[str] = set()
    for alias, node in nodes.items():
        if not _ancestors_valid(node, nodes):
            dropped.add(alias)
        elif node["direction"] == ONE_TO_MANY and alias not in referenced:
            dropped.add(alias)
    changed = True
    while changed:  # a dropped hop takes its children with it
        changed = False
        for alias, node in nodes.items():
            if alias not in dropped and node["parent"] in dropped:
                dropped.add(alias)
                changed = True
    new_joins: List[Dict[str, Any]] = []
    for join in joins:
        alias = str(join.get("name") or "").strip().lower()
        if alias in dropped:
            continue
        join = dict(join)
        node = cast(Dict[str, Any], nodes.get(alias))
        if node and node["direction"] == ONE_TO_MANY:
            join["cardinality"] = ONE_TO_MANY
        new_joins.append(join)

    skeleton["dimensions"] = kept_dims
    skeleton["measures"] = final_measures
    if new_joins:
        skeleton["joins"] = new_joins
    else:
        skeleton.pop("joins", None)
    return skeleton, refusals


def _alias_chain(grain: Tuple[str, str], nodes: Dict[str, Dict[str, Any]]) -> List[str]:
    """Join aliases on the path of a grain (the owner and every hop above it)."""
    _owner, path = grain
    out: List[str] = []
    for part in path.split(" + "):
        if part == SOURCE:
            continue
        node = next((n for n in nodes.values() if n["path"] == part), None)
        while node is not None:
            out.append(node["alias"].lower())
            node = nodes.get(node["parent"]) if node["parent"] != SOURCE else None
    return out


def _annotate(
    item: Dict[str, Any], grain: Tuple[str, str], primary_source: str, nodes: Dict[str, Dict[str, Any]]
) -> None:
    owner, path = grain
    if owner == SOURCE:
        item["_owner_table"] = primary_source
        item["_grain"] = SOURCE
    elif owner == "mixed":
        item["_owner_table"] = "mixed"
        item["_grain"] = path
    else:
        item["_owner_table"] = nodes[owner]["table"]
        item["_grain"] = path


def _annotate_composed(
    item: Dict[str, Any],
    measures: List[Dict[str, Any]],
    nodes: Dict[str, Dict[str, Any]],
    primary_source: str,
) -> None:
    """A ratio's grain is the grain of its components when they agree, else ``mixed``."""
    refs = {r.strip().lower() for r in re.findall(r"MEASURE\(\s*`?([^)`]+)`?\s*\)", str(item.get("expr") or ""))}
    grains = {
        str(m.get("_grain")) for m in measures if str(m.get("name") or "").lower() in refs and not m.get("_composed")
    }
    if len(grains) == 1:
        grain = next(iter(grains))
        owner = next(
            (m.get("_owner_table") for m in measures if str(m.get("_grain")) == grain and m.get("_owner_table")),
            primary_source,
        )
        item["_owner_table"] = owner
        item["_grain"] = grain
    else:
        item["_owner_table"] = "mixed"
        item["_grain"] = "mixed"


def member_grain_inputs(members: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Per member pattern: weight and the canonical dimensions, filters and measures it needs.

    ``servable`` is False for a HAVING predicate or a member with no aggregate measure. The weight is
    frequency x average duration, the weight the materialization planner uses.
    """
    out: List[Dict[str, Any]] = []
    for member in members:
        features = [str(f) for f in (member.get("features") or [])]
        weight = float(member.get("frequency") or 0) * max(float(member.get("avg_duration_sec") or 0.0), 0.001)
        dims = {canon_token(f[len("G:dim(") : -1]) for f in features if f.startswith("G:dim(")}
        filters: Set[str] = set()
        measures: Set[str] = set()
        for feat in features:
            if feat.startswith("P:where("):
                inner = _strip_identifier_quotes(feat[len("P:where(") :].rstrip(")"))
                match = _WHERE_COLUMN_RE.match(inner)
                if match:
                    filters.add(canon_token(match.group(1).rsplit(".", 1)[-1]))
            elif feat.startswith("A:func("):
                measures.add(canon_token(feat[len("A:func(") : -1]))
            elif feat.startswith("C:compose("):
                parsed = parse_composed_feature(feat)
                if parsed:
                    measures.update(canon_token(c) for c in parsed[1])
        servable = not any(f.startswith("P:having(") for f in features) and bool(measures)
        out.append(
            {
                "pattern_id": member.get("pattern_id"),
                "weight": weight,
                "dimensions": sorted(dims),
                "filters": sorted(filters),
                "measures": sorted(measures),
                "servable": servable,
            }
        )
    return out


def servable_impact(member_grains: Sequence[Dict[str, Any]], skeleton: Dict[str, Any]) -> float:
    """Total weight of the member patterns whose dimensions, filters and measures are all kept in the skeleton."""
    kept_dims: Set[str] = set()
    for item in skeleton.get("dimensions") or []:
        token = str(item.get("_token") or "")
        kept_dims.add(canon_token(token))
        kept_dims.add(canon_token(token.rsplit(".", 1)[-1]))
    kept_measures: Set[str] = {
        canon_token(item.get("_token")) for item in skeleton.get("measures") or [] if not item.get("_composed")
    }
    total = 0.0
    for member in member_grains:
        if not member.get("servable"):
            continue
        if not set(member.get("dimensions") or ()) <= kept_dims:
            continue
        if not set(member.get("filters") or ()) <= kept_dims:
            continue
        if not set(member.get("measures") or ()) <= kept_measures:
            continue
        total += float(member.get("weight") or 0.0)
    return total


def has_one_to_many(skeleton_or_doc: Dict[str, Any]) -> bool:
    """True when any join hop (nested included) declares ``cardinality: one_to_many``."""
    stack = list(skeleton_or_doc.get("joins") or [])
    while stack:
        join = stack.pop()
        if isinstance(join, dict):
            if str(join.get("cardinality") or "").lower() == ONE_TO_MANY:
                return True
            stack.extend(join.get("joins") or [])
    return False
