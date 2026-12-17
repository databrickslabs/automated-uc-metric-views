"""Worker-side statement parsing for the discovery parse UDF (app/notebooks/run_discovery.py).

The UDF runs in executor Python processes. Those processes do not inherit the driver's measure token key, so
every entry point here installs the key it is handed before any token is computed. The notebook UDF is a thin
wrapper around ``parse_statement_batch`` so the behaviour can be unit tested.

Failure policy:
- a statement that fails to parse is recorded as ``parse_method="error"`` (the per-statement fallback);
- a configuration error (``MeasureTokenKeyMissing``) is never recorded as a parse error. It is re-raised so the
  run fails loudly instead of silently dropping whole pattern families;
- the run as a whole fails when too many statements fail to parse (``check_parse_error_rate``).
"""

from __future__ import annotations

import gc
import hashlib
import json
import warnings
from typing import Any, Dict, Iterable, List, Mapping, Optional

from .measure_tokens import MeasureTokenKeyMissing, clear_measure_token_key, set_measure_token_key

# Fail the discovery run when more than this share of executed statements fail to parse.
PARSE_ERROR_RATE_LIMIT = 0.20

PARSE_RESULT_COLUMNS = (
    "fingerprint",
    "features_json",
    "complexity",
    "parse_method",
    "tables_json",
    "example_sql",
    "derived_expressions_json",
    "resolution_quality",
    "source_objects_json",
    "source_object_status",
    "metric_view_source_eligible",
    "invalid_source_objects_json",
    "skipped_source_objects_json",
    "skip_namespace_match",
    "metric_view_compatible",
    "unsupported_reason",
)


class ParseErrorRateExceeded(RuntimeError):
    """Raised at run level when the parse failure share is above PARSE_ERROR_RATE_LIMIT."""


def parse_error_rate(error_count: Any, total_count: Any) -> float:
    """Share of statements that failed to parse. An empty input has a rate of 0.0."""
    total = int(total_count or 0)
    if total <= 0:
        return 0.0
    return int(error_count or 0) / total


def check_parse_error_rate(error_count: Any, total_count: Any, limit: float = PARSE_ERROR_RATE_LIMIT) -> float:
    """Return the parse error rate, or raise ParseErrorRateExceeded when it is above ``limit``."""
    rate = parse_error_rate(error_count, total_count)
    if rate > limit:
        raise ParseErrorRateExceeded(
            f"{int(error_count or 0)} of {int(total_count or 0)} executed statements ({rate:.1%}) failed to parse, "
            f"above the {limit:.0%} limit. Discovery stopped so patterns are not silently dropped. "
            "Check the parse_method=error statements in the discovery step metrics."
        )
    return rate


def _install_token_key(token_key: Optional[str]) -> None:
    """Install the key for this call, or clear any earlier one when no key was given."""
    if token_key:
        set_measure_token_key(token_key)
    else:
        clear_measure_token_key()


def parse_statement_batch(
    sql_values: Iterable[Any],
    *,
    token_key: Optional[str],
    schema_map: Optional[Mapping[str, Iterable[str]]] = None,
    table_type_map: Optional[Mapping[str, str]] = None,
    default_catalog: str = "",
    default_schema: str = "",
    skip_catalog: str = "",
    skip_schema: str = "",
    gc_batch: bool = False,
):
    """Parse and extract one batch of statements. Returns a pandas DataFrame with PARSE_RESULT_COLUMNS."""
    _install_token_key(token_key)

    import pandas as pd

    warnings.filterwarnings("ignore", message=".*INITCAP.*")
    warnings.filterwarnings("ignore", message=".*sqlglot.*")

    from .ast_parser import parse_query
    from .schema_provider import DictSchemaProvider
    from .source_object_metadata import (
        NO_SOURCE_OBJECTS as _NO_SOURCE_OBJECTS,
    )
    from .source_object_metadata import (
        UNKNOWN_SOURCE_OBJECT as _UNKNOWN_SOURCE_OBJECT,
    )
    from .source_object_metadata import (
        classify_source_objects as _classify_source_objects,
    )
    from .source_object_metadata import (
        extract_source_objects_from_features as _extract_source_objects_from_features,
    )
    from .source_object_metadata import (
        normalize_source_object_fqn as _normalize_source_object_fqn,
    )
    from .source_object_metadata import (
        split_source_objects_by_scope as _split_source_objects_by_scope,
    )
    from .source_object_metadata import (
        split_source_objects_by_skip_scope as _split_source_objects_by_skip_scope,
    )
    from .spjg_extractor import extract_spjg

    _prov = None
    if schema_map:
        _prov = DictSchemaProvider({k: set(v) for k, v in schema_map.items()})

    columns: Dict[str, List[Any]] = {name: [] for name in PARSE_RESULT_COLUMNS}

    def _append_error(sql: Any) -> None:
        columns["fingerprint"].append(hashlib.sha256((sql or "").encode()).hexdigest())
        columns["features_json"].append("[]")
        columns["complexity"].append(1.0)
        columns["parse_method"].append("error")
        columns["tables_json"].append("[]")
        columns["example_sql"].append(sql[:2000] if sql else "")
        columns["derived_expressions_json"].append("{}")
        columns["resolution_quality"].append(0.0)
        columns["source_objects_json"].append("[]")
        columns["source_object_status"].append(_NO_SOURCE_OBJECTS)
        columns["metric_view_source_eligible"].append(False)
        columns["invalid_source_objects_json"].append('{"non_base":[],"unknown":[]}')
        columns["skipped_source_objects_json"].append("[]")
        columns["skip_namespace_match"].append(False)
        columns["metric_view_compatible"].append(True)
        columns["unsupported_reason"].append(None)

    for sql in sql_values:
        try:
            parsed = parse_query(sql, schema_provider=_prov) if _prov else parse_query(sql)
            profile = extract_spjg(parsed)
            fv = sorted(profile.feature_vector)
            source_objects = _extract_source_objects_from_features(fv)
            if not source_objects and parsed.lineage_graph is not None:
                source_objects = sorted(
                    {
                        _normalize_source_object_fqn(src)
                        for src in (parsed.lineage_graph.source_tables or ())
                        if _normalize_source_object_fqn(src).count(".") >= 2
                    }
                )
            source_meta = _classify_source_objects(source_objects, table_type_map)
            _in_scope_source_objects, out_of_scope_source_objects = _split_source_objects_by_scope(
                source_objects,
                default_catalog=default_catalog,
                default_schema=default_schema,
            )
            if out_of_scope_source_objects:
                source_meta = dict(source_meta)
                source_meta["source_objects"] = sorted(
                    set(source_meta.get("source_objects") or []) | set(out_of_scope_source_objects)
                )
                source_meta["unknown_source_objects"] = sorted(
                    set(source_meta.get("unknown_source_objects") or []) | set(out_of_scope_source_objects)
                )
                if not source_meta.get("non_base_source_objects"):
                    source_meta["status"] = _UNKNOWN_SOURCE_OBJECT
                source_meta["metric_view_source_eligible"] = False
            skipped_source_objects, _retained_source_objects = _split_source_objects_by_skip_scope(
                source_meta.get("source_objects") or [],
                skip_catalog=skip_catalog,
                skip_schema=skip_schema,
            )
            columns["fingerprint"].append(hashlib.sha256("|".join(fv).encode()).hexdigest())
            columns["features_json"].append(json.dumps(fv))
            columns["complexity"].append(float(profile.complexity_score))
            columns["parse_method"].append(parsed.parse_method)
            columns["tables_json"].append(json.dumps(parsed.tables))
            columns["example_sql"].append(sql[:2000] if sql else "")
            columns["derived_expressions_json"].append(json.dumps(dict(profile.derived_expressions)))
            columns["resolution_quality"].append(
                float(parsed.lineage_graph.resolution_quality) if parsed.lineage_graph is not None else 0.0
            )
            columns["source_objects_json"].append(json.dumps(source_meta["source_objects"]))
            columns["source_object_status"].append(
                source_meta["status"] if source_meta["status"] != _NO_SOURCE_OBJECTS else _NO_SOURCE_OBJECTS
            )
            columns["metric_view_source_eligible"].append(bool(source_meta.get("metric_view_source_eligible")))
            columns["invalid_source_objects_json"].append(
                json.dumps(
                    {
                        "non_base": source_meta["non_base_source_objects"],
                        "unknown": source_meta["unknown_source_objects"],
                    }
                )
            )
            columns["skipped_source_objects_json"].append(json.dumps(skipped_source_objects))
            columns["skip_namespace_match"].append(bool(skipped_source_objects))
            columns["metric_view_compatible"].append(bool(profile.metric_view_compatible))
            columns["unsupported_reason"].append(profile.unsupported_reason or None)
        except MeasureTokenKeyMissing:
            # Configuration error, not a bad statement: never recorded as a parse failure.
            raise
        except Exception:  # noqa: BLE001 - a statement that fails to parse is counted as a parse failure
            _append_error(sql)

    if gc_batch:
        gc.collect()

    return pd.DataFrame(columns)
