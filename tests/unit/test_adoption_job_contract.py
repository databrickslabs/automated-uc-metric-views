"""Static contract checks for the two job notebooks, the Impact cache marker and the example_sql routes.

The notebooks need Spark, dbutils and a Lakebase connection, so these tests read their source. Each test
pins one of the decisions behind the adoption and discovery jobs (error text, read gate, pins, grants).
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from src.adoption import (
    CACHE_RUNNING_STATUS,
    IMPACT_CACHE_KEY,
    IMPACT_PERIOD_DAYS,
    mark_impact_cache_stale_sql,
)

REPO = Path(__file__).resolve().parents[2]
DISCOVERY = (REPO / "app/notebooks/run_discovery.py").read_text()
ADOPTION = (REPO / "app/notebooks/refresh_mv_adoption.py").read_text()
REQUIREMENTS = (REPO / "app/requirements.txt").read_text()


def _requirement_pin(name: str) -> str | None:
    match = re.search(rf"^{re.escape(name)}==([^\s#]+)", REQUIREMENTS, re.M)
    return match.group(1) if match else None


def _first_pip_line(text: str) -> str:
    match = re.search(r"^# MAGIC %pip install (.+)$", text, re.M)
    assert match, "notebook has no %pip install line"
    return match.group(1)


# ---------------------------------------------------------------------------
# Stored error text is generic, the detail is logged under an error_id
# ---------------------------------------------------------------------------


def _discovery_except_block() -> str:
    start = DISCOVERY.index("except Exception as e:\n    # Lakebase rows are read by the app")
    return DISCOVERY[start : DISCOVERY.index("raise\n", start)]


def test_discovery_failure_stores_generic_reason_not_raw_error_text():
    block = _discovery_except_block()
    assert 'failure_reason("pipeline failed", e, context=' in block
    assert "fail_step(_stored_reason)" in block
    assert '{"error": _stored_reason}' in block
    assert "str(e)" not in block
    assert "fail_step(str(" not in DISCOVERY
    assert '"error": str(' not in DISCOVERY


def test_notebooks_store_no_raw_exception_text_in_lakebase_state():
    for text in (DISCOVERY, ADOPTION):
        # Any exception text written to a state row goes through failure_reason, never str(exc) in an SQL param.
        for match in re.finditer(r"lb_exec\((?:.|\n)*?\)\n", text):
            call = match.group(0)
            assert not re.search(r"str\((e|ex|err|exc|\w+_err)\)", call), call


def test_failure_reason_returns_generic_text_and_an_error_id():
    from src.failure_reasons import failure_reason

    reason = failure_reason("pipeline failed", RuntimeError("secret literal 'alice@example.com'"), context="test")
    assert reason.startswith("pipeline failed (error_id ")
    assert "alice@example.com" not in reason


# ---------------------------------------------------------------------------
# sqlglot in both notebooks is pinned to the app requirement; other packages are compatible
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("text", [DISCOVERY, ADOPTION], ids=["discovery", "adoption"])
def test_notebook_sqlglot_pin_equals_requirements_pin(text):
    pin = _requirement_pin("sqlglot")
    assert pin == "30.23.0"
    match = re.search(r"sqlglot==([^\s\"]+)", _first_pip_line(text))
    assert match and match.group(1) == pin


def test_notebook_pip_specs_are_compatible_with_requirements():
    line = _first_pip_line(DISCOVERY)
    assert _first_pip_line(ADOPTION) == line
    assert "psycopg2-binary==2.9.10" in line  # requirements: psycopg2-binary>=2.9.0
    assert '"requests>=2.31.0"' in line  # requirements: requests>=2.31.0
    assert '"databricks-sdk>=0.81.0"' in line  # requirements: databricks-sdk>=0.81.0


# ---------------------------------------------------------------------------
# Wiring in the adoption notebook
# ---------------------------------------------------------------------------


def test_adoption_explain_is_gated_by_the_same_read_check():
    assert "reads_only_sources(text, explain_allowed)" in ADOPTION
    assert "is_single_read_query(text)" in ADOPTION
    assert "views[name][\"mv_name\"]" in ADOPTION


def test_adoption_revalidation_uses_the_mismatch_record_and_usage_state_gets_its_timestamp():
    assert "revalidation_record(" in ADOPTION
    assert "mismatch_at=(reval or {}).get(\"mismatch_at\")" in ADOPTION


def test_adoption_has_an_app_name_widget_and_no_direct_app_reference():
    assert 'dbutils.widgets.text("app_name", "")' in ADOPTION
    assert "apps.get(name=app_name)" in ADOPTION


# ---------------------------------------------------------------------------
# The masked-text check counts masked rows inside the same filtered window as the mining query
# ---------------------------------------------------------------------------


def test_masked_text_check_uses_the_mining_filters():
    start = DISCOVERY.index("masked_rows = int(")
    block = DISCOVERY[start : DISCOVERY.index(".limit(1)", start)]
    for needle in (
        "statement_type",
        "execution_status",
        "compute.type",
        "start_time",
        "total_duration_ms",
        "<REDACTED>",
    ):
        assert needle in block, needle


# ---------------------------------------------------------------------------
# Consumer hashes are keyed with a per-deployment key that the app never returns
# ---------------------------------------------------------------------------


def test_discovery_creates_the_consumer_key_once_and_passes_it_to_the_profile():
    assert "'consumer_hash_key', %s, NOW(), 'job') ON CONFLICT (key) DO NOTHING" in DISCOVERY
    assert "consumer_key=_consumer_hash_key" in DISCOVERY


def test_consumer_key_is_not_an_editable_setting():
    settings = (REPO / "app/backend/routes/settings.py").read_text()
    assert "consumer_hash_key" not in settings
    discovery_params = (REPO / "app/backend/discovery_job_params.py").read_text()
    assert "consumer_hash_key" not in discovery_params


# ---------------------------------------------------------------------------
# Discovery: schema creation, output parameters, self-exclusion
# ---------------------------------------------------------------------------


def test_discovery_creates_the_schema_only_when_missing():
    assert "CREATE SCHEMA IF NOT EXISTS" not in DISCOVERY
    assert "SHOW SCHEMAS IN" in DISCOVERY


def test_discovery_validates_output_parameters_at_start():
    assert 'output_catalog = _validate_uc_ident(_widget("output_catalog"), "output_catalog")' in DISCOVERY
    assert 'output_schema = _validate_uc_ident(_widget("output_schema"), "output_schema")' in DISCOVERY


def test_discovery_mining_excludes_statements_by_job_id_and_identity_only_for_service_principals():
    # Statements of this job and of the adoption job are dropped by job id (NULL-safe, digits only).
    assert 'dbutils.widgets.text("self_job_id", "")' in DISCOVERY
    assert 'F.col("query_source.job_info.job_id")' in DISCOVERY
    assert "_excluded_job_ids" in DISCOVERY and "if j.isdigit()" in DISCOVERY
    assert "& _job_id_filter" in DISCOVERY
    # The job identity is a name filter only when it is a service principal. A human deployer is mined.
    assert (
        "_job_identity_lower = _job_identity.lower() if is_service_principal_identity(_job_identity) else" in DISCOVERY
    )
    assert 'F.lower(F.coalesce(F.col("executed_by"), F.lit(""))) != F.lit(_job_identity_lower)' in DISCOVERY


def test_adoption_excludes_its_own_and_the_discovery_job_by_id():
    assert 'dbutils.widgets.text("self_job_id", "")' in ADOPTION
    assert 'dbutils.widgets.text("discovery_job_id", "")' in ADOPTION
    assert "excluded_job_ids = [" in ADOPTION
    assert ADOPTION.count("excluded_job_ids=excluded_job_ids,") == 3
    assert "_job_identity_sp = _job_identity if is_service_principal_identity(_job_identity) else" in ADOPTION
    assert "[p for p in (_app_principal, _job_identity_sp) if p]" in ADOPTION


def test_discovery_hand_off_passes_only_a_service_principal_identity_by_name():
    hand_off = DISCOVERY[DISCOVERY.index("# The app passes adoption_job_id from ADOPTION_JOB_ID") :]
    assert "is_service_principal_identity(_discovery_identity)" in hand_off
    assert '"discovery_job_id": _self_job_id' in hand_off


# ---------------------------------------------------------------------------
# L-item: excluded statement ids reach the reads as a temp view, not an inline list
# ---------------------------------------------------------------------------


def test_adoption_passes_excluded_statements_as_a_temp_view():
    assert "createOrReplaceTempView(EXCLUDED_STATEMENTS_VIEW)" in ADOPTION
    assert ADOPTION.count("excluded_statement_view=EXCLUDED_STATEMENTS_VIEW") == 3
    assert "excluded_statement_ids=excluded_statement_ids" not in ADOPTION


# ---------------------------------------------------------------------------
# Impact cache marker (mirrors app/backend/cache_refresh.py and routes/impact.py)
# ---------------------------------------------------------------------------


def _backend_constant(path: str, name: str) -> str:
    text = (REPO / path).read_text()
    match = re.search(rf"^{name}\s*=\s*(.+)$", text, re.M)
    assert match, f"{name} not found in {path}"
    return ast.literal_eval(match.group(1).strip())


def test_impact_cache_constants_match_the_backend():
    assert IMPACT_CACHE_KEY == _backend_constant("app/backend/routes/impact.py", "IMPACT_CACHE_KEY")
    assert IMPACT_PERIOD_DAYS == _backend_constant("app/backend/routes/impact.py", "IMPACT_PERIOD_DAYS")
    assert CACHE_RUNNING_STATUS == _backend_constant("app/backend/cache_refresh.py", "STATUS_RUNNING")


def test_impact_cache_marker_is_the_backend_statement():
    backend = (REPO / "app/backend/cache_refresh.py").read_text()
    assert "SET refreshed_at = NOW() - INTERVAL '1 day'" in backend
    assert "WHERE cache_key = %s AND period_days = %s AND refresh_status <> %s" in backend
    sql = mark_impact_cache_stale_sql("automated_uc_metric_views")
    assert "SET refreshed_at = NOW() - INTERVAL '1 day'" in sql
    assert "WHERE cache_key = %s AND period_days = %s AND refresh_status <> %s" in sql
    assert sql.startswith("UPDATE automated_uc_metric_views.cost_overview_cache ")


def test_adoption_marks_the_impact_cache_stale_only_after_a_successful_run():
    marker = ADOPTION.index("mark_impact_cache_stale_sql(S)")
    assert ADOPTION.index("# STEP 7") < marker < ADOPTION.index("dbutils.notebook.exit(")


def test_impact_cache_marker_rejects_a_schema_that_is_not_an_identifier():
    with pytest.raises(ValueError):
        mark_impact_cache_stale_sql("x; DROP TABLE y")


# ---------------------------------------------------------------------------
# Accepted item: every backend route that reads example_sql masks it for non-admins
# ---------------------------------------------------------------------------

_ROUTE_DECORATORS = {"get", "post", "put", "delete", "patch"}
# Any of these in the route body means the SQL leaves the route masked for non-admins.
_MASKING_TOKENS = (
    "mask_sql",
    "redact_rows",
    "redact_payload",
    "_maybe_redact",
    "_for_caller",
    "_group_rows_for_caller",
)


def _example_sql_routes():
    found = []
    for path in sorted((REPO / "app/backend").rglob("*.py")):
        source = path.read_text()
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            is_route = any(
                isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute) and d.func.attr in _ROUTE_DECORATORS
                for d in node.decorator_list
            )
            if not is_route:
                continue
            body = ast.get_source_segment(source, node) or ""
            if "example_sql" in body:
                found.append((f"{path.relative_to(REPO)}:{node.name}", body))
    return found


def test_every_route_reading_example_sql_masks_it_for_non_admins():
    routes = _example_sql_routes()
    # The scan must find the known routes, or the enumeration itself is broken.
    names = {name for name, _ in routes}
    assert any(n.endswith(":list_patterns") for n in names), names
    assert any(n.endswith(":list_zero_dimension_groups") for n in names), names
    unmasked = [name for name, body in routes if not any(token in body for token in _MASKING_TOKENS)]
    assert not unmasked, f"routes that read example_sql without a masking step: {unmasked}"


def test_redaction_masks_example_sql_literals_for_non_admins():
    from src.sql_masking import mask_sql

    sql = "SELECT region FROM main.sales.orders WHERE customer_id = 424242 AND region = 'Quebec'"
    masked = mask_sql(sql)
    assert "424242" not in masked
    assert "Quebec" not in masked
    assert "main.sales.orders" in masked


# ---------------------------------------------------------------------------
# Measure tokens are keyed with a per-deployment token key the discovery job creates once
# ---------------------------------------------------------------------------


def test_discovery_creates_the_token_key_once_and_installs_it_before_mining():
    assert "'token_key', %s, NOW(), 'job') ON CONFLICT (key) DO NOTHING" in DISCOVERY
    assert "set_measure_token_key(_token_key)" in DISCOVERY
    # Workers never inherit the driver's key: the parse UDF installs its captured key before any statement is parsed.
    assert "_token_key_for_udf = _token_key" in DISCOVERY
    assert "set_measure_token_key(_token_key_for_udf)" in DISCOVERY
    assert DISCOVERY.index("set_measure_token_key(_token_key)") < DISCOVERY.index("def parse_and_extract(")
    assert DISCOVERY.index("set_measure_token_key(_token_key_for_udf)") > DISCOVERY.index("def parse_and_extract(")


def test_adoption_job_loads_the_token_key_and_fails_without_it():
    assert "WHERE key = 'token_key'" in ADOPTION
    assert "set_measure_token_key(_token_key_rows[0][\"value\"])" in ADOPTION
    assert ADOPTION.index("set_measure_token_key(") < ADOPTION.index("# STEP 1: finalized views")


def test_token_key_is_not_an_editable_setting_or_a_job_parameter():
    settings = (REPO / "app/backend/routes/settings.py").read_text()
    assert "token_key" not in settings
    discovery_params = (REPO / "app/backend/discovery_job_params.py").read_text()
    assert "'token_key'" not in discovery_params and '"token_key"' not in discovery_params


# ---------------------------------------------------------------------------
# Snippet verification: the notebook is thin glue; the guards and the cap live in src.adoption
# ---------------------------------------------------------------------------


def test_snippet_checks_go_through_the_pure_helper_with_run_equivalence_only():
    assert ADOPTION.count("verify_top_snippets(") == 1  # the call; the import line has no parenthesis
    call = ADOPTION[ADOPTION.index("verifications, new_rows = verify_top_snippets(") :]
    call = call[: call.index(")\n        except Exception as verify_err")]
    assert (
        "check=lambda original_sql, rewritten_sql: run_equivalence(spark_adapter, original_sql, rewritten_sql)" in call
    )
    assert "view_ddl=row.get(\"view_ddl\")" in call
    assert "ms.ddl AS view_ddl" in ADOPTION


def test_spark_adapter_is_built_before_the_snippet_checks_use_it():
    assert ADOPTION.count("SparkStatementAdapter(spark)") == 1
    assert ADOPTION.index("spark_adapter = SparkStatementAdapter(spark)") < ADOPTION.index("verify_top_snippets(")


def test_snippet_guards_and_the_cap_live_in_the_helper_not_the_notebook():
    import inspect

    from src.adoption import verify_top_snippets

    source = inspect.getsource(verify_top_snippets)
    assert "snippet_guard_refusal(" in source
    assert "ORIGINAL_FAN_OUT" in source and "cap" in source
    # The snippet block adds no guard of its own: it only calls the helper.
    start = ADOPTION.index("# Snippet verification (top legacy statements)")
    block = ADOPTION[start : ADOPTION.index("# STEP 5: materialization health")]
    assert "reads_only_sources(" not in block and "is_single_read_query(" not in block


def test_snippet_cache_writes_store_outcome_and_reason_only_and_never_row_values():
    assert "sample_diff" not in ADOPTION
    start = ADOPTION.index("if snippet_rows_to_cache:")
    block = ADOPTION[start : ADOPTION.index("# COMMAND ----------", start)]
    assert "(mv_status_id, sql_hash, ddl_hash, outcome, reason, verified_at)" in block
    assert "ON CONFLICT (mv_status_id, sql_hash, ddl_hash) DO UPDATE" in block
    assert "r[\"sql_hash\"], r[\"ddl_hash\"], r[\"outcome\"], r[\"reason\"], r[\"verified_at\"]" in block
    assert "data_array" not in block and ".collect()" not in block


def test_snippet_cache_table_is_guarded_in_the_job_and_read_by_view_id():
    from src.adoption import snippet_verifications_ddl

    assert "lb_exec(snippet_verifications_ddl(S))" in ADOPTION
    assert "WHERE mv_status_id = ANY(%s)" in ADOPTION
    assert "{S}.{SNIPPET_VERIFICATIONS_TABLE}" in ADOPTION  # the cache is read and written by view id
    assert snippet_verifications_ddl().startswith("CREATE TABLE IF NOT EXISTS")


def test_app_bootstrap_creates_the_snippet_cache_with_the_same_ddl_as_the_job():
    schema = (REPO / "app/backend/schema.py").read_text()
    assert "execute(snippet_verifications_ddl(S))" in schema
    assert "from src.adoption import snippet_verifications_ddl" in schema
