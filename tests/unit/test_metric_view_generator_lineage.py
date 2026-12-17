"""Tests for metric_view_generator lineage-aware expression handling."""

import pytest

from src.metric_view_generator import (
    _build_skeleton,
    _dim_to_expr,
    _measure_to_expr,
    _merge_llm_labels,
    build_compile_probe_sql,
)


def test_dim_to_expr_uses_derived_expressions():
    derived = {"cat.sch.t.x+cat.sch.t.y": "CONCAT(x, '_', y)"}
    result = _dim_to_expr("cat.sch.t.x+cat.sch.t.y", derived)
    assert result == "CONCAT(x, '_', y)"


def test_dim_to_expr_strips_table_prefix():
    result = _dim_to_expr("cat.sch.orders.region", {})
    assert result == "region"


def test_dim_to_expr_passthrough_bare_name():
    result = _dim_to_expr("region", {})
    assert result == "region"


def test_measure_to_expr_with_derived():
    derived = {"cat.sch.t.amount": "CAST(raw_amount AS DOUBLE)"}
    result = _measure_to_expr("SUM,cat.sch.t.amount", derived)
    assert "CAST(raw_amount AS DOUBLE)" in result
    assert result.startswith("SUM(")


def test_measure_to_expr_count_star():
    result = _measure_to_expr("COUNT,*", {})
    assert result == "COUNT(1)"


def test_measure_to_expr_countif_star_uses_count_if():
    """Databricks exposes count_if(boolean), not COUNTIF."""
    result = _measure_to_expr("COUNTIF,*", {})
    assert result == "count_if(TRUE)"


def test_measure_to_expr_countif_column_uses_is_not_null():
    result = _measure_to_expr("COUNTIF,spilled_local_bytes", {})
    assert result == "count_if(spilled_local_bytes IS NOT NULL)"


def test_measure_to_expr_simple():
    result = _measure_to_expr("SUM,cat.sch.orders.amount", {})
    assert result == "SUM(amount)"


def test_measure_to_expr_rejects_multi_arg_sum():
    with pytest.raises(ValueError):
        _measure_to_expr("SUM,cat.sch.orders.amount,cat.sch.orders.tax", {})


def test_build_compile_probe_sql_batches_all_exprs():
    doc = {
        "source": "cat.sch.orders",
        "dimensions": [
            {"name": "region", "expr": "region"},
            {"name": "period", "expr": "DATE_TRUNC('month', order_date)"},
        ],
        "measures": [
            {"name": "total_amount", "expr": "SUM(amount)"},
            {"name": "order_count", "expr": "COUNT(1)"},
        ],
    }
    sql = build_compile_probe_sql(doc)
    assert sql is not None
    assert "WHERE 1=0" in sql
    # All 4 expressions should be in a single SELECT
    assert "region" in sql
    assert "SUM(amount)" in sql
    assert "COUNT(1)" in sql
    assert "DATE_TRUNC" in sql
    assert "GROUP BY 1, 2" in sql
    # Should be a single statement, not multiple
    assert sql.count("SELECT") == 2  # outer + inner


def test_build_compile_probe_sql_with_joins():
    doc = {
        "source": "cat.sch.orders",
        "joins": [{"name": "customers", "source": "cat.sch.customers", "on": "source.cust_id = customers.id"}],
        "dimensions": [{"name": "name", "expr": "customers.name"}],
        "measures": [{"name": "total", "expr": "SUM(amount)"}],
    }
    sql = build_compile_probe_sql(doc)
    assert sql is not None
    assert "LEFT JOIN cat.sch.customers" in sql


def test_build_compile_probe_sql_returns_none_for_bad_source():
    doc = {"source": None, "dimensions": [], "measures": []}
    assert build_compile_probe_sql(doc) is None


def test_merge_llm_labels_does_not_change_expressions():
    skeleton = {
        "dimensions": [{"name": "region", "expr": "region"}],
        "measures": [{"name": "total", "expr": "SUM(amount)"}],
    }
    llm_result = {
        "comment": "Revenue by region",
        "dimensions": [{"name": "region", "display_name": "Sales Region", "expr": "WRONG_EXPR"}],
        "measures": [{"name": "total", "display_name": "Total Revenue", "expr": "WRONG_EXPR"}],
    }
    merged = _merge_llm_labels(skeleton, llm_result)
    # Expressions must be unchanged
    assert merged["dimensions"][0]["expr"] == "region"
    assert merged["measures"][0]["expr"] == "SUM(amount)"
    # Labels should be applied
    assert merged["dimensions"][0]["display_name"] == "Sales Region"
    assert merged["measures"][0]["display_name"] == "Total Revenue"
    assert merged.get("comment") == "Revenue by region"


def test_build_skeleton_uses_derived_expressions():
    derived = {"cat.sch.t.a+cat.sch.t.b": "CONCAT(a, '_', b)"}
    skeleton = _build_skeleton(
        primary_source="cat.sch.t",
        spine_joins=[],
        spine_dims=["cat.sch.t.a+cat.sch.t.b"],
        spine_measures=["SUM,cat.sch.t.amount"],
        derived_expressions=derived,
        comment="test",
    )
    dim_exprs = [d["expr"] for d in skeleton["dimensions"]]
    assert "CONCAT(a, '_', b)" in dim_exprs


def test_build_skeleton_prefers_expression_ast_over_string():
    """When expression_asts has an AST node, it should generate SQL from it."""
    from sqlglot import parse_one

    ast_node = parse_one("CONCAT(a, '_', b)", dialect="databricks")
    expression_asts = {"my_token": ast_node}
    derived = {"my_token": "WRONG_STRING_FALLBACK"}

    skeleton = _build_skeleton(
        primary_source="cat.sch.t",
        spine_joins=[],
        spine_dims=["my_token"],
        spine_measures=[],
        derived_expressions=derived,
        comment="test",
        expression_asts=expression_asts,
    )
    dim_expr = skeleton["dimensions"][0]["expr"]
    # AST-generated SQL should be used, not the string fallback
    assert "CONCAT" in dim_expr.upper()
    assert "WRONG" not in dim_expr


def test_expression_ast_populated_for_derived_cte_column():
    """Derived CTE columns should have expression_ast populated in SPJGProfile."""
    from src.ast_parser import parse_query
    from src.spjg_extractor import extract_spjg

    sql = """
    WITH q AS (SELECT CONCAT(a, '_', b) AS group_key FROM cat.sch.t)
    SELECT group_key, COUNT(*) AS cnt FROM q GROUP BY group_key
    """
    prof = extract_spjg(parse_query(sql))
    # expression_asts should be non-empty for derived columns
    assert prof.expression_asts, f"expression_asts empty; derived_expressions={prof.derived_expressions}"


# ---- Current metric view spec: names, agent metadata, materialization guards ----


def test_build_skeleton_names_are_unique_across_fields_and_measures_ignoring_case():
    from src.metric_view_generator import _build_skeleton as build

    doc = build(
        primary_source="main.sales.orders",
        spine_joins=[],
        spine_dims=["o.region", "r.region", "count_1"],
        spine_measures=["COUNT,*"],
        derived_expressions={},
        comment="test",
    )
    names = [d["name"] for d in doc["dimensions"]] + [m["name"] for m in doc["measures"]]
    assert len({n.lower() for n in names}) == len(names), names


def test_merge_llm_labels_adds_synonyms_and_comments_within_spec_limits():
    skeleton = {
        "dimensions": [{"name": "region", "expr": "region"}],
        "measures": [{"name": "total", "expr": "SUM(amount)"}],
    }
    llm_result = {
        "dimensions": [
            {
                "name": "region",
                "display_name": "R" * 300,
                "comment": "  Sales   region of the order ",
                "synonyms": ["area", "Area", "region", "", "territory"] + [f"s{i}" for i in range(20)],
            }
        ],
        "measures": [{"name": "total", "display_name": "Total Revenue", "synonyms": "not a list"}],
    }
    merged = _merge_llm_labels(skeleton, llm_result)
    dim = merged["dimensions"][0]
    assert len(dim["display_name"]) == 255
    assert dim["comment"] == "Sales region of the order"
    assert dim["synonyms"][:2] == ["area", "territory"]
    assert len(dim["synonyms"]) == 10
    assert "synonyms" not in merged["measures"][0]
    assert merged["measures"][0]["expr"] == "SUM(amount)"


def test_materialization_is_blocked_by_parameters_and_invoker_dependent_expressions():
    from src.metric_view_generator import (
        create_sql_with_materialization,
        materialization_blocked_reason,
        render_with_materialization,
    )

    base = {
        "version": 1.1,
        "source": "main.sales.orders",
        "dimensions": [{"name": "region", "expr": "region"}],
        "measures": [{"name": "total", "expr": "SUM(amount)"}],
    }
    assert materialization_blocked_reason(base) is None
    assert "parameters" in materialization_blocked_reason(
        {**base, "parameters": [{"name": "d", "data_type": "double"}]}
    )
    assert "current_user" in materialization_blocked_reason({**base, "filter": "owner = current_user()"})
    nested = {
        **base,
        "joins": [
            {
                "name": "c",
                "source": "main.sales.customer",
                "on": "source.k = c.k",
                "joins": [{"name": "n", "source": "main.sales.nation", "on": "c.nk = n.nk AND is_member('admins')"}],
            }
        ],
    }
    assert "is_member" in materialization_blocked_reason(nested)

    block = {
        "mode": "relaxed",
        "schedule": "every 6 hours",
        "materialized_views": [{"name": "g1", "type": "aggregated", "dimensions": ["region"], "measures": ["total"]}],
    }
    yaml_ok, _ = render_with_materialization(base, "main.mv.sales", block)
    assert "materialization:" in yaml_ok
    yaml_blocked, sql_blocked = render_with_materialization(
        {**base, "filter": "owner = current_user()"}, "main.mv.sales", block
    )
    assert "materialization:" not in yaml_blocked
    assert "materialization:" not in create_sql_with_materialization(sql_blocked, block)
