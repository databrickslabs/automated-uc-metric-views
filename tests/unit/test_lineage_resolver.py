"""Tests for src.lineage_resolver."""

from sqlglot import parse_one

from src.lineage_resolver import build_lineage_graph


def _g(sql: str):
    ast = parse_one(sql, dialect="databricks")
    return build_lineage_graph(ast, "test_fp")


def test_cte_passthrough_resolves_physical_column():
    sql = """
    WITH a AS (SELECT x AS gk FROM cat.sch.t)
    SELECT gk FROM a
    """
    g = _g(sql)
    assert "a.gk" in g.cte_columns or g.resolve("a.gk")
    rc = g.resolve("a.gk")
    assert rc
    assert rc[0].is_passthrough or rc[0].source_columns


def test_nested_cte():
    sql = """
    WITH b AS (SELECT z AS zz FROM cat.sch.t2),
    a AS (SELECT zz AS gk FROM b)
    SELECT gk FROM a
    """
    g = _g(sql)
    rc = g.resolve("a.gk")
    assert rc


def test_outer_output_column_registered():
    sql = "SELECT u AS outcol FROM cat.sch.users"
    g = _g(sql)
    assert "outcol" in g.output_columns or g.resolve("outcol")


def test_resolution_quality_bounded():
    sql = "SELECT 1 AS x"
    g = _g(sql)
    assert 0.0 <= g.resolution_quality <= 1.0


def test_derived_concat_expression():
    sql = """
    WITH q AS (SELECT CONCAT(a, '_', b) AS group_key FROM cat.sch.t)
    SELECT group_key FROM q
    """
    g = _g(sql)
    rc = g.resolve("q.group_key")
    assert rc
    r = rc[0]
    assert r.is_derived or r.expression
    assert r.source_columns  # should have leaf columns


def test_derived_date_trunc():
    sql = """
    WITH q AS (SELECT DATE_TRUNC('month', usage_date) AS period_key FROM cat.sch.billing)
    SELECT period_key FROM q
    """
    g = _g(sql)
    rc = g.resolve("q.period_key")
    assert rc
    r = rc[0]
    assert r.is_derived or r.expression


def test_case_expression_through_cte():
    sql = """
    WITH q AS (
        SELECT CASE WHEN status = 'active' THEN 1 ELSE 0 END AS is_active
        FROM cat.sch.users
    )
    SELECT is_active FROM q
    """
    g = _g(sql)
    rc = g.resolve("q.is_active")
    assert rc
    r = rc[0]
    assert r.is_derived or r.expression is not None


def test_aggregation_through_cte():
    sql = """
    WITH q AS (SELECT region, SUM(amount) AS total FROM cat.sch.orders GROUP BY region)
    SELECT region, total FROM q
    """
    g = _g(sql)
    rc = g.resolve("q.total")
    assert rc
    r = rc[0]
    assert r.is_aggregate or r.source_columns


def test_window_function_column():
    sql = """
    WITH q AS (
        SELECT id, RANK() OVER (ORDER BY score DESC) AS rk
        FROM cat.sch.students
    )
    SELECT id, rk FROM q
    """
    g = _g(sql)
    rc = g.resolve("q.rk")
    assert rc
    r = rc[0]
    assert r.is_window or r.is_derived


def test_multi_table_join_through_cte():
    sql = """
    WITH q AS (
        SELECT o.id, c.name
        FROM cat.sch.orders o
        JOIN cat.sch.customers c ON o.cust_id = c.id
    )
    SELECT id, name FROM q
    """
    g = _g(sql)
    assert len(g.source_tables) >= 2
    rc_id = g.resolve("q.id")
    rc_name = g.resolve("q.name")
    assert rc_id
    assert rc_name


def test_unresolvable_graceful_degradation():
    sql = "SELECT unknown_udf(x) AS result FROM cat.sch.t"
    g = _g(sql)
    # Should not crash; quality may be lower
    assert 0.0 <= g.resolution_quality <= 1.0
    assert "result" in g.output_columns or g.resolve("result")
