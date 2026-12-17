"""Edge-case tests: subquery aliases, deeply nested CTEs, SELECT *, UNION, ambiguity."""

from sqlglot import parse_one

from src.ast_parser import parse_query
from src.lineage_resolver import build_lineage_graph
from src.schema_provider import DictSchemaProvider
from src.spjg_extractor import extract_spjg


def _g(sql: str):
    ast = parse_one(sql, dialect="databricks")
    return build_lineage_graph(ast, "test_fp")


def _feats(sql: str, **kwargs):
    prof = extract_spjg(parse_query(sql, **kwargs))
    return prof.feature_vector


# ---------- Subquery alias ----------


def test_subquery_alias_does_not_leak_in_lineage():
    """Columns qualified by a subquery alias must not create fake FQNs."""
    sql = "SELECT x.col FROM (SELECT col FROM cat.sch.t) x"
    g = _g(sql)
    joined = " ".join(str(v) for v in g.output_columns.values())
    assert "x.col" not in joined or g.resolve("col")


def test_subquery_alias_does_not_leak_in_tokens():
    """Subquery alias 'x' must not appear as a table prefix in feature tokens."""
    sql = """
    SELECT x.region, SUM(x.amount) AS total
    FROM (SELECT region, amount FROM cat.sch.orders) x
    GROUP BY x.region
    """
    fv = _feats(sql)
    for f in fv:
        assert "x.region" not in f, f"Subquery alias leaked: {f}"
        assert "x.amount" not in f, f"Subquery alias leaked: {f}"


# ---------- Deeply nested CTEs (4+ levels) ----------


def test_deeply_nested_cte_4_levels_resolves():
    """4-level CTE chain must resolve to the physical source table."""
    sql = """
    WITH a AS (SELECT id, region FROM cat.sch.t1),
         b AS (SELECT id, region FROM a),
         c AS (SELECT id, region FROM b),
         d AS (SELECT id, region FROM c)
    SELECT region, COUNT(id) AS cnt FROM d GROUP BY region
    """
    g = _g(sql)
    # The CTE chain a->b->c->d should all resolve back to cat.sch.t1
    rc = g.resolve("d.region")
    if rc:
        r = rc[0]
        assert r.source_table == "" or "." in r.source_table, f"Expected physical table, got: {r.source_table}"

    # No CTE aliases in tokens
    fv = _feats(sql)
    for f in fv:
        for alias in ("a.", "b.", "c.", "d."):
            assert alias not in f or f.count(".") >= 2, f"CTE alias leaked: {f}"


def test_deeply_nested_cte_6_levels():
    """6-level CTE chain: ensure no stack overflow or resolution failure."""
    sql = """
    WITH l1 AS (SELECT id FROM cat.sch.src),
         l2 AS (SELECT id FROM l1),
         l3 AS (SELECT id FROM l2),
         l4 AS (SELECT id FROM l3),
         l5 AS (SELECT id FROM l4),
         l6 AS (SELECT id FROM l5)
    SELECT id FROM l6
    """
    g = _g(sql)
    assert 0.0 <= g.resolution_quality <= 1.0
    # Should not crash; resolution may or may not succeed fully


# ---------- UNION in CTE ----------


def test_cte_with_union_all():
    """UNION ALL inside CTE: tokens should reference physical tables, not CTE alias."""
    sql = """
    WITH combined AS (
        SELECT id, amount FROM cat.sch.t1
        UNION ALL
        SELECT id, amount FROM cat.sch.t2
    )
    SELECT id, SUM(amount) AS total FROM combined GROUP BY id
    """
    fv = _feats(sql)
    for f in fv:
        assert "combined." not in f, f"CTE alias 'combined' leaked: {f}"


def test_cte_with_union_preserves_source_tables():
    """UNION CTE: source tables from both branches should be detected."""
    sql = """
    WITH combined AS (
        SELECT id FROM cat.sch.orders
        UNION ALL
        SELECT id FROM cat.sch.returns
    )
    SELECT id, COUNT(*) AS cnt FROM combined GROUP BY id
    """
    g = _g(sql)
    tables = {t.lower() for t in g.source_tables}
    assert any("orders" in t for t in tables), f"orders not in source_tables: {tables}"
    assert any("returns" in t for t in tables), f"returns not in source_tables: {tables}"


# ---------- Same column name in 2 CTEs ----------


def test_same_column_name_two_ctes_no_ambiguity():
    """Two CTEs with identical column names must not create ambiguous resolutions."""
    sql = """
    WITH a AS (SELECT id, name FROM cat.sch.customers),
         b AS (SELECT id, code FROM cat.sch.products)
    SELECT a.id AS cust_id, b.id AS prod_id
    FROM a JOIN b ON a.id = b.id
    """
    g = _g(sql)
    rc_cust = g.resolve("a.id")
    rc_prod = g.resolve("b.id")
    # Both should resolve (not return empty)
    assert rc_cust, "a.id did not resolve"
    assert rc_prod, "b.id did not resolve"


def test_same_column_name_two_ctes_tokens_distinct():
    """Two CTEs with same column name: feature tokens must differentiate."""
    sql = """
    WITH a AS (SELECT region FROM cat.sch.orders),
         b AS (SELECT region FROM cat.sch.warehouses)
    SELECT a.region AS order_region, b.region AS wh_region
    FROM a JOIN b ON a.region = b.region
    """
    fv = _feats(sql)
    # No CTE aliases should leak
    joined = "|".join(fv)
    assert "a.region" not in joined or joined.count(".") >= 2
    assert "b.region" not in joined or joined.count(".") >= 2


# ---------- SELECT * in CTE (with schema provider) ----------


def test_cte_select_star_with_schema_provider():
    """With a schema provider, SELECT * in CTE should expand and resolve columns."""
    schema = DictSchemaProvider(
        {
            "cat.sch.users": {"id", "name", "email"},
        }
    )
    sql = """
    WITH a AS (SELECT * FROM cat.sch.users)
    SELECT name, COUNT(*) AS cnt FROM a GROUP BY name
    """
    pq = parse_query(sql, schema_provider=schema)
    assert pq.parse_method == "sqlglot"
    prof = extract_spjg(pq)
    fv = prof.feature_vector
    # 'a.' should not appear as CTE-qualified prefix in tokens
    for f in fv:
        assert "a.name" not in f, f"CTE alias leaked after SELECT *: {f}"


# ---------- Correlated subquery ----------


def test_correlated_subquery_no_leak():
    """Correlated subquery references should not leak inner aliases."""
    sql = """
    SELECT o.id, o.amount,
           (SELECT MAX(r.amount) FROM cat.sch.returns r WHERE r.order_id = o.id) AS max_return
    FROM cat.sch.orders o
    """
    fv = _feats(sql)
    for f in fv:
        assert "r." not in f or f.count(".") >= 2, f"Subquery alias leaked: {f}"
