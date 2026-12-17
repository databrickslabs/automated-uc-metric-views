from src.ast_parser import parse_query


def test_sqlglot_parse_populates_lineage_graph():
    q = parse_query("WITH a AS (SELECT col FROM sch.t) SELECT col FROM a GROUP BY col")
    assert q.parse_method == "sqlglot"
    assert q.lineage_graph is not None
    assert q.lineage_graph.query_fingerprint == q.fingerprint


def test_regex_fallback_no_lineage():
    q = parse_query("this is not valid sql !!!")
    assert q.parse_method == "regex"
    assert q.lineage_graph is None
