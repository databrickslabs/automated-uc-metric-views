"""Every statement the app or the adoption job runs carries APP_PROBE_COMMENT, so discovery never mines it.

Caller-token statements run as the human user; the marker is their only exclusion. The marker is a leading block
comment, so it must not break the parsers that read these statements (EXPLAIN prefixes, SELECT checks, the
statement kind recorded for adoption)."""

import json

import pytest
from sqlglot import parse_one

from app.backend.access import source_read_probe_sql
from app.backend.routes.workflow import _validation_statement_kind
from src import join_cardinality, validation_engine
from src.adoption import SparkStatementAdapter, is_single_read_query
from src.discovery_filters import (
    APP_PROBE_COMMENT,
    strip_probe_marker,
    with_probe_marker,
)
from src.metric_view_generator import build_compile_probe_sql
from src.sql_executor import SQLExecutor, _statement_kind


def _probe_marked(statement_text):
    """Mirrors the notebook filter: lower(statement_text) contains APP_PROBE_COMMENT."""
    return APP_PROBE_COMMENT in str(statement_text).lower()


DOC = {
    "source": "aumv_e2e_catalog.e2e_src.orders",
    "joins": [
        {
            "name": "customer",
            "source": "aumv_e2e_catalog.e2e_src.customer",
            "on": "source.o_custkey = customer.c_custkey",
        }
    ],
    "dimensions": [{"name": "o_orderpriority", "expr": "o_orderpriority"}],
    "measures": [{"name": "distinct_customers", "expr": "COUNT(DISTINCT o_custkey)"}],
}
SELECT_SQL = "SELECT o_custkey, SUM(o_totalprice) / COUNT(*) AS aov FROM aumv_e2e_catalog.e2e_src.orders GROUP BY 1"


def test_marker_is_a_leading_comment_and_is_idempotent():
    marked = with_probe_marker("SELECT 1")
    assert marked == f"{APP_PROBE_COMMENT} SELECT 1"
    assert with_probe_marker(marked) == marked
    assert strip_probe_marker(marked) == "SELECT 1"
    assert _probe_marked(marked)


def test_marker_does_not_change_what_sqlglot_parses():
    marked = with_probe_marker(SELECT_SQL)
    assert is_single_read_query(marked)
    # sqlglot keeps the comment in its output, so compare the statement with the marker removed.
    assert parse_one(marked, read="databricks").sql().replace(APP_PROBE_COMMENT + " ", "") == (
        parse_one(SELECT_SQL, read="databricks").sql()
    )


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "EXPLAIN EXTENDED SELECT 1",
        "DESCRIBE HISTORY cat.sch.tbl LIMIT 1",
        "DESCRIBE EXTENDED cat.sch.mv",
        "CREATE VIEW cat.sch.mv WITH METRICS LANGUAGE YAML AS $$ x $$",
        "REFRESH MATERIALIZED VIEW cat.sch.mv",
    ],
)
def test_statement_kind_is_the_same_with_the_marker(sql):
    assert _statement_kind(with_probe_marker(sql)) == _statement_kind(sql)


def test_validation_statement_kind_sees_through_the_marker():
    assert _validation_statement_kind(with_probe_marker("EXPLAIN EXTENDED SELECT 1")) == "probe"
    assert _validation_statement_kind(with_probe_marker("DESCRIBE EXTENDED cat.sch.mv")) == "describe"
    assert _validation_statement_kind(with_probe_marker(SELECT_SQL)) == "validation_query"


class _Response:
    def __init__(self, payload):
        self._payload = payload
        self.status_code = 200
        self.text = json.dumps(payload)

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


@pytest.fixture
def statements(monkeypatch):
    """Capture every statement the SQLExecutor sends to the Statement API. Each result is one row (version 7, column k)."""
    sent = []

    def fake_post(url, headers=None, json=None, timeout=None):
        sent.append(json["statement"])
        return _Response(
            {
                "statement_id": f"stmt-{len(sent)}",
                "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": []}},
                "result": {"data_array": [["7", "k"]]},
            }
        )

    monkeypatch.setattr("src.sql_executor.requests.post", fake_post)
    return sent


def _executor():
    return SQLExecutor("https://workspace.example.com", "wh-test", "token-test")


def test_executor_sends_the_marker_on_every_statement(statements):
    executor = _executor()
    executor.execute(SELECT_SQL)
    executor.execute(f"EXPLAIN EXTENDED {SELECT_SQL}")
    executor.execute("DESCRIBE HISTORY aumv_e2e_catalog.e2e_src.orders LIMIT 1")
    assert len(statements) == 3
    assert all(_probe_marked(s) for s in statements)
    assert statements[1].startswith(APP_PROBE_COMMENT)


def test_join_cardinality_builders_carry_the_marker(statements):
    executor = _executor()
    join_cardinality.fetch_unique_constraints(executor.execute_fetchall, "aumv_e2e_catalog.e2e_src.orders")
    join_cardinality.probe_has_duplicates(executor.execute_fetchall, "aumv_e2e_catalog.e2e_src.orders", ["o_orderkey"])
    assert len(statements) == 2
    assert all(_probe_marked(s) for s in statements)


def test_access_probe_builder_carries_the_marker():
    sql = source_read_probe_sql("aumv_e2e_catalog.e2e_src.orders")
    assert _probe_marked(sql)
    assert is_single_read_query(sql)


def test_compile_probe_carries_one_marker():
    probe = build_compile_probe_sql(DOC)
    assert probe.count(APP_PROBE_COMMENT) == 1
    assert probe.startswith(APP_PROBE_COMMENT)


def test_validation_equivalence_and_version_reads_carry_the_marker(statements):
    executor = _executor()
    validation_engine.run_equivalence(
        executor,
        SELECT_SQL,
        "SELECT o_custkey, aov FROM aumv_e2e_catalog.e2e_src.orders_mv",
    )
    assert statements, "run_equivalence should send statements"
    assert all(_probe_marked(s) for s in statements)
    assert any(s.lstrip().startswith(f"{APP_PROBE_COMMENT} DESCRIBE HISTORY") for s in statements)


def test_validation_probe_builders_carry_the_marker(statements):
    executor = _executor()
    validation_engine.refresh_status(executor, "aumv_e2e_catalog.e2e_src.orders_mv")
    validation_engine.probe_materialization(executor, "aumv_e2e_catalog.e2e_src.orders_mv", SELECT_SQL, ["mv"])
    validation_engine.latest_commit_time(executor, "aumv_e2e_catalog.e2e_src.orders")
    assert len(statements) >= 3
    assert all(_probe_marked(s) for s in statements)


class _SparkFrame:
    def __init__(self, rows):
        self._rows = rows
        self.schema = type("Schema", (), {"fields": []})()

    def limit(self, n):
        return self

    def collect(self):
        return self._rows


class _Spark:
    def __init__(self):
        self.sql_texts = []

    def sql(self, text):
        self.sql_texts.append(text)
        return _SparkFrame([(7,)])


def test_adoption_spark_adapter_carries_the_marker():
    spark = _Spark()
    adapter = SparkStatementAdapter(spark)
    adapter.execute(SELECT_SQL)
    assert adapter.get_table_version("aumv_e2e_catalog.e2e_src.orders") == 7
    assert len(spark.sql_texts) == 2
    assert all(APP_PROBE_COMMENT in text.lower() for text in spark.sql_texts)


def test_marked_app_statements_carry_the_text_discovery_excludes_on():
    marked = with_probe_marker(SELECT_SQL)
    assert APP_PROBE_COMMENT in marked.lower()
