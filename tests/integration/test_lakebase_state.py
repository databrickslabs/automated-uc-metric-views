"""The app's Lakebase schema and the per-pipeline candidate lifecycle, on a real Lakebase database."""

import pytest

from src import pipeline_lifecycle as lc

S = lc.SCHEMA


@pytest.fixture
def lakebase(ws, env_or_skip, make_random, monkeypatch):
    """A new database on the test Lakebase endpoint, with the app's connection settings pointed at it."""
    import psycopg2

    from app.backend import db

    endpoint = env_or_skip("AUMV_TEST_LAKEBASE_ENDPOINT")
    host = ws.postgres.get_endpoint(name=endpoint).status.hosts.host
    password = ws.postgres.generate_database_credential(endpoint=endpoint).token
    user = ws.current_user.me().user_name
    name = f"aumv_it_{make_random(8).lower()}"
    admin = psycopg2.connect(host=host, dbname="databricks_postgres", user=user, password=password, sslmode="require")
    admin.autocommit = True
    admin.cursor().execute(f"CREATE DATABASE {name}")
    for key, value in {"PGHOST": host, "PGDATABASE": name, "PGUSER": user, "PGPASSWORD": password}.items():
        monkeypatch.setenv(key, value)
    db.close_pool()
    conn = psycopg2.connect(host=host, dbname=name, user=user, password=password, sslmode="require")
    conn.autocommit = True
    yield conn
    conn.close()
    db.close_pool()
    admin.cursor().execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    admin.close()


def _rows(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else []


def test_the_schema_is_created_and_a_second_start_changes_nothing(lakebase):
    from app.backend.schema import ensure_schema

    ensure_schema()
    columns = _rows(
        lakebase, "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = %s", (S,)
    )
    ensure_schema()
    again = _rows(
        lakebase, "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = %s", (S,)
    )
    assert columns and sorted(columns) == sorted(again)
    tables = {table for table, _ in columns}
    assert {"discovery_pipelines", "pipeline_candidates", "pipeline_runs", "mv_candidates", "mv_status"} <= tables
    assert _rows(lakebase, f"SELECT count(*) FROM {S}.discovery_config")[0][0] > 0


def test_a_pipeline_ages_only_the_candidates_it_found(lakebase):
    from psycopg2.extras import execute_values

    from app.backend.schema import ensure_schema

    ensure_schema()
    for key, state in (("p_shared", "ACTIVE"), ("p_wide_only", "ACTIVE"), ("p_covered", "COVERED")):
        _rows(lakebase, f"INSERT INTO {S}.mv_candidates (pattern_id, candidate_state) VALUES (%s, %s)", (key, state))
    wide, narrow = 1, 2

    def run(pipeline, run_id, seen):
        with lakebase.cursor() as cur:
            rows = [(pipeline, lc.PATTERN, key, run_id, 1.0, 1) for key in seen]
            if rows:
                execute_values(cur, lc.UPSERT_MEMBERSHIPS, lc.unique_memberships(rows), template=lc.MEMBERSHIP_TEMPLATE)
            cur.execute(lc.SWEEP_MEMBERSHIPS, (pipeline, run_id))
            cur.execute(lc.recompute_sql(lc.PATTERN), (pipeline,))

    run(wide, "w1", ["p_shared", "p_wide_only", "p_covered"])
    run(narrow, "n1", ["p_shared"])
    for run_id in ("w2", "w3"):
        run(wide, run_id, ["p_shared"])
    for run_id in ("n2", "n3", "n4", "n5", "n6"):
        run(narrow, run_id, ["p_shared"])

    state = dict(_rows(lakebase, f"SELECT pattern_id, candidate_state FROM {S}.mv_candidates"))
    assert state == {"p_shared": "ACTIVE", "p_wide_only": "STALE", "p_covered": "COVERED"}
    memberships = _rows(
        lakebase, f"SELECT pipeline_id, candidate_key, missed_run_count FROM {lc.MEMBERSHIPS} ORDER BY 1, 2"
    )
    assert (narrow, "p_wide_only", 0) not in memberships and (wide, "p_wide_only", 2) in memberships


def test_job_role_grants_skip_a_role_postgres_does_not_know(lakebase):
    from app.backend.schema import ensure_schema, grant_job_roles

    ensure_schema()
    assert grant_job_roles(["00000000-0000-4000-8000-000000000000"]) == []
