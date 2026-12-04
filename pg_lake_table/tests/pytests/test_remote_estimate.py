import pytest
from utils_pytest import *


def plan_of(query, conn):
    return run_query("EXPLAIN (FORMAT JSON) " + query, conn)[0][0][0]["Plan"]


def find_node(plan, predicate):
    if predicate(plan):
        return plan
    for child in plan.get("Plans", []):
        found = find_node(child, predicate)
        if found is not None:
            return found
    return None


def foreign_scan_rows(query, conn):
    node = find_node(plan_of(query, conn), lambda p: p["Node Type"] == "Foreign Scan")
    return node["Plan Rows"]


def join_type(query, conn):
    node = find_node(
        plan_of(query, conn),
        lambda p: p["Node Type"] in ("Nested Loop", "Hash Join", "Merge Join"),
    )
    return node["Node Type"]


@pytest.fixture(scope="module")
def estimate_tables(superuser_conn, s3, extension):
    location = f"s3://{TEST_BUCKET}/remote_estimate/changes"
    run_command(
        f"""
        CREATE SCHEMA remote_estimate;
        CREATE TABLE remote_estimate.target (key text PRIMARY KEY, v int);
        INSERT INTO remote_estimate.target
          SELECT md5(i::text), i FROM generate_series(1, 200000) i;
        ANALYZE remote_estimate.target;

        CREATE TABLE remote_estimate.changes (key text, kind text, batch int)
          USING iceberg WITH (location = '{location}');
        ALTER FOREIGN TABLE remote_estimate.changes
          OPTIONS (ADD remote_estimate 'false');
        -- batch 0: 50 keys, batch 1: 50000 keys,
        -- batch 2: 20000 rows on only 10 keys
        INSERT INTO remote_estimate.changes
          SELECT md5(i::text), 'D', 0 FROM generate_series(1, 50) i;
        INSERT INTO remote_estimate.changes
          SELECT md5(i::text), 'D', 1 FROM generate_series(1, 50000) i;
        INSERT INTO remote_estimate.changes
          SELECT md5((i % 10)::text), 'D', 2 FROM generate_series(1, 20000) i;
        """,
        superuser_conn,
    )
    superuser_conn.commit()
    yield
    run_command("DROP SCHEMA remote_estimate CASCADE", superuser_conn)
    superuser_conn.commit()


DELETE_QUERY = """
    DELETE FROM remote_estimate.target t
    USING (SELECT DISTINCT key FROM remote_estimate.changes
           WHERE kind = 'D' AND batch = {batch}) c
    WHERE t.key = c.key"""


@pytest.fixture
def conn(estimate_tables, superuser_conn):
    run_command(
        "SET LOCAL pg_lake_table.enable_full_query_pushdown TO off", superuser_conn
    )
    yield superuser_conn
    superuser_conn.rollback()


def set_remote_estimate(conn, value):
    run_command(
        f"ALTER FOREIGN TABLE remote_estimate.changes "
        f"OPTIONS (SET remote_estimate '{value}')",
        conn,
    )


def test_default_estimate(conn):
    rows = foreign_scan_rows(
        "SELECT * FROM remote_estimate.changes WHERE batch = 1", conn
    )
    assert rows == 1000


def test_remote_estimate_rows(conn):
    set_remote_estimate(conn, "true")

    # the measured count respects the pushed-down quals
    assert (
        foreign_scan_rows("SELECT * FROM remote_estimate.changes WHERE batch = 0", conn)
        == 50
    )
    assert (
        foreign_scan_rows("SELECT * FROM remote_estimate.changes WHERE batch = 1", conn)
        == 50000
    )
    assert foreign_scan_rows("SELECT * FROM remote_estimate.changes", conn) == 70050


def test_remote_estimate_join_choice(conn):
    assert join_type(DELETE_QUERY.format(batch=1), conn) == "Nested Loop"

    set_remote_estimate(conn, "true")

    # few keys: probe the index, many keys: hash join
    assert join_type(DELETE_QUERY.format(batch=0), conn) == "Nested Loop"
    assert join_type(DELETE_QUERY.format(batch=1), conn) == "Hash Join"

    # many rows on few keys: distinct counts keep the DISTINCT small
    assert join_type(DELETE_QUERY.format(batch=2), conn) == "Nested Loop"
    distinct = find_node(
        plan_of(DELETE_QUERY.format(batch=2), conn),
        lambda p: p["Node Type"] == "Aggregate",
    )
    assert distinct["Plan Rows"] <= 20


def test_remote_estimate_results(conn):
    set_remote_estimate(conn, "true")
    run_command(DELETE_QUERY.format(batch=1), conn)
    count = run_query("SELECT count(*) FROM remote_estimate.target", conn)[0][0]
    assert count == 150000


def test_remote_estimate_generic_plan(conn):
    set_remote_estimate(conn, "true")
    run_command(
        """
        SET LOCAL plan_cache_mode TO force_generic_plan;
        PREPARE est(int) AS SELECT * FROM remote_estimate.changes WHERE batch = $1;
        """,
        conn,
    )

    # a parameterized qual cannot be measured at plan time
    node = find_node(
        run_query("EXPLAIN (FORMAT JSON) EXECUTE est(1)", conn)[0][0][0]["Plan"],
        lambda p: p["Node Type"] == "Foreign Scan",
    )
    assert node["Plan Rows"] == 1000


def test_remote_estimate_invalid_value(conn):
    error = run_command(
        "ALTER FOREIGN TABLE remote_estimate.changes "
        "OPTIONS (SET remote_estimate 'maybe')",
        conn,
        raise_error=False,
    )
    assert "requires a Boolean value" in error
