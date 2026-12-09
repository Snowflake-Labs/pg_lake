import pytest
import psycopg2
from utils_pytest import *


DELETE_QUERY = """
    DELETE FROM scan_row_estimate.target t
    USING (SELECT DISTINCT key FROM scan_row_estimate.changes
           WHERE kind = 'D' AND batch = 1) c
    WHERE t.key = c.key"""


def plan_of(query, conn):
    return run_query("EXPLAIN (FORMAT JSON) " + query, conn)[0][0][0]["Plan"]


def find_node(plan, node_types):
    if plan["Node Type"] in node_types:
        return plan
    for child in plan.get("Plans", []):
        found = find_node(child, node_types)
        if found is not None:
            return found
    return None


@pytest.fixture(scope="module")
def estimate_tables(superuser_conn, s3, extension):
    location = f"s3://{TEST_BUCKET}/scan_row_estimate/changes"
    run_command(
        f"""
        CREATE SCHEMA scan_row_estimate;
        CREATE TABLE scan_row_estimate.target (key text PRIMARY KEY, v int);
        INSERT INTO scan_row_estimate.target
          SELECT md5(i::text), i FROM generate_series(1, 200000) i;
        ANALYZE scan_row_estimate.target;

        CREATE TABLE scan_row_estimate.changes (key text, kind text, batch int)
          USING iceberg WITH (location = '{location}');
        INSERT INTO scan_row_estimate.changes
          SELECT md5(i::text), 'D', 1 FROM generate_series(1, 100) i;
        """,
        superuser_conn,
    )
    superuser_conn.commit()
    yield
    run_command("DROP SCHEMA scan_row_estimate CASCADE", superuser_conn)
    superuser_conn.commit()


@pytest.fixture
def conn(estimate_tables, superuser_conn):
    yield superuser_conn
    superuser_conn.rollback()


def set_estimate(rows, conn):
    run_command(
        f"SELECT pg_lake_set_scan_row_estimate('scan_row_estimate.changes', {rows})",
        conn,
    )


def test_estimate_sizes_scan_and_distinct(conn):
    # without an estimate the scan is assumed small, so the DELETE probes the
    # primary key once per change
    assert find_node(plan_of(DELETE_QUERY, conn), ["Foreign Scan"])["Plan Rows"] == 1000
    assert (
        find_node(plan_of(DELETE_QUERY, conn), ["Nested Loop", "Hash Join"])[
            "Node Type"
        ]
        == "Nested Loop"
    )

    set_estimate(150000, conn)
    plan = plan_of(DELETE_QUERY, conn)

    assert find_node(plan, ["Foreign Scan"])["Plan Rows"] == 150000
    assert find_node(plan, ["Aggregate", "Unique"])["Plan Rows"] == 150000
    assert find_node(plan, ["Nested Loop", "Hash Join"])["Node Type"] == "Hash Join"

    # the plan is only an estimate: the DELETE still removes the 100 keys
    run_command(DELETE_QUERY, conn)
    assert (
        run_query("SELECT count(*) FROM scan_row_estimate.target", conn)[0][0] == 199900
    )


def test_estimate_is_removed(conn):
    set_estimate(150000, conn)
    set_estimate("NULL", conn)
    assert find_node(plan_of(DELETE_QUERY, conn), ["Foreign Scan"])["Plan Rows"] == 1000


def test_estimate_ends_with_transaction(conn):
    set_estimate(150000, conn)
    conn.commit()
    assert find_node(plan_of(DELETE_QUERY, conn), ["Foreign Scan"])["Plan Rows"] == 1000

    set_estimate(150000, conn)
    conn.rollback()
    assert find_node(plan_of(DELETE_QUERY, conn), ["Foreign Scan"])["Plan Rows"] == 1000


def test_estimate_needs_pg_lake_table(conn):
    with pytest.raises(psycopg2.errors.WrongObjectType, match="not a pg_lake table"):
        run_command(
            "SELECT pg_lake_set_scan_row_estimate('scan_row_estimate.target', 10)", conn
        )
