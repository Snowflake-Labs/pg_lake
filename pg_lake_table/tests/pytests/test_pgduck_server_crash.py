"""Regression test: pgduck_server crash during WaitForResult must not crash PostgreSQL.

Before the fix, WaitForResult called ReleasePGDuckConnection() before
re-throwing the error when PQconsumeInput() returned false (broken
connection).  The PG_FINALLY block in the FDW scan then called
ReleasePGDuckConnection() a second time on the same (already freed or
reused) hash entry, causing a double-free and SIGSEGV in the backend
— which crashed the whole PostgreSQL cluster.

The fix removes the premature ReleasePGDuckConnection call from
WaitForResult so connection lifetime is always managed exclusively by the
caller's PG_FINALLY block.

The test uses the 'pgduck-wait-for-result' injection point (in the
WaitForResult poll loop in client.c) to pause a backend after it has sent
a query to pgduck_server but before it calls PQconsumeInput().  The test
kills pgduck_server while the backend is paused, then wakes it.
PQconsumeInput() detects the broken connection and throws an ERROR.  With
the fix the error propagates cleanly; without the fix the backend
SIGSEGV-crashes the entire PostgreSQL instance.
"""

import threading
import time
from pathlib import Path

import psycopg2
import pytest
from helpers.server import _pgduck_servers
from utils_pytest import *

INJECTION_POINT = "pgduck-wait-for-result"
SCHEMA = "test_pgduck_crash_nsp"


def _wait_for_backend_at_injection_point(superuser_conn, timeout_seconds=30):
    """Poll pg_stat_activity until a backend is paused at our injection point."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        superuser_conn.rollback()
        rows = run_query(
            f"""
            SELECT count(*) AS n FROM pg_stat_activity
            WHERE wait_event_type = 'InjectionPoint'
              AND wait_event = '{INJECTION_POINT}'
            """,
            superuser_conn,
        )
        if int(rows[0]["n"]) > 0:
            return True
        time.sleep(0.05)
    return False


def _kill_pgduck_server():
    """Kill pgduck_server via its PID file and remove stale socket files."""
    stop_process_via_pidfile(server_params.PGDUCK_PID_FILE, timeout=10)
    for suffix in ("", ".lock"):
        p = Path(
            f"{server_params.PGDUCK_UNIX_DOMAIN_PATH}"
            f"/.s.PGSQL.{server_params.PGDUCK_PORT}{suffix}"
        )
        p.unlink(missing_ok=True)


def _restart_pgduck_server():
    """Restart pgduck_server without handing ownership to the per-test cleanup.

    setup_pgduck_server() appends the new PgDuckServer instance to
    _pgduck_servers.  The function-scoped cleanup_test_servers autouse fixture
    kills every instance added during the current test — which would leave the
    server dead for all subsequent tests in the session.  Removing the instance
    from the list after creation transfers ownership back to the session, so the
    server stays alive until the session ends.
    """
    server = setup_pgduck_server()
    try:
        _pgduck_servers.remove(server)
    except ValueError:
        pass
    return server


def test_pgduck_crash_mid_query_no_sigsegv(
    s3,
    pg_conn,
    superuser_conn,
    extension,
    create_injection_extension,
    pgduck_server,
):
    """pgduck_server crash during WaitForResult must not crash PostgreSQL.

    Regression for the double-free in WaitForResult: PQconsumeInput() failure
    used to cause WaitForResult to call ReleasePGDuckConnection() before
    throwing, then PG_FINALLY in the FDW scan called it again on the same
    entry -> double-free -> SIGSEGV -> whole PostgreSQL cluster crash.
    """
    if get_pg_version_num(superuser_conn) < 170000:
        pytest.skip("injection_points 'wait' requires PG17+")

    parquet_url = f"s3://{TEST_BUCKET}/test_pgduck_crash/data.parquet"

    # Write a small Parquet file so the FDW scan has something to read.
    run_command(
        f"COPY (SELECT s AS id FROM generate_series(1, 1000) s) TO '{parquet_url}'",
        pg_conn,
    )
    pg_conn.commit()

    run_command(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}", pg_conn)
    run_command(
        f"""
        CREATE FOREIGN TABLE {SCHEMA}.t (id int)
        SERVER pg_lake OPTIONS (format 'parquet', path '{parquet_url}')
        """,
        pg_conn,
    )
    pg_conn.commit()

    # Attach the injection point so the next FDW scan pauses inside WaitForResult.
    run_command(
        f"SELECT injection_points_attach('{INJECTION_POINT}', 'wait')",
        superuser_conn,
    )
    superuser_conn.commit()

    query_exception = []
    restarted = False

    def run_scan():
        # Open a dedicated connection; the module-scoped pg_conn must not be
        # used from a background thread.
        conn = open_pg_conn()
        try:
            run_query(f"SELECT * FROM {SCHEMA}.t", conn)
        except Exception as e:
            query_exception.append(e)
        finally:
            try:
                conn.close()
            except Exception:
                pass

    query_thread = threading.Thread(target=run_scan, daemon=True)
    try:
        query_thread.start()

        # Wait for the FDW backend to pause at the injection point inside
        # WaitForResult — at that moment the query has been sent to
        # pgduck_server but PQconsumeInput() has not yet been called.
        assert _wait_for_backend_at_injection_point(
            superuser_conn, timeout_seconds=30
        ), f"No backend reached injection point '{INJECTION_POINT}'"

        # Kill pgduck_server while the backend is paused.  This breaks the
        # socket; the next PQconsumeInput() call will return false.
        _kill_pgduck_server()

        # Detach the injection point *before* waking the backend.
        #
        # The injection point fires on every iteration of the WaitForResult
        # poll loop (while (PQisBusy(conn))), not just once.  When the backend
        # is woken it re-enters that loop: WaitLatchOrSocket() may return
        # because MyLatch was set (by the wakeup/interrupt) before the killed
        # socket's EOF is reported as readable, so PQconsumeInput() is not yet
        # called and the loop iterates again.  If the injection point were
        # still armed at that moment the backend would pause on it a second
        # time and the single wakeup below would already have been consumed,
        # leaving the backend asleep forever (a detach does not wake an
        # already-sleeping waiter).  Detaching first guarantees the re-entered
        # loop finds no injection point and proceeds to observe the broken
        # connection.  This race is timing-dependent and surfaces on PG19.
        run_command(
            f"SELECT injection_points_detach('{INJECTION_POINT}')",
            superuser_conn,
        )
        superuser_conn.commit()

        # Wake the backend.  It re-enters the (now injection-point-free) poll
        # loop and PQconsumeInput() detects the broken connection and throws an
        # ERROR.  Without the WaitForResult fix this causes a double-free
        # SIGSEGV that crashes the whole PostgreSQL cluster.
        run_command(
            f"SELECT injection_points_wakeup('{INJECTION_POINT}')",
            superuser_conn,
        )
        superuser_conn.commit()

        query_thread.join(timeout=15)

        # The FDW query must have failed cleanly, not silently succeeded.
        assert (
            query_exception
        ), "Expected the FDW scan to fail after pgduck_server was killed"

        # PostgreSQL must still be alive.  A SIGSEGV in the FDW backend
        # would have crashed the cluster and this query would fail.
        result = run_query("SELECT 1 AS ok", superuser_conn)
        assert result[0]["ok"] == 1, "PostgreSQL cluster crashed after pgduck kill"

        # Restart pgduck_server so the rest of the test suite can continue.
        _restart_pgduck_server()
        restarted = True

        # Verify the FDW works again now that pgduck_server is back.
        rows = run_query(f"SELECT count(*) AS n FROM {SCHEMA}.t", pg_conn)
        pg_conn.commit()
        assert int(rows[0]["n"]) == 1000

    finally:
        # Always detach — harmless if already detached.
        try:
            run_command(
                f"SELECT injection_points_detach('{INJECTION_POINT}')",
                superuser_conn,
            )
            superuser_conn.commit()
        except Exception:
            superuser_conn.rollback()

        # If pgduck_server was killed but not yet restarted, restart it so
        # the rest of the test session is not affected.
        if not restarted:
            try:
                _restart_pgduck_server()
            except Exception:
                pass

        try:
            pg_conn.rollback()
            run_command(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE", pg_conn)
            pg_conn.commit()
        except Exception:
            pg_conn.rollback()


def _cache_worker_pid(superuser_conn):
    superuser_conn.rollback()
    rows = run_query(
        "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_lake cache worker'",
        superuser_conn,
    )
    return rows[0]["pid"] if rows else None


def test_cache_worker_survives_pgduck_down(
    s3, superuser_conn, extension, pgduck_server
):
    """The cache worker keeps running while pgduck_server is unreachable.

    It used to throw "could not start query engine" and exit, so the
    postmaster restarted it every 5 seconds and logged an ERROR each time,
    for example while pgduck_server was still starting after a reboot.
    """
    worker_pid = _cache_worker_pid(superuser_conn)
    if worker_pid is None:
        pytest.skip("requires the pg_lake cache worker")

    restarted = False
    try:
        _kill_pgduck_server()

        # SIGHUP wakes the worker, so it tries to connect right away
        run_command("SELECT pg_reload_conf()", superuser_conn)
        superuser_conn.commit()

        # a worker that exits is restarted after 5 seconds
        deadline = time.time() + 7
        while time.time() < deadline:
            assert _cache_worker_pid(superuser_conn) == worker_pid
            time.sleep(0.5)

        _restart_pgduck_server()
        restarted = True

        # the same worker should reconnect and cache a newly accessed file
        url = f"s3://{TEST_BUCKET}/test_cache_worker_survives_pgduck_down/data.parquet"
        cached_path = Path(
            f"{server_params.PGDUCK_CACHE_DIR}/s3/{TEST_BUCKET}/test_cache_worker_survives_pgduck_down/pgl-cache.data.parquet"
        )
        run_command(
            f"""
            COPY (SELECT * FROM generate_series(1,100)) TO '{url}';
            CREATE FOREIGN TABLE test_cache_after_restart () SERVER pg_lake OPTIONS (path '{url}');
            SELECT pg_reload_conf();
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        deadline = time.time() + 25
        while not cached_path.exists() and time.time() < deadline:
            time.sleep(0.05)

        assert cached_path.exists(), "cache worker did not cache after reconnect"
        assert _cache_worker_pid(superuser_conn) == worker_pid
    finally:
        if not restarted:
            try:
                _restart_pgduck_server()
            except Exception:
                pass

        superuser_conn.rollback()
        run_command(
            "DROP FOREIGN TABLE IF EXISTS test_cache_after_restart", superuser_conn
        )
        superuser_conn.commit()


def _set_pgduck_memory_limit(limit, threads=None):
    """Set DuckDB's memory_limit, and threads if given, in pgduck_server.

    Returns the limit pgduck_server reports. It only warns when DuckDB cannot
    shrink to the new limit, so the caller has to check the returned value.
    """
    conn = psycopg2.connect(
        host=server_params.PGDUCK_UNIX_DOMAIN_PATH, port=server_params.PGDUCK_PORT
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            if threads is not None:
                cursor.execute(f"SET GLOBAL threads = {threads}")
            cursor.execute(f"SET GLOBAL memory_limit = '{limit}'")
            cursor.execute("SELECT current_setting('memory_limit')")
            return cursor.fetchone()[0]
    finally:
        conn.close()


def _expect_out_of_memory_error(pg_conn, query):
    """Run a query that runs pgduck_server out of memory and return the class lines.

    The query has to fail with DuckDB's error and SQLSTATE, and log the
    out_of_memory class but not lost_connection.
    """
    run_command("SET client_min_messages TO log", pg_conn)
    del pg_conn.notices[:]

    with pytest.raises(psycopg2.Error) as exc_info:
        run_command(query, pg_conn)
    pg_conn.rollback()

    assert exc_info.value.pgcode == "53200", exc_info.value.pgerror
    assert "Out of Memory Error" in exc_info.value.pgerror

    class_lines = [n for n in pg_conn.notices if "pgduck_engine_error:" in n]
    assert any(
        "pgduck_engine_error: out_of_memory" in line for line in class_lines
    ), f"expected the out_of_memory class, got {class_lines!r}"
    for line in class_lines:
        assert "lost_connection" not in line
        assert "Out of Memory Error" not in line
    return class_lines


def test_fatal_out_of_memory_reports_engine_error(
    s3, pg_conn, extension, pgduck_server
):
    """A write that runs pgduck_server out of memory reports DuckDB's error.

    pgduck_server exits right after it sends a fatal error. The backend used to
    see the closed connection while it waited for the end of the query, and
    reported "lost connection to query engine" instead of the error it had
    already received.
    """
    url = f"s3://{TEST_BUCKET}/test_pgduck_crash/out_of_memory.parquet"
    restarted = False
    try:
        limit = _set_pgduck_memory_limit("1MB")
        assert limit.endswith("KiB"), f"pgduck_server kept memory_limit {limit}"

        class_lines = _expect_out_of_memory_error(
            pg_conn,
            f"""
            COPY (SELECT s, repeat(md5(s::text), 40) FROM generate_series(1, 20000) s)
            TO '{url}'
            """,
        )
        for line in class_lines:
            assert url not in line

        _restart_pgduck_server()
        restarted = True

        run_command(f"COPY (SELECT 1 AS id) TO '{url}'", pg_conn)
        pg_conn.commit()
    finally:
        pg_conn.rollback()
        if not restarted:
            # also undoes the memory limit when the write did not end the server
            _kill_pgduck_server()
            _restart_pgduck_server()


def test_object_store_catalog_out_of_memory_reports_engine_error(
    s3,
    pg_conn,
    extension,
    pgduck_server,
    with_default_location,
    adjust_object_store_settings,
):
    """A catalog read that runs pgduck_server out of memory reports DuckDB's error.

    The read retries an error result, since a catalog file that is being
    rewritten can fail to read. The retry ran over the connection the fatal
    error had closed, and reported "lost connection to query engine".
    """
    schema = "test_pgduck_crash_catalog_nsp"
    run_command(
        f"""
        CREATE SCHEMA {schema};
        CREATE TABLE {schema}.writable (a int) USING iceberg WITH (catalog='object_store');
        INSERT INTO {schema}.writable VALUES (1), (2);
        """,
        pg_conn,
    )
    pg_conn.commit()
    wait_until_object_store_writable_table_pushed(pg_conn, schema, "writable")

    # a read-only table finds its metadata location in the catalog file
    run_command(
        f"""
        CREATE TABLE {schema}.reader () USING iceberg
        WITH (catalog='object_store', read_only=True, catalog_table_name='writable')
        """,
        pg_conn,
    )
    pg_conn.commit()

    query = f"SELECT count(*) AS n FROM {schema}.reader"
    restarted = False
    try:
        assert int(run_query(query, pg_conn)[0]["n"]) == 2
        pg_conn.commit()

        limit = _set_pgduck_memory_limit("1MB")
        assert limit.endswith("KiB"), f"pgduck_server kept memory_limit {limit}"

        _expect_out_of_memory_error(pg_conn, query)

        _restart_pgduck_server()
        restarted = True

        assert int(run_query(query, pg_conn)[0]["n"]) == 2
        pg_conn.commit()
    finally:
        pg_conn.rollback()
        if not restarted:
            _kill_pgduck_server()
            _restart_pgduck_server()
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", pg_conn)
        pg_conn.commit()


def test_rescan_out_of_memory_reports_engine_error(
    s3, pg_conn, extension, pgduck_server
):
    """A rescan that runs pgduck_server out of memory reports DuckDB's error.

    A rescan reads the rest of the previous scan before it sends the query
    again. It dropped an error that arrived there, and the resend reported
    "lost connection to query engine".
    """
    schema = "test_pgduck_crash_rescan_nsp"
    url_prefix = f"s3://{TEST_BUCKET}/test_pgduck_crash/rescan"

    # the first scan stops early in the large first file, so pgduck_server
    # reaches the 64 MiB values of the second file only while the rescan reads
    # the rest
    run_command(
        f"""
        COPY (SELECT s AS id, md5(s::text) AS val FROM generate_series(1, 1000000) s)
        TO '{url_prefix}/a.parquet';
        COPY (SELECT 1000000 + s AS id, repeat('x', 64 * 1024 * 1024) AS val
              FROM generate_series(1, 2) s)
        TO '{url_prefix}/b.parquet';
        CREATE SCHEMA {schema};
        CREATE FOREIGN TABLE {schema}.t (id int, val text)
        SERVER pg_lake OPTIONS (path '{url_prefix}/*.parquet');
        """,
        pg_conn,
    )
    pg_conn.commit()

    # the first row of each scan satisfies EXISTS, and the nested loop rescans
    # the foreign table for the next outer row; length() makes the scan read
    # the values
    query = f"""
        SELECT count(*) FROM (VALUES (1), (2), (3)) v(x)
        WHERE EXISTS (SELECT 1 FROM {schema}.t WHERE t.id >= v.x AND length(t.val) > 0)
    """
    restarted = False
    try:
        # not committed, so the rollback after the error undoes them
        run_command(
            """
            SET pg_lake_table.enable_full_query_pushdown TO off;
            SET enable_hashjoin TO off;
            SET enable_mergejoin TO off;
            SET enable_material TO off;
            """,
            pg_conn,
        )
        plan = "\n".join(row[0] for row in run_query(f"EXPLAIN {query}", pg_conn))
        assert "Nested Loop" in plan and "Foreign Scan" in plan, plan

        # more threads would read the second file during the first scan
        limit = _set_pgduck_memory_limit("32MB", threads=1)
        assert limit.endswith("MiB"), f"pgduck_server kept memory_limit {limit}"

        _expect_out_of_memory_error(pg_conn, query)

        _restart_pgduck_server()
        restarted = True

        rows = run_query(f"SELECT count(*) AS n FROM {schema}.t WHERE id <= 3", pg_conn)
        pg_conn.commit()
        assert int(rows[0]["n"]) == 3
    finally:
        pg_conn.rollback()
        if not restarted:
            _kill_pgduck_server()
            _restart_pgduck_server()
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", pg_conn)
        pg_conn.commit()
