"""
Tests for managed=false REST catalog tables: the REST catalog is the
authority for the table, and pg_lake keeps only a pointer to it, like a
read_only table. pyiceberg plays the other engine that commits to the
same table.
"""

import io
import json
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg2
import pyarrow
import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DecimalType,
    FixedType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    StructType,
)

from utils_pytest import *
from helpers import server_params
from helpers.polaris import *
from helpers.spark import (
    create_spark_catalog_database,
    spark_rest_catalog,
    spark_session,
)


NAMESPACE = "external_writable"


@pytest.fixture(scope="module")
def rest_catalog(installcheck, extension, pg_conn, s3, polaris_session):
    if installcheck:
        yield None
        return

    catalog = create_iceberg_rest_catalog(NAMESPACE)
    run_command(f'CREATE SCHEMA IF NOT EXISTS "{NAMESPACE}"', pg_conn)
    pg_conn.commit()

    yield catalog

    pg_conn.rollback()
    run_command(f'DROP SCHEMA IF EXISTS "{NAMESPACE}" CASCADE', pg_conn)
    pg_conn.commit()


PA_SCHEMA = pyarrow.schema(
    [
        pyarrow.field("id", pyarrow.int64(), nullable=False),
        pyarrow.field("val", pyarrow.string(), nullable=True),
    ]
)


def external_append(table, rows):
    """Commit rows to the table as another engine would."""
    table.refresh()
    table.append(
        pyarrow.Table.from_pylist(
            [{"id": id, "val": val} for id, val in rows], schema=PA_SCHEMA
        )
    )


@pytest.fixture
def shared_table(request, rest_catalog, pg_conn, set_polaris_gucs, installcheck):
    """A table another engine created, attached with managed=false."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    table_name = request.node.name.split("[")[0][: len("test_") + 40]
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "val", StringType(), required=False),
    )
    table = rest_catalog.create_table(f"{NAMESPACE}.{table_name}", schema=schema)
    external_append(table, [(1, "spark-1"), (2, "spark-2")])

    run_command(
        f"""
        CREATE TABLE "{NAMESPACE}"."{table_name}" ()
        USING iceberg
        WITH (catalog='rest', managed='false')
        """,
        pg_conn,
    )
    pg_conn.commit()

    yield table, f'"{NAMESPACE}"."{table_name}"'

    pg_conn.rollback()
    run_command(f'DROP TABLE IF EXISTS "{NAMESPACE}"."{table_name}"', pg_conn)
    pg_conn.commit()
    rest_catalog.drop_table(f"{NAMESPACE}.{table_name}")


def test_managed_option_requires_rest(pg_conn, with_default_location, installcheck):
    error = run_command(
        """CREATE TABLE external_not_rest (a int) USING iceberg WITH (managed='false')""",
        pg_conn,
        raise_error=False,
    )
    assert '"managed" = false is only valid for catalog="rest"' in str(error)
    pg_conn.rollback()


def test_external_table_reads_catalog_snapshot(pg_conn, shared_table):
    table, pg_name = shared_table

    # only a pointer: no internal catalog rows for the table
    res = run_query(
        f"SELECT count(*) FROM lake_iceberg.tables WHERE table_namespace = '{NAMESPACE}'",
        pg_conn,
    )
    assert res == [[0]]
    res = run_query(
        f"SELECT count(*) FROM lake_table.files WHERE table_name = '{pg_name}'::regclass",
        pg_conn,
    )
    assert res == [[0]]

    res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", pg_conn)
    assert res == [[1, "spark-1"], [2, "spark-2"]]
    pg_conn.commit()

    # another engine commits, and our next read sees it
    external_append(table, [(3, "spark-3")])

    res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", pg_conn)
    assert res == [[1, "spark-1"], [2, "spark-2"], [3, "spark-3"]]
    pg_conn.commit()


def catalog_rows(table):
    """The rows of the table as the catalog has them, read by pyiceberg."""
    table.refresh()
    return sorted(
        (row["id"], row["val"]) for row in table.scan().to_arrow().to_pylist()
    )


def test_insert_commits_to_the_catalog(pg_conn, shared_table):
    table, pg_name = shared_table
    base_snapshot = table.current_snapshot().snapshot_id

    conn = autocommit_conn()
    run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10'), (11, 'pg-11')", conn)
    conn.close()

    # the catalog has a child of the snapshot we read
    table.refresh()
    assert table.current_snapshot().parent_snapshot_id == base_snapshot
    assert table.current_snapshot().summary.operation.value == "append"
    assert catalog_rows(table) == [
        (1, "spark-1"),
        (2, "spark-2"),
        (10, "pg-10"),
        (11, "pg-11"),
    ]

    # and we keep nothing about the table ourselves
    res = run_query(
        f"SELECT count(*) FROM lake_table.files WHERE table_name = '{pg_name}'::regclass",
        pg_conn,
    )
    assert res == [[0]]

    res = run_query(f"SELECT id FROM {pg_name} ORDER BY id", pg_conn)
    assert res == [[1], [2], [10], [11]]
    pg_conn.commit()


def test_write_after_external_commit(pg_conn, shared_table):
    """
    Another engine commits between two of our writes. Our next write is a
    child of its snapshot and keeps its files.
    """
    table, pg_name = shared_table
    conn = autocommit_conn()

    run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", conn)

    external_append(table, [(20, "spark-20")])
    external_snapshot = table.current_snapshot().snapshot_id

    run_command(f"INSERT INTO {pg_name} VALUES (11, 'pg-11')", conn)

    table.refresh()
    assert table.current_snapshot().parent_snapshot_id == external_snapshot
    assert catalog_rows(table) == [
        (1, "spark-1"),
        (2, "spark-2"),
        (10, "pg-10"),
        (11, "pg-11"),
        (20, "spark-20"),
    ]

    # deletes and updates also apply on top of the other engine's commits
    external_append(table, [(21, "spark-21")])

    run_command(f"DELETE FROM {pg_name} WHERE id IN (2, 20)", conn)
    table.refresh()
    assert table.current_snapshot().summary.operation.value in ("delete", "overwrite")

    run_command(f"UPDATE {pg_name} SET val = 'pg-upd' WHERE id = 21", conn)
    conn.close()

    expected = [
        (1, "spark-1"),
        (10, "pg-10"),
        (11, "pg-11"),
        (21, "pg-upd"),
    ]
    assert catalog_rows(table) == expected

    res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", pg_conn)
    assert [tuple(row) for row in res] == expected
    pg_conn.commit()

    # the other engine can keep writing on top of ours
    external_append(table, [(30, "spark-30")])
    res = run_query(f"SELECT count(*) FROM {pg_name}", pg_conn)
    assert res == [[5]]
    pg_conn.commit()


def autocommit_conn():
    """A connection on which each statement is its own transaction, which
    psycopg2 otherwise wraps in a transaction block."""
    conn = open_pg_conn()
    conn.autocommit = True
    return conn


def wait_for_injection_point(superuser_conn, name, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = run_query(
            f"""SELECT count(*) FROM pg_stat_activity
                WHERE wait_event_type = 'InjectionPoint' AND wait_event = '{name}'""",
            superuser_conn,
        )
        superuser_conn.rollback()
        if res[0][0] > 0:
            return True
        time.sleep(0.05)
    return False


def test_commit_conflict_aborts(
    superuser_conn, shared_table, create_injection_extension
):
    """
    A commit that lands between our read and our commit makes the catalog
    reject ours, and the PostgreSQL transaction aborts. Retrying succeeds.
    """
    if get_pg_version_num(superuser_conn) < 170000:
        pytest.skip("injection_points 'wait' requires PG17+")

    table, pg_name = shared_table
    point = "before-external-rest-catalog-commit"

    run_command(f"SELECT injection_points_attach('{point}', 'wait')", superuser_conn)
    superuser_conn.commit()

    errors = []

    def insert():
        conn = autocommit_conn()
        try:
            run_command(f"INSERT INTO {pg_name} VALUES (40, 'pg-40')", conn)
        except psycopg2.Error as error:
            errors.append(error)
        finally:
            conn.close()

    writer = threading.Thread(target=insert, daemon=True)
    try:
        writer.start()
        assert wait_for_injection_point(superuser_conn, point)

        # the other engine commits while our commit is in flight
        external_append(table, [(41, "spark-41")])
    finally:
        run_command(f"SELECT injection_points_detach('{point}')", superuser_conn)
        run_command(f"SELECT injection_points_wakeup('{point}')", superuser_conn)
        superuser_conn.commit()
        writer.join(timeout=60)

    assert len(errors) == 1
    assert isinstance(errors[0], psycopg2.errors.SerializationFailure)
    assert "due to a concurrent change" in str(errors[0])

    # our row did not land, theirs did
    assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2"), (41, "spark-41")]

    # nothing of ours records the files of the rejected commit: like those
    # of any other Iceberg writer, they are left for orphan file cleanup
    res = run_query(
        f"""SELECT count(*) FROM lake_engine.in_progress_files
            WHERE path LIKE '{table.location()}/%'""",
        superuser_conn,
    )
    superuser_conn.rollback()
    assert res == [[0]]

    # a retry reads the new snapshot and commits on top of it
    conn = autocommit_conn()
    run_command(f"INSERT INTO {pg_name} VALUES (40, 'pg-40')", conn)
    conn.close()
    assert catalog_rows(table) == [
        (1, "spark-1"),
        (2, "spark-2"),
        (40, "pg-40"),
        (41, "spark-41"),
    ]


def test_error_after_catalog_commit_keeps_files(
    superuser_conn, shared_table, create_injection_extension
):
    """
    The catalog commits, then the PostgreSQL transaction fails. The REST
    table is the only copy of the table, so there is nothing to disagree
    with, and the files it references must not be cleaned up.
    """
    if get_pg_version_num(superuser_conn) < 170000:
        pytest.skip("injection_points requires PG17+")

    table, pg_name = shared_table
    point = "after-external-rest-catalog-commit"

    run_command(f"SELECT injection_points_attach('{point}', 'error')", superuser_conn)
    superuser_conn.commit()

    conn = autocommit_conn()
    try:
        error = run_command(
            f"INSERT INTO {pg_name} VALUES (50, 'pg-50')", conn, raise_error=False
        )
    finally:
        conn.close()
        run_command(f"SELECT injection_points_detach('{point}')", superuser_conn)
        superuser_conn.commit()

    assert "after-external-rest-catalog-commit" in str(error)

    # the catalog has the row, and so do we, since we read the catalog
    expected = [(1, "spark-1"), (2, "spark-2"), (50, "pg-50")]
    assert catalog_rows(table) == expected

    res = run_query(
        f"""SELECT count(*) FROM lake_engine.in_progress_files
            WHERE path LIKE '{table.location()}/%'""",
        superuser_conn,
    )
    superuser_conn.rollback()
    assert res == [[0]]

    conn = autocommit_conn()
    run_command("VACUUM", conn)
    res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", conn)
    conn.close()
    assert [tuple(row) for row in res] == expected


def test_insert_select_and_copy(pg_conn, shared_table, tmp_path):
    table, pg_name = shared_table

    conn = autocommit_conn()

    # split output by size, so the file is written to a prefix first
    run_command("SET pg_lake_table.target_file_size_mb TO 1", conn)
    run_command(
        f"INSERT INTO {pg_name} SELECT s, 'gen-' || s FROM generate_series(100, 199) s",
        conn,
    )
    run_command("RESET pg_lake_table.target_file_size_mb", conn)

    csv_path = tmp_path / "rows.csv"
    csv_path.write_text("200,copy-200\n201,copy-201\n")
    cursor = conn.cursor()
    with open(csv_path) as csv_file:
        cursor.copy_expert(f"COPY {pg_name} FROM STDIN WITH (FORMAT csv)", csv_file)
    conn.close()

    rows = catalog_rows(table)
    assert len(rows) == 2 + 100 + 2
    assert (150, "gen-150") in rows and (201, "copy-201") in rows


def test_insert_select_pushdown(pg_conn, rest_catalog, shared_table, set_polaris_gucs):
    """INSERT..SELECT into an external table without NOT NULL columns runs in
    pgduck_server, and commits like any other write."""
    table, pg_name = shared_table
    target_name = f'"{NAMESPACE}"."pushdown_target"'

    conn = autocommit_conn()
    run_command(
        f"""CREATE TABLE {target_name} (id bigint, val text) USING iceberg
            WITH (catalog='rest', managed='false')""",
        conn,
    )

    try:
        insert_select = f"INSERT INTO {target_name} SELECT id * 10, val FROM {pg_name}"
        plan = run_query(f"EXPLAIN {insert_select}", conn)
        assert "Custom Scan (Query Pushdown)" in str(plan)

        run_command("BEGIN", conn)
        run_command(insert_select, conn)
        run_command(insert_select, conn)
        assert run_query(f"SELECT count(*) FROM {target_name}", conn) == [[4]]
        run_command("COMMIT", conn)

        target = rest_catalog.load_table(f"{NAMESPACE}.pushdown_target")
        assert catalog_rows(target) == [
            (10, "spark-1"),
            (10, "spark-1"),
            (20, "spark-2"),
            (20, "spark-2"),
        ]
    finally:
        run_command(f"DROP TABLE IF EXISTS {target_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.pushdown_target")


def test_writes_in_transaction_block(pg_conn, shared_table):
    """
    A transaction block sees its own changes, savepoints roll them back, and
    the commit sends them to the catalog as one snapshot.
    """
    table, pg_name = shared_table
    base_snapshot = table.current_snapshot().snapshot_id

    run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10'), (11, 'pg-11')", pg_conn)
    run_command(f"INSERT INTO {pg_name} VALUES (12, 'pg-12')", pg_conn)
    res = run_query(f"SELECT id FROM {pg_name} ORDER BY id", pg_conn)
    assert res == [[1], [2], [10], [11], [12]]

    # from the other engine's file, and from files of this transaction
    run_command(f"DELETE FROM {pg_name} WHERE id IN (2, 11, 12)", pg_conn)
    run_command("SAVEPOINT s1", pg_conn)
    run_command(f"DELETE FROM {pg_name} WHERE id = 1", pg_conn)
    run_command(f"INSERT INTO {pg_name} VALUES (13, 'pg-13')", pg_conn)
    run_command("ROLLBACK TO SAVEPOINT s1", pg_conn)
    run_command(f"UPDATE {pg_name} SET val = 'pg-upd' WHERE id IN (1, 10)", pg_conn)
    res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", pg_conn)
    assert [tuple(row) for row in res] == [(1, "pg-upd"), (10, "pg-upd")]

    # nothing reaches the catalog before the commit
    assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2")]
    pg_conn.commit()

    table.refresh()
    assert table.current_snapshot().parent_snapshot_id == base_snapshot
    assert catalog_rows(table) == [(1, "pg-upd"), (10, "pg-upd")]

    # a rolled back transaction leaves the catalog alone
    run_command(f"INSERT INTO {pg_name} VALUES (20, 'pg-20')", pg_conn)
    pg_conn.rollback()

    # TRUNCATE and INSERT in one transaction, also as one query string
    conn = autocommit_conn()
    run_command(f"TRUNCATE {pg_name}; INSERT INTO {pg_name} VALUES (30, 'pg-30')", conn)
    conn.close()
    assert catalog_rows(table) == [(30, "pg-30")]

    res = run_query(
        f"SELECT count(*) FROM lake_table.files WHERE table_name = '{pg_name}'::regclass",
        pg_conn,
    )
    assert res == [[0]]
    pg_conn.commit()


def test_snapshot_per_transaction(pg_conn, shared_table):
    """
    A transaction reads one snapshot of the table, and cannot commit changes
    after another engine committed on top of it.
    """
    table, pg_name = shared_table

    assert run_query(f"SELECT count(*) FROM {pg_name}", pg_conn) == [[2]]
    external_append(table, [(20, "spark-20")])

    # still the snapshot the transaction read first, also in READ COMMITTED
    assert run_query(f"SELECT count(*) FROM {pg_name}", pg_conn) == [[2]]

    run_command(f"DELETE FROM {pg_name} WHERE id = 1", pg_conn)
    with pytest.raises(psycopg2.errors.SerializationFailure):
        pg_conn.commit()
    pg_conn.rollback()

    # running it again reads the new snapshot
    run_command(f"DELETE FROM {pg_name} WHERE id = 1", pg_conn)
    pg_conn.commit()
    assert catalog_rows(table) == [(2, "spark-2"), (20, "spark-20")]

    # a schema change adds no snapshot, but fails the commit as well
    assert run_query(f"SELECT count(*) FROM {pg_name}", pg_conn) == [[2]]
    with table.update_schema() as update:
        update.add_column("extra", StringType())
    run_command(f"INSERT INTO {pg_name} VALUES (40, 'pg-40')", pg_conn)
    with pytest.raises(psycopg2.errors.SerializationFailure):
        pg_conn.commit()
    pg_conn.rollback()
    assert catalog_rows(table) == [(2, "spark-2"), (20, "spark-20")]


def test_writes_with_postgres_tables_rejected(
    pg_conn, shared_table, with_default_location
):
    """
    The catalog commits the changes to external tables before PostgreSQL
    commits, so a transaction cannot also write tables that PostgreSQL
    commits.
    """
    table, pg_name = shared_table

    run_command(f'CREATE TABLE "{NAMESPACE}".heap (a int)', pg_conn)
    run_command(f'CREATE TABLE "{NAMESPACE}".internal (a int) USING iceberg', pg_conn)
    run_command(
        f"COPY (SELECT 1 AS a) TO 's3://{TEST_BUCKET}/external_writable/heap.csv'",
        pg_conn,
    )
    pg_conn.commit()

    try:
        # a PostgreSQL table first
        run_command(f'INSERT INTO "{NAMESPACE}".heap VALUES (1)', pg_conn)
        error = run_command(
            f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn, raise_error=False
        )
        assert 'after writing to table "heap"' in str(error)
        pg_conn.rollback()

        # an external table first, then a heap table, COPY or an internal table
        for statement in [
            f'INSERT INTO "{NAMESPACE}".heap VALUES (1)',
            f'INSERT INTO "{NAMESPACE}".internal VALUES (1)',
        ]:
            run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn)
            error = run_command(statement, pg_conn, raise_error=False)
            assert (
                "in a transaction that modifies unmanaged REST catalog tables"
                in str(error)
            ), (statement)
            pg_conn.rollback()

        run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn)
        with pytest.raises(psycopg2.errors.FeatureNotSupported, match='"heap"'):
            pg_conn.cursor().copy_expert(
                f'COPY "{NAMESPACE}".heap FROM STDIN', io.StringIO("1\n")
            )
        pg_conn.rollback()

        # COPY from object storage takes pg_lake_copy's path, in either order
        copy_from_url = f"""COPY "{NAMESPACE}".heap
            FROM 's3://{TEST_BUCKET}/external_writable/heap.csv'"""

        run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn)
        error = run_command(copy_from_url, pg_conn, raise_error=False)
        assert "in a transaction that modifies unmanaged REST catalog tables" in str(
            error
        )
        pg_conn.rollback()

        run_command(copy_from_url, pg_conn)
        error = run_command(
            f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn, raise_error=False
        )
        assert 'after writing to table "heap"' in str(error)
        pg_conn.rollback()

        # and neither can it change the PostgreSQL catalogs or TRUNCATE
        for statement, command in [
            (f'CREATE TABLE "{NAMESPACE}".heap2 (a int)', "CREATE TABLE"),
            (f'CREATE INDEX ON "{NAMESPACE}".heap (a)', "CREATE INDEX"),
            (f'TRUNCATE "{NAMESPACE}".heap', None),
        ]:
            run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn)
            error = run_command(statement, pg_conn, raise_error=False)
            expected = (
                f"cannot run {command} in a transaction that modifies unmanaged"
                if command
                else "in a transaction that modifies unmanaged REST catalog tables"
            )
            assert expected in str(error), statement
            pg_conn.rollback()

        run_command(f'CREATE INDEX ON "{NAMESPACE}".heap (a)', pg_conn)
        error = run_command(
            f"INSERT INTO {pg_name} VALUES (10, 'pg-10')", pg_conn, raise_error=False
        )
        assert "after running CREATE INDEX in the same transaction" in str(error)
        pg_conn.rollback()

        # attaching an external table is fine
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".attached_twice () USING iceberg
                WITH (catalog='rest', managed='false',
                      catalog_table_name='{table.name()[-1]}')""",
            pg_conn,
        )
        run_command(
            f"""INSERT INTO "{NAMESPACE}".attached_twice VALUES (20, 'attached')""",
            pg_conn,
        )
        pg_conn.rollback()

        # temporary tables are fine, including their DDL
        run_command("CREATE TEMP TABLE scratch AS SELECT 11 AS a", pg_conn)
        run_command(f"INSERT INTO {pg_name} SELECT a, 'tmp' FROM scratch", pg_conn)
        run_command("INSERT INTO scratch VALUES (12)", pg_conn)
        run_command("CREATE INDEX ON scratch (a)", pg_conn)
        run_command("CREATE TEMP TABLE scratch2 (b int)", pg_conn)
        run_command("DROP TABLE scratch, scratch2", pg_conn)
        pg_conn.commit()

        assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2"), (11, "tmp")]
        assert run_query(f'SELECT count(*) FROM "{NAMESPACE}".heap', pg_conn) == [[0]]
        pg_conn.commit()
    finally:
        pg_conn.rollback()
        run_command(f'DROP TABLE "{NAMESPACE}".heap, "{NAMESPACE}".internal', pg_conn)
        pg_conn.commit()


def test_drop_table_leaves_catalog_table(pg_conn, rest_catalog, shared_table):
    table, pg_name = shared_table

    conn = autocommit_conn()
    run_command(f"INSERT INTO {pg_name} VALUES (60, 'pg-60')", conn)
    run_command(f"DROP TABLE {pg_name}", conn)
    run_command("VACUUM", conn)
    conn.close()

    # dropping our pointer does not touch the table or its files
    assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2"), (60, "pg-60")]


def test_drop_after_write_rejected(pg_conn, shared_table):
    table, pg_name = shared_table

    conn = autocommit_conn()
    run_command("BEGIN", conn)
    run_command(f"INSERT INTO {pg_name} VALUES (61, 'pg-61')", conn)
    error = run_command(f"DROP TABLE {pg_name}", conn, raise_error=False)
    assert "in a transaction that modified it" in str(error)
    run_command("ROLLBACK", conn)

    # changes rolled back to a savepoint do not stop the drop
    run_command("BEGIN", conn)
    run_command("SAVEPOINT s", conn)
    run_command(f"INSERT INTO {pg_name} VALUES (62, 'pg-62')", conn)
    run_command("ROLLBACK TO SAVEPOINT s", conn)
    run_command(f"DROP TABLE {pg_name}", conn)
    run_command("ROLLBACK", conn)
    conn.close()

    assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2")]


def test_two_relations_for_one_catalog_table_rejected(pg_conn, shared_table):
    """Both commits would build on the same snapshot, so the second would
    always conflict."""
    table, pg_name = shared_table

    run_command(
        f"""CREATE TABLE "{NAMESPACE}".second_pointer () USING iceberg
            WITH (catalog='rest', managed='false',
                  catalog_table_name='{table.name()[-1]}')""",
        pg_conn,
    )
    pg_conn.commit()

    try:
        run_command(f"INSERT INTO {pg_name} VALUES (64, 'pg-64')", pg_conn)
        error = run_command(
            f"""INSERT INTO "{NAMESPACE}".second_pointer VALUES (65, 'pg-65')""",
            pg_conn,
            raise_error=False,
        )
        assert "Both are attached to catalog table" in str(error)
        pg_conn.rollback()
    finally:
        pg_conn.rollback()
        run_command(f'DROP TABLE "{NAMESPACE}".second_pointer', pg_conn)
        pg_conn.commit()

    assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2")]


def test_pg_lake_table_cannot_be_external(
    pg_conn, app_user, rest_catalog, set_polaris_gucs, installcheck
):
    """A writable REST catalog table keeps its files in our catalogs, so it
    cannot also be written through an external table."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    run_command(
        f"""CREATE TABLE "{NAMESPACE}".owned (id bigint, val text)
            USING iceberg WITH (catalog='rest')""",
        pg_conn,
    )
    run_command(f"""INSERT INTO "{NAMESPACE}".owned VALUES (1, 'a')""", pg_conn)
    pg_conn.commit()

    conn = open_pg_conn(app_user)
    conn.autocommit = True
    run_command(
        f"""CREATE TABLE "{NAMESPACE}".elsewhere (id bigint, val text)
            USING iceberg WITH (catalog='rest', managed='false')""",
        conn,
    )
    conn.close()

    try:
        error = run_command(
            f"""CREATE TABLE "{NAMESPACE}".alias () USING iceberg
                WITH (catalog='rest', managed='false', catalog_table_name='owned')""",
            pg_conn,
            raise_error=False,
        )
        assert 'belongs to table "owned"' in str(error)
        pg_conn.rollback()

        # nor by pointing an external table at it afterwards
        run_command(
            f"""ALTER TABLE "{NAMESPACE}".elsewhere
                OPTIONS (SET catalog_table_name 'owned')""",
            pg_conn,
        )
        for statement in [
            f"""INSERT INTO "{NAMESPACE}".elsewhere VALUES (2, 'b')""",
            f'DELETE FROM "{NAMESPACE}".elsewhere',
            f'TRUNCATE "{NAMESPACE}".elsewhere',
        ]:
            error = run_command(statement, pg_conn, raise_error=False)
            assert 'belongs to table "owned"' in str(error), statement
            pg_conn.rollback()
            run_command(
                f"""ALTER TABLE "{NAMESPACE}".elsewhere
                    OPTIONS (SET catalog_table_name 'owned')""",
                pg_conn,
            )
        pg_conn.rollback()

        run_command(f"""INSERT INTO "{NAMESPACE}".owned VALUES (2, 'b')""", pg_conn)
        pg_conn.commit()
        res = run_query(f'SELECT * FROM "{NAMESPACE}".owned ORDER BY id', pg_conn)
        assert res == [[1, "a"], [2, "b"]]
        pg_conn.commit()
    finally:
        pg_conn.rollback()
        run_command(
            f'DROP TABLE IF EXISTS "{NAMESPACE}".owned, "{NAMESPACE}".elsewhere',
            pg_conn,
        )
        pg_conn.commit()


def test_alter_after_write_rejected(pg_conn, shared_table):
    """Re-pointing a table would send its changes to another catalog table."""
    table, pg_name = shared_table

    conn = autocommit_conn()
    run_command("BEGIN", conn)
    run_command(f"INSERT INTO {pg_name} VALUES (63, 'pg-63')", conn)
    error = run_command(
        f"ALTER TABLE {pg_name} OPTIONS (SET catalog_table_name 'other')",
        conn,
        raise_error=False,
    )
    assert "cannot alter unmanaged REST catalog table" in str(error)
    run_command("ROLLBACK", conn)
    conn.close()

    assert catalog_rows(table) == [(1, "spark-1"), (2, "spark-2")]


def test_schema_change_by_other_engine(pg_conn, shared_table):
    table, pg_name = shared_table

    with table.update_schema() as update:
        update.add_column("extra", StringType())

    conn = autocommit_conn()
    for statement in [
        f"SELECT * FROM {pg_name}",
        f"INSERT INTO {pg_name} VALUES (70, 'pg-70')",
    ]:
        error = run_command(statement, conn, raise_error=False)
        assert "Schema mismatch between Iceberg and Postgres" in str(error)

    # attaching again picks up the new schema, and writes work again
    run_command(f"DROP TABLE {pg_name}", conn)
    run_command(
        f"""CREATE TABLE {pg_name} () USING iceberg
            WITH (catalog='rest', managed='false', catalog_table_name='{table.name()[-1]}')""",
        conn,
    )
    run_command(f"INSERT INTO {pg_name} VALUES (70, 'pg-70', 'x')", conn)
    res = run_query(f"SELECT id, val, extra FROM {pg_name} ORDER BY id", conn)
    conn.close()
    assert res == [[1, "spark-1", None], [2, "spark-2", None], [70, "pg-70", "x"]]


def test_partitioned_table_writes(
    pg_conn, rest_catalog, set_polaris_gucs, installcheck
):
    """
    New files go into the catalog's default partition spec, deletion files
    into the partition and spec of their data file, also after another engine
    changed the spec.
    """
    if installcheck:
        pytest.skip("needs the test Polaris server")

    import datetime

    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import BucketTransform, IdentityTransform, MonthTransform
    from pyiceberg.types import DateType

    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "val", StringType(), required=False),
        NestedField(3, "day", DateType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "val"))
    table = rest_catalog.create_table(
        f"{NAMESPACE}.partitioned", schema=schema, partition_spec=spec
    )

    # pyiceberg writes identity partitions without pyiceberg-core
    table.append(
        pyarrow.Table.from_pylist(
            [
                {
                    "id": id,
                    "val": "a" if id % 2 else "b",
                    "day": datetime.date(2026, id % 3 + 1, 15),
                }
                for id in range(1, 9)
            ],
            schema=table.schema().as_arrow(),
        )
    )

    pg_name = f'"{NAMESPACE}".partitioned'
    conn = autocommit_conn()

    def catalog_ids(row_filter="True"):
        table.refresh()
        rows = table.scan(row_filter=row_filter).to_arrow()
        return sorted(rows.column("id").to_pylist())

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )

        # rows of several partitions in one statement, and INSERT..SELECT
        run_command(
            f"""INSERT INTO {pg_name} VALUES
                    (10, 'a', '2026-01-02'), (11, 'b', '2026-02-03'), (12, 'c', '2026-05-06')""",
            conn,
        )
        run_command(
            f"INSERT INTO {pg_name} SELECT id + 100, val, day FROM {pg_name} WHERE id < 3",
            conn,
        )
        assert catalog_ids("val == 'c'") == [12]
        assert catalog_ids("val == 'a'") == [1, 3, 5, 7, 10, 101]

        # another engine moves the table to a spec with month and bucket
        # fields, which pyiceberg prunes by when it reads
        with table.update_spec() as update:
            update.add_field("day", MonthTransform(), "day_month")
            update.add_field("id", BucketTransform(4), "id_bucket")

        run_command(
            f"""BEGIN;
                INSERT INTO {pg_name} VALUES (20, 'a', '2026-01-01'), (21, 'b', '2026-07-01');
                DELETE FROM {pg_name} WHERE id IN (1, 2, 10, 21);
                UPDATE {pg_name} SET val = 'c', day = '2026-05-01' WHERE id = 3;
                COMMIT""",
            conn,
        )

        expected = [3, 4, 5, 6, 7, 8, 11, 12, 20, 101, 102]
        assert catalog_ids() == expected
        assert catalog_ids("val == 'a'") == [5, 7, 20, 101]
        assert catalog_ids("val == 'c'") == [3, 12]
        assert catalog_ids("day >= '2026-05-01'") == [3, 12]
        for id in expected:
            assert catalog_ids(f"id == {id}") == [id]

        # new data files are in the new spec, and the deletion files for the
        # files written before it in the old one
        files = table.inspect.files().to_pylist()
        specs_by_content = {}
        for file in files:
            specs_by_content.setdefault(file["content"], set()).add(file["spec_id"])
        assert specs_by_content[0] == {0, 1}
        assert specs_by_content[1] == {0}

        res = run_query(f"SELECT array_agg(id ORDER BY id) FROM {pg_name}", conn)
        assert res == [[expected]]
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.partitioned")


def test_unused_partition_spec_does_not_block_writes(
    rest_catalog, set_polaris_gucs, installcheck
):
    """
    A spec whose source column was dropped cannot be computed, but once no
    manifest of the snapshot uses it, writes do not need it.
    """
    if installcheck:
        pytest.skip("needs the test Polaris server")

    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "val", StringType(), required=False),
        NestedField(3, "region", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "region"))
    table = rest_catalog.create_table(
        f"{NAMESPACE}.unused_spec", schema=schema, partition_spec=spec
    )
    table.append(
        pyarrow.Table.from_pylist(
            [{"id": 1, "val": "old", "region": "eu"}], schema=table.schema().as_arrow()
        )
    )

    # move off the region spec, replace every file, then drop the column
    with table.update_spec() as update:
        update.remove_field("region")
    table.refresh()
    table.overwrite(
        pyarrow.Table.from_pylist(
            [{"id": 2, "val": "new", "region": None}], schema=table.schema().as_arrow()
        )
    )
    with table.update_schema() as update:
        update.delete_column("region")

    pg_name = f'"{NAMESPACE}".unused_spec'
    conn = autocommit_conn()

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )
        run_command(f"INSERT INTO {pg_name} VALUES (3, 'pg')", conn)
        run_command(f"DELETE FROM {pg_name} WHERE id = 2", conn)

        res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", conn)
        assert res == [[3, "pg"]]

        table.refresh()
        rows = table.scan().to_arrow().to_pylist()
        assert [(row["id"], row["val"]) for row in rows] == [(3, "pg")]
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.unused_spec")


def test_rewrite_other_engine_manifests(rest_catalog, set_polaris_gucs, installcheck):
    """
    Merging and rewriting manifests copies their entries into new ones. The
    entries of manifests pyiceberg wrote leave their sequence numbers to
    inheritance, and the copies have to carry them.
    """
    if installcheck:
        pytest.skip("needs the test Polaris server")

    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "val", StringType(), required=False),
    )
    table = rest_catalog.create_table(f"{NAMESPACE}.inherited", schema=schema)

    # two manifests of one file each, and a manifest of two files
    for ids in [[1], [2], [3, 4]]:
        table.append(
            pyarrow.Table.from_pylist(
                [{"id": id, "val": f"spark-{id}"} for id in ids],
                schema=table.schema().as_arrow(),
            )
        )

    pg_name = f'"{NAMESPACE}".inherited'
    conn = autocommit_conn()

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )

        # merges the single-file manifests into ours, then rewrites them to
        # remove a file
        run_command("SET pg_lake_iceberg.manifest_min_count_to_merge TO 2", conn)
        run_command(f"INSERT INTO {pg_name} VALUES (5, 'pg-5')", conn)
        run_command(f"DELETE FROM {pg_name} WHERE id = 1", conn)
        run_command("RESET pg_lake_iceberg.manifest_min_count_to_merge", conn)

        assert run_query(f"SELECT array_agg(id ORDER BY id) FROM {pg_name}", conn) == [
            [[2, 3, 4, 5]]
        ]
        table.refresh()
        assert sorted(table.scan().to_arrow().column("id").to_pylist()) == [2, 3, 4, 5]
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.inherited")


def test_managed_option_cannot_change(pg_conn, shared_table, with_default_location):
    table, pg_name = shared_table

    error = run_command(
        f"ALTER FOREIGN TABLE {pg_name} OPTIONS (SET managed 'true')",
        pg_conn,
        raise_error=False,
    )
    assert "can be changed: catalog_table_name" in str(error)
    pg_conn.rollback()

    # nor can a table pg_lake owns become a pointer to a table it does not
    run_command(
        f"CREATE TABLE \"{NAMESPACE}\".owned (id bigint) USING iceberg WITH (catalog='rest')",
        pg_conn,
    )
    pg_conn.commit()
    error = run_command(
        f"""ALTER FOREIGN TABLE "{NAMESPACE}".owned OPTIONS (ADD managed 'false',
            ADD catalog_namespace '{NAMESPACE}', ADD catalog_table_name 'owned')""",
        pg_conn,
        raise_error=False,
    )
    assert 'Changing option "managed" is not supported' in str(error)
    pg_conn.rollback()

    run_command(f'DROP TABLE "{NAMESPACE}".owned', pg_conn)
    pg_conn.commit()


def test_create_table_in_catalog(pg_conn, rest_catalog, set_polaris_gucs, installcheck):
    """
    CREATE TABLE with columns creates the table in the catalog when it does
    not exist, and then it is like any attached table: other engines see it
    and write it, and dropping it leaves it in the catalog.
    """
    if installcheck:
        pytest.skip("needs the test Polaris server")

    pg_name = f'"{NAMESPACE}".created_by_pg'
    conn = autocommit_conn()
    run_command(
        f"""CREATE TABLE {pg_name} (id bigint NOT NULL, val text)
            USING iceberg WITH (catalog='rest', managed='false')""",
        conn,
    )
    run_command(f"INSERT INTO {pg_name} VALUES (1, 'pg-1')", conn)

    table = rest_catalog.load_table(f"{NAMESPACE}.created_by_pg")
    assert [field.name for field in table.schema().fields] == ["id", "val"]
    assert table.schema().find_field("id").required

    external_append(table, [(2, "spark-2")])
    res = run_query(f"SELECT id, val FROM {pg_name} ORDER BY id", conn)
    assert res == [[1, "pg-1"], [2, "spark-2"]]

    # columns given for a table the catalog already has attach to it
    run_command(f"DROP TABLE {pg_name}", conn)
    run_command(
        f"""CREATE TABLE {pg_name} (id bigint NOT NULL, val text)
            USING iceberg WITH (catalog='rest', managed='false')""",
        conn,
    )
    res = run_query(f"SELECT count(*) FROM {pg_name}", conn)
    assert res == [[2]]

    run_command(f"DROP TABLE {pg_name}", conn)
    conn.close()
    assert catalog_rows(table) == [(1, "pg-1"), (2, "spark-2")]
    rest_catalog.drop_table(f"{NAMESPACE}.created_by_pg")


def test_more_write_paths(pg_conn, rest_catalog, set_polaris_gucs, installcheck):
    """CREATE TABLE AS, COPY from object storage, a PL/pgSQL exception block,
    and two external tables in one transaction."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    first_name = f'"{NAMESPACE}".more_first'
    second_name = f'"{NAMESPACE}".more_second'
    conn = autocommit_conn()

    try:
        run_command(
            f"""CREATE TABLE {first_name} USING iceberg
                WITH (catalog='rest', managed='false')
                AS SELECT s::bigint AS id, 'ctas-' || s AS val FROM generate_series(1, 3) s""",
            conn,
        )
        run_command(
            f"""CREATE TABLE {second_name} (id bigint, val text)
                USING iceberg WITH (catalog='rest', managed='false')""",
            conn,
        )
        first = rest_catalog.load_table(f"{NAMESPACE}.more_first")
        second = rest_catalog.load_table(f"{NAMESPACE}.more_second")
        assert catalog_rows(first) == [(1, "ctas-1"), (2, "ctas-2"), (3, "ctas-3")]

        run_command(
            f"""COPY (SELECT s::bigint AS id, 'copy-' || s AS val FROM generate_series(4, 5) s)
                TO 's3://{TEST_BUCKET}/external_writable/more.parquet'""",
            conn,
        )
        run_command(
            f"COPY {first_name} FROM 's3://{TEST_BUCKET}/external_writable/more.parquet'",
            conn,
        )

        # the inner block's insert is rolled back with its subtransaction
        run_command(
            f"""DO $$ BEGIN
                    INSERT INTO {second_name} VALUES (1, 'outer');
                    BEGIN
                        INSERT INTO {second_name} VALUES (2, 'inner');
                        RAISE EXCEPTION 'undo';
                    EXCEPTION WHEN others THEN NULL;
                    END;
                END $$""",
            conn,
        )

        # both tables commit together
        run_command(
            f"""BEGIN;
                DELETE FROM {first_name} WHERE id = 1;
                INSERT INTO {second_name} SELECT id, val FROM {first_name} WHERE id = 5;
                COMMIT""",
            conn,
        )

        assert catalog_rows(first) == [
            (2, "ctas-2"),
            (3, "ctas-3"),
            (4, "copy-4"),
            (5, "copy-5"),
        ]
        assert catalog_rows(second) == [(1, "outer"), (5, "copy-5")]
    finally:
        run_command(f"DROP TABLE IF EXISTS {first_name}, {second_name}", conn)
        conn.close()
        for table_name in ["more_first", "more_second"]:
            rest_catalog.drop_table(f"{NAMESPACE}.{table_name}")


def test_concurrent_postgres_writers(shared_table):
    """Two sessions that write the same table conflict like any two writers:
    the second to commit fails, and can retry."""
    table, pg_name = shared_table
    first_conn = open_pg_conn()
    second_conn = open_pg_conn()

    try:
        run_command(f"INSERT INTO {pg_name} VALUES (10, 'first')", first_conn)
        run_command(f"INSERT INTO {pg_name} VALUES (11, 'second')", second_conn)
        first_conn.commit()

        with pytest.raises(psycopg2.errors.SerializationFailure):
            second_conn.commit()
        second_conn.rollback()

        run_command(f"INSERT INTO {pg_name} VALUES (11, 'second')", second_conn)
        second_conn.commit()
    finally:
        first_conn.close()
        second_conn.close()

    assert catalog_rows(table) == [
        (1, "spark-1"),
        (2, "spark-2"),
        (10, "first"),
        (11, "second"),
    ]


def test_format_version_3_writes_rejected(rest_catalog, set_polaris_gucs, installcheck):
    """v3 tables need row lineage and deletion vectors, which pg_lake does not
    write, so writes stop before any file is written."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    schema = Schema(NestedField(1, "id", LongType(), required=False))
    table = rest_catalog.create_table(
        f"{NAMESPACE}.format_v3", schema=schema, properties={"format-version": "3"}
    )
    pg_name = f'"{NAMESPACE}".format_v3'
    conn = autocommit_conn()

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )
        for statement in [
            f"INSERT INTO {pg_name} VALUES (1)",
            f"DELETE FROM {pg_name}",
            f"TRUNCATE {pg_name}",
        ]:
            error = run_command(statement, conn, raise_error=False)
            assert "with Iceberg format version 3 is not supported" in str(
                error
            ), statement

        # reads still work, and nothing reached the catalog
        assert run_query(f"SELECT count(*) FROM {pg_name}", conn) == [[0]]
        table.refresh()
        assert table.current_snapshot() is None
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.format_v3")


def commit_equality_delete(spark, table_name, keys, partition_row=None):
    """Commit an equality delete on id for the given keys, as another engine
    would, in the partition of partition_row if given. The table's id is an
    int, because py4j passes Python ints to Java as Integer."""
    jvm = spark._jvm
    iceberg = jvm.org.apache.iceberg
    spark_table = iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, f"{server_params.SPARK_REST_CATALOG}.{table_name}"
    )
    names = jvm.java.util.ArrayList()
    names.add("id")
    key_schema = spark_table.schema().select(names)
    ids = spark.sparkContext._gateway.new_array(jvm.int, 1)
    ids[0] = spark_table.schema().findField("id").fieldId()
    factory = (
        getattr(iceberg.data, "GenericFileWriterFactory$Builder")(spark_table)
        .equalityFieldIds(ids)
        .equalityDeleteRowSchema(key_schema)
        .build()
    )
    output = iceberg.encryption.EncryptedFiles.encryptedOutput(
        spark_table.io().newOutputFile(
            f"{spark_table.location()}/data/equality-delete.parquet"
        ),
        iceberg.encryption.EncryptionKeyMetadata.empty(),
    )
    partition = None
    if partition_row is not None:
        row = iceberg.data.GenericRecord.create(spark_table.schema())
        for name, value in partition_row.items():
            row.setField(name, value)
        partition = iceberg.PartitionKey(spark_table.spec(), spark_table.schema())
        partition.partition(row)
    writer = factory.newEqualityDeleteWriter(output, spark_table.spec(), partition)
    try:
        for key in keys:
            record = iceberg.data.GenericRecord.create(key_schema)
            record.setField("id", key)
            writer.write(record)
    finally:
        writer.close()
    spark_table.newRowDelta().addDeletes(writer.toDeleteFile()).commit()


def affected(conn, statement):
    cur = conn.cursor()
    cur.execute(statement)
    count = cur.rowcount
    cur.close()
    return count


@pytest.mark.parametrize("pushdown", ["on", "off"])
@pytest.mark.parametrize("transaction", [True, False], ids=["block", "autocommit"])
def test_writes_with_equality_deletes(
    rest_catalog,
    spark_rest_catalog,
    set_polaris_gucs,
    installcheck,
    pushdown,
    transaction,
):
    """Another engine's equality deletes apply to the reads of UPDATE and
    DELETE and to rows the transaction inserted, and stay in place for the
    other engine."""
    if installcheck:
        pytest.skip("needs the test Polaris server and Spark")

    table_name = f"{NAMESPACE}.equality_{'block' if transaction else 'auto'}_{pushdown}"
    table = rest_catalog.create_table(
        table_name,
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=True),
            NestedField(2, "val", StringType(), required=False),
        ),
    )
    table.append(
        pyarrow.Table.from_pylist(
            [
                {"id": id, "val": val}
                for id, val in [(1, "a"), (2, "gone"), (3, "b"), (4, "c")]
            ],
            schema=pyarrow.schema(
                [
                    pyarrow.field("id", pyarrow.int32(), nullable=False),
                    pyarrow.field("val", pyarrow.string()),
                ]
            ),
        )
    )
    commit_equality_delete(spark_rest_catalog, table_name, [2])

    pg_name = f'"{NAMESPACE}".{table_name.split(".")[1]}'
    conn = autocommit_conn()

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )
        run_command(f"SET pg_lake_table.enable_full_query_pushdown = {pushdown}", conn)
        if transaction:
            run_command("BEGIN", conn)

        run_command(f"INSERT INTO {pg_name} VALUES (5, 'new')", conn)
        # the inserted row is read along with the rows the deletes leave
        assert run_query(f"SELECT * FROM {pg_name} ORDER BY id", conn) == [
            [1, "a"],
            [3, "b"],
            [4, "c"],
            [5, "new"],
        ]

        # a deleted row is not updated or deleted
        assert (
            affected(conn, f"UPDATE {pg_name} SET val = 'changed' WHERE id IN (1, 2)")
            == 1
        )
        assert affected(conn, f"DELETE FROM {pg_name} WHERE id IN (2, 4)") == 1
        # the transaction's own row
        assert affected(conn, f"DELETE FROM {pg_name} WHERE id = 5") == 1
        # a new row with a deleted key is visible, since it is newer than the delete
        assert affected(conn, f"UPDATE {pg_name} SET id = 2 WHERE id = 3") == 1

        expected = [[1, "changed"], [2, "b"]]
        assert run_query(f"SELECT * FROM {pg_name} ORDER BY id", conn) == expected

        if transaction:
            run_command("COMMIT", conn)
            transaction = False
        assert run_query(f"SELECT * FROM {pg_name} ORDER BY id", conn) == expected

        # the other engine reads the same rows, so its equality delete is kept
        spark_name = f"{server_params.SPARK_REST_CATALOG}.{table_name}"
        spark_rest_catalog.sql(f"REFRESH TABLE {spark_name}")
        rows = spark_rest_catalog.sql(
            f"SELECT id, val FROM {spark_name} ORDER BY id"
        ).collect()
        assert [list(row) for row in rows] == expected
    finally:
        if transaction:
            run_command("ROLLBACK", conn)
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(table_name)


def test_writes_with_partition_scoped_equality_deletes(
    rest_catalog, spark_rest_catalog, set_polaris_gucs, installcheck
):
    """A delete in one partition gives the scan several read groups: UPDATE
    and DELETE find their rows across all of them, and an INSERT..SELECT in
    the transaction reads the rows it inserted before."""
    if installcheck:
        pytest.skip("needs the test Polaris server and Spark")

    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    table_name = f"{NAMESPACE}.equality_partitioned"
    table = rest_catalog.create_table(
        table_name,
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=True),
            NestedField(2, "val", StringType(), required=False),
            NestedField(3, "part", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(3, 1000, IdentityTransform(), "part")
        ),
    )
    table.append(
        pyarrow.Table.from_pylist(
            [
                {"id": id, "val": f"{part}{id}", "part": part}
                for part in ["x", "y"]
                for id in [1, 2, 3]
            ],
            schema=pyarrow.schema(
                [
                    pyarrow.field("id", pyarrow.int32(), nullable=False),
                    pyarrow.field("val", pyarrow.string()),
                    pyarrow.field("part", pyarrow.string()),
                ]
            ),
        )
    )
    # deletes id 1 in partition x only
    commit_equality_delete(spark_rest_catalog, table_name, [1], {"part": "x"})

    pg_name = f'"{NAMESPACE}".equality_partitioned'
    conn = autocommit_conn()
    in_transaction = False

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )
        run_command("BEGIN", conn)
        in_transaction = True

        run_command(f"INSERT INTO {pg_name} VALUES (4, 'x4', 'x')", conn)
        # id 1 is deleted in x, so only y's row is updated
        assert affected(conn, f"UPDATE {pg_name} SET val = 'changed' WHERE id = 1") == 1
        # rows of both snapshot groups and of the transaction's files
        assert affected(conn, f"DELETE FROM {pg_name} WHERE id IN (2, 4)") == 3
        # reads the rows the transaction wrote
        run_command(
            f"INSERT INTO {pg_name} SELECT id + 10, val, part FROM {pg_name}", conn
        )

        expected = [
            [1, "changed", "y"],
            [3, "x3", "x"],
            [3, "y3", "y"],
            [11, "changed", "y"],
            [13, "x3", "x"],
            [13, "y3", "y"],
        ]
        query = f"SELECT id, val, part FROM {pg_name} ORDER BY id, part"
        assert run_query(query, conn) == expected

        run_command("COMMIT", conn)
        in_transaction = False
        assert run_query(query, conn) == expected

        spark_name = f"{server_params.SPARK_REST_CATALOG}.{table_name}"
        spark_rest_catalog.sql(f"REFRESH TABLE {spark_name}")
        rows = spark_rest_catalog.sql(
            f"SELECT id, val, part FROM {spark_name} ORDER BY id, part"
        ).collect()
        assert [list(row) for row in rows] == expected
    finally:
        if in_transaction:
            run_command("ROLLBACK", conn)
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(table_name)


def test_decimal_columns_keep_precision(rest_catalog, set_polaris_gucs, installcheck):
    """Other engines name decimals "decimal(10, 2)", which is not a divergence."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "amount", DecimalType(10, 2), required=False),
        NestedField(3, "rate", DecimalType(10, 6), required=False),
    )
    table = rest_catalog.create_table(f"{NAMESPACE}.decimals", schema=schema)
    pg_name = f'"{NAMESPACE}".decimals'
    conn = autocommit_conn()

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )
        run_command(f"INSERT INTO {pg_name} VALUES (1, 12.34, 1.234567)", conn)

        assert run_query(f"SELECT amount::text, rate::text FROM {pg_name}", conn) == [
            ["12.34", "1.234567"]
        ]

        # the other engine can still read the file we wrote
        table.refresh()
        rows = table.scan().to_arrow().to_pylist()
        assert [(str(row["amount"]), str(row["rate"])) for row in rows] == [
            ("12.34", "1.234567")
        ]
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.decimals")


@pytest.mark.parametrize(
    "field, detail",
    [
        (NestedField(2, "c_fixed", FixedType(4), required=False), "Iceberg type fixed"),
        (
            NestedField(
                2,
                "s",
                StructType(
                    NestedField(3, "a", LongType(), required=True),
                    NestedField(4, "b", StringType(), required=False),
                ),
                required=False,
            ),
            "has a required nested field",
        ),
    ],
)
def test_unsupported_write_schema_rejected(
    rest_catalog, set_polaris_gucs, installcheck, field, detail
):
    """Columns we cannot write correctly stop the write before any file."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    schema = Schema(NestedField(1, "id", LongType(), required=False), field)
    table = rest_catalog.create_table(f"{NAMESPACE}.unsupported_write", schema=schema)
    pg_name = f'"{NAMESPACE}".unsupported_write'
    conn = autocommit_conn()

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='rest', managed='false')",
            conn,
        )
        error = run_command(
            f"INSERT INTO {pg_name} (id) VALUES (1)", conn, raise_error=False
        )
        assert detail in str(error)

        table.refresh()
        assert table.current_snapshot() is None

        # deletes and truncation write no column values
        run_command(f"DELETE FROM {pg_name} WHERE id = 1", conn)
        run_command(f"TRUNCATE {pg_name}", conn)
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        rest_catalog.drop_table(f"{NAMESPACE}.unsupported_write")


class _RecordingProxy(BaseHTTPRequestHandler):
    """Forwards to Polaris and records the path of each commit it forwards.
    It first runs the callables in before_commit, and answers a forwarded
    commit with commit_status instead of the catalog's answer if set."""

    commits = []
    before_commit = []
    commit_status = None

    def _is_commit(self):
        if self.command != "POST":
            return False
        if self.path.endswith("/transactions/commit"):
            return True
        # a commit to one table, rather than a table creation
        parts = self.path.split("?")[0].rstrip("/").split("/")
        return len(parts) >= 4 and parts[-2] == "tables" and parts[-4] == "namespaces"

    def _forward(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else None
        is_commit = self._is_commit()

        if is_commit:
            while type(self).before_commit:
                type(self).before_commit.pop(0)()

        upstream = (
            f"http://{server_params.POLARIS_HOSTNAME}:{server_params.POLARIS_PORT}"
            + self.path
        )
        request = urllib.request.Request(upstream, data=body, method=self.command)
        for name, value in self.headers.items():
            if name.lower() not in ("host", "content-length", "connection"):
                request.add_header(name, value)
        try:
            with urllib.request.urlopen(request) as response:
                status, payload = response.status, response.read()
        except urllib.error.HTTPError as error:
            status, payload = error.code, error.read()

        if is_commit:
            type(self).commits.append(self.path)
            if type(self).commit_status is not None:
                status, payload = type(self).commit_status, b""

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = do_DELETE = do_HEAD = _forward

    def log_message(self, *args):
        pass


def start_recording_proxy():
    """Starts a _RecordingProxy of its own, and returns it and its handler
    class, which holds the commits it forwarded."""
    handler = type(
        "Proxy",
        (_RecordingProxy,),
        {"commits": [], "before_commit": [], "commit_status": None},
    )
    proxy = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    return proxy, handler


def create_proxy_server(superuser_conn, server, proxy, options=""):
    creds = json.loads(Path(server_params.POLARIS_PRINCIPAL_CREDS_FILE).read_text())
    run_command(
        f"""
        CREATE SERVER {server} TYPE 'rest' FOREIGN DATA WRAPPER iceberg_catalog
            OPTIONS (rest_endpoint 'http://127.0.0.1:{proxy.server_port}/api/catalog'
                     {options});
        CREATE USER MAPPING FOR PUBLIC SERVER {server}
            OPTIONS (client_id '{creds["credentials"]["clientId"]}',
                     client_secret '{creds["credentials"]["clientSecret"]}');
        GRANT USAGE ON FOREIGN SERVER {server} TO PUBLIC;
        """,
        superuser_conn,
    )
    superuser_conn.commit()


def test_commit_answered_503_is_not_retried(
    pg_conn, superuser_conn, rest_catalog, set_polaris_gucs, installcheck
):
    """A gateway can answer 503 after the catalog applied the commit, so a
    retry would get 409 and ask the user to apply the changes again."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    schema = Schema(NestedField(1, "id", LongType(), required=False))
    table = rest_catalog.create_table(f"{NAMESPACE}.commit_503", schema=schema)
    pg_name = f'"{NAMESPACE}".commit_503'
    server = "external_commit_503"

    proxy, handler = start_recording_proxy()
    handler.commit_status = 503
    conn = autocommit_conn()

    try:
        create_proxy_server(superuser_conn, server, proxy)

        run_command(
            f"""CREATE TABLE {pg_name} () USING iceberg
                WITH (catalog='{server}', managed='false',
                      catalog_namespace='{NAMESPACE}', catalog_table_name='commit_503')""",
            conn,
        )
        try:
            run_command(f"INSERT INTO {pg_name} VALUES (1)", conn)
            assert False, "the commit should have failed"
        except psycopg2.Error as error:
            assert error.pgcode == "08007", error.pgerror

        # sent once, as a multi-table commit by default, and applied
        assert len(handler.commits) == 1
        assert handler.commits[0].endswith("/transactions/commit")
        table.refresh()
        assert table.scan().to_arrow().to_pylist() == [{"id": 1}]
    finally:
        run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        superuser_conn.rollback()
        run_command(f"DROP SERVER IF EXISTS {server} CASCADE", superuser_conn)
        superuser_conn.commit()
        proxy.shutdown()
        rest_catalog.drop_table(f"{NAMESPACE}.commit_503")


@pytest.fixture
def single_commit_tables(superuser_conn, rest_catalog, set_polaris_gucs, installcheck):
    """Two unmanaged tables on a catalog server with multi_table_commit
    'false', behind a proxy that records the commits."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    server = "single_table_commit"
    names = ["single_commit_a", "single_commit_b"]
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "val", StringType(), required=False),
    )
    tables = [
        rest_catalog.create_table(f"{NAMESPACE}.{name}", schema=schema)
        for name in names
    ]
    for table in tables:
        external_append(table, [(1, "spark-1")])

    proxy, handler = start_recording_proxy()
    conn = autocommit_conn()

    try:
        create_proxy_server(
            superuser_conn, server, proxy, ", multi_table_commit 'false'"
        )
        for name in names:
            run_command(
                f"""CREATE TABLE "{NAMESPACE}".{name} () USING iceberg
                    WITH (catalog='{server}', managed='false',
                          catalog_namespace='{NAMESPACE}', catalog_table_name='{name}')""",
                conn,
            )
        handler.commits.clear()

        yield handler, tables, [f'"{NAMESPACE}".{name}' for name in names]
    finally:
        for name in names:
            run_command(f'DROP TABLE IF EXISTS "{NAMESPACE}".{name}', conn)
        conn.close()
        superuser_conn.rollback()
        run_command(f"DROP SERVER IF EXISTS {server} CASCADE", superuser_conn)
        superuser_conn.commit()
        proxy.shutdown()
        for name in names:
            rest_catalog.drop_table(f"{NAMESPACE}.{name}")


def test_single_table_commit(single_commit_tables):
    """Without multi-table commits, a transaction commits its changes to
    the table's own endpoint."""
    handler, (table, _), (pg_name, other_name) = single_commit_tables
    base_snapshot = table.current_snapshot().snapshot_id
    conn = autocommit_conn()

    try:
        run_command("BEGIN", conn)
        run_command(f"INSERT INTO {pg_name} VALUES (10, 'pg-10'), (11, 'pg-11')", conn)
        run_command(f"UPDATE {pg_name} SET val = 'pg-upd' WHERE id = 11", conn)
        run_command(f"DELETE FROM {pg_name} WHERE id = 10", conn)
        # reading another table of the catalog is fine
        run_query(f"SELECT count(*) FROM {other_name}", conn)
        run_command("COMMIT", conn)
    finally:
        conn.close()

    assert len(handler.commits) == 1
    assert handler.commits[0].endswith(
        f"/namespaces/{NAMESPACE}/tables/single_commit_a"
    )

    table.refresh()
    assert table.current_snapshot().parent_snapshot_id == base_snapshot
    assert catalog_rows(table) == [(1, "spark-1"), (11, "pg-upd")]


def test_single_table_commit_conflict(single_commit_tables):
    """The table endpoint rejects a commit on a snapshot that is no longer
    current with 409, like the multi-table one."""
    handler, (table, _), (pg_name, _) = single_commit_tables

    # the other engine commits while our commit is in flight
    handler.before_commit.append(lambda: external_append(table, [(41, "spark-41")]))

    conn = autocommit_conn()
    try:
        with pytest.raises(
            psycopg2.errors.SerializationFailure, match="due to a concurrent change"
        ):
            run_command(f"INSERT INTO {pg_name} VALUES (40, 'pg-40')", conn)

        assert catalog_rows(table) == [(1, "spark-1"), (41, "spark-41")]

        # a retry reads the new snapshot and commits on top of it
        run_command(f"INSERT INTO {pg_name} VALUES (40, 'pg-40')", conn)
    finally:
        conn.close()

    assert len(handler.commits) == 2
    assert catalog_rows(table) == [(1, "spark-1"), (40, "pg-40"), (41, "spark-41")]


def test_single_table_commit_answered_503(single_commit_tables):
    handler, (table, _), (pg_name, _) = single_commit_tables
    handler.commit_status = 503

    conn = autocommit_conn()
    try:
        with pytest.raises(psycopg2.Error) as error:
            run_command(f"INSERT INTO {pg_name} VALUES (50, 'pg-50')", conn)
        assert error.value.pgcode == "08007", error.value.pgerror
    finally:
        conn.close()

    # sent once, and applied
    assert len(handler.commits) == 1
    assert catalog_rows(table) == [(1, "spark-1"), (50, "pg-50")]


def test_single_table_commit_second_table_rejected(single_commit_tables):
    """A transaction cannot modify a second table, whichever way it writes
    it, before that table writes any file."""
    handler, tables, (pg_name, other_name) = single_commit_tables
    conn = autocommit_conn()
    expected = "in one transaction"

    try:
        for statements in [
            [
                f"INSERT INTO {pg_name} VALUES (10, 'pg-10')",
                f"INSERT INTO {other_name} VALUES (10, 'pg-10')",
            ],
            [
                f"DELETE FROM {pg_name} WHERE id = 1",
                f"UPDATE {other_name} SET val = 'pg-upd'",
            ],
            [
                f"INSERT INTO {pg_name} VALUES (10, 'pg-10')",
                f"INSERT INTO {other_name} SELECT * FROM {pg_name}",
            ],
            [f"TRUNCATE {pg_name}, {other_name}"],
            [
                f"""WITH moved AS (DELETE FROM {pg_name} RETURNING *)
                    INSERT INTO {other_name} SELECT * FROM moved"""
            ],
            # rolling back to a savepoint does not forget the first table
            [
                "SAVEPOINT s",
                f"INSERT INTO {pg_name} VALUES (10, 'pg-10')",
                "ROLLBACK TO SAVEPOINT s",
                f"INSERT INTO {other_name} VALUES (10, 'pg-10')",
            ],
        ]:
            run_command("BEGIN", conn)
            *first, last = statements
            for statement in first:
                run_command(statement, conn)
            with pytest.raises(
                psycopg2.errors.FeatureNotSupported, match=expected
            ) as error:
                run_command(last, conn)
            assert "commits one table per transaction" in str(error.value), statements
            run_command("ROLLBACK", conn)
    finally:
        conn.close()

    assert handler.commits == []
    for table in tables:
        assert catalog_rows(table) == [(1, "spark-1")]


def test_single_table_commit_managed_tables(
    superuser_conn, rest_catalog, set_polaris_gucs, installcheck
):
    """Managed tables of a catalog without multi-table commits are published
    to the table's own endpoint, one table per transaction."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    server = "single_commit_managed"
    names = ["single_managed_a", "single_managed_b"]
    pg_a, pg_b = [f'"{NAMESPACE}".{name}' for name in names]

    proxy, handler = start_recording_proxy()
    conn = autocommit_conn()

    def published_ids(name):
        table = rest_catalog.load_table(f"{NAMESPACE}.{name}")
        return sorted(row["id"] for row in table.scan().to_arrow().to_pylist())

    try:
        create_proxy_server(
            superuser_conn,
            server,
            proxy,
            f""", managed 'true', multi_table_commit 'false',
                  location_prefix 's3://{TEST_BUCKET}'""",
        )
        for pg_name in [pg_a, pg_b]:
            run_command(
                f"CREATE TABLE {pg_name} (id bigint) USING iceberg WITH (catalog='{server}')",
                conn,
            )
        handler.commits.clear()

        run_command(f"INSERT INTO {pg_a} VALUES (1)", conn)
        assert len(handler.commits) == 1
        assert handler.commits[0].endswith(f"/namespaces/{NAMESPACE}/tables/{names[0]}")
        assert published_ids(names[0]) == [1]

        # a second table is refused before it writes any file
        run_command("BEGIN", conn)
        run_command(f"INSERT INTO {pg_a} VALUES (2)", conn)
        with pytest.raises(
            psycopg2.errors.FeatureNotSupported, match="in one transaction"
        ) as error:
            run_command(f"INSERT INTO {pg_b} VALUES (2)", conn)
        assert "commits one table per transaction" in str(error.value)
        run_command("ROLLBACK", conn)

        # rolling back to a savepoint forgets the first table
        run_command("BEGIN", conn)
        run_command("SAVEPOINT s", conn)
        run_command(f"INSERT INTO {pg_a} VALUES (3)", conn)
        run_command("ROLLBACK TO SAVEPOINT s", conn)
        run_command(f"INSERT INTO {pg_b} VALUES (3)", conn)
        run_command("COMMIT", conn)

        assert len(handler.commits) == 2
        assert handler.commits[1].endswith(f"/namespaces/{NAMESPACE}/tables/{names[1]}")
        assert published_ids(names[0]) == [1]
        assert published_ids(names[1]) == [3]
        assert run_query(f"SELECT id FROM {pg_a}", conn) == [[1]]
    finally:
        for pg_name in [pg_a, pg_b]:
            run_command(f"DROP TABLE IF EXISTS {pg_name}", conn)
        conn.close()
        superuser_conn.rollback()
        run_command(f"DROP SERVER IF EXISTS {server} CASCADE", superuser_conn)
        superuser_conn.commit()
        proxy.shutdown()
        for name in names:
            if rest_catalog.table_exists(f"{NAMESPACE}.{name}"):
                rest_catalog.drop_table(f"{NAMESPACE}.{name}")


def test_create_table_in_catalog_rejected(
    pg_conn, rest_catalog, set_polaris_gucs, installcheck
):
    if installcheck:
        pytest.skip("needs the test Polaris server")

    # a type Iceberg would hand back as another one
    conn = autocommit_conn()
    error = run_command(
        f"""CREATE TABLE "{NAMESPACE}".bad_type (id bigint, val varchar(10))
            USING iceberg WITH (catalog='rest', managed='false')""",
        conn,
        raise_error=False,
    )
    conn.close()
    assert "is stored in Iceberg as" in str(error)

    # the catalog would create it outside the transaction
    error = run_command(
        f"""CREATE TABLE "{NAMESPACE}".in_block (id bigint)
            USING iceberg WITH (catalog='rest', managed='false')""",
        pg_conn,
        raise_error=False,
    )
    assert "in a transaction block" in str(error)
    pg_conn.rollback()

    tables = [name for _, name in rest_catalog.list_tables(NAMESPACE)]
    assert "bad_type" not in tables and "in_block" not in tables


def test_unmanaged_catalog_server(
    pg_conn, superuser_conn, app_user, rest_catalog, set_polaris_gucs, installcheck
):
    """The tables of a catalog server are unmanaged unless the server has
    managed 'true', since pg_lake may not be allowed to maintain them."""
    if installcheck:
        pytest.skip("needs the test Polaris server")

    server = "unmanaged_server"
    managed_server = "managed_server"
    creds = json.loads(Path(server_params.POLARIS_PRINCIPAL_CREDS_FILE).read_text())
    endpoint = f"http://{server_params.POLARIS_HOSTNAME}:{server_params.POLARIS_PORT}/api/catalog"

    del superuser_conn.notices[:]
    for name, extra in [(server, ""), (managed_server, ", managed 'true'")]:
        run_command(
            f"""
            CREATE SERVER {name} TYPE 'rest' FOREIGN DATA WRAPPER iceberg_catalog
                OPTIONS (rest_endpoint '{endpoint}',
                         location_prefix 's3://{TEST_BUCKET}'{extra});
            CREATE USER MAPPING FOR PUBLIC SERVER {name}
                OPTIONS (client_id '{creds["credentials"]["clientId"]}',
                         client_secret '{creds["credentials"]["clientSecret"]}');
            GRANT USAGE ON FOREIGN SERVER {name} TO PUBLIC;
            """,
            superuser_conn,
        )
    superuser_conn.commit()

    # only the server without the option tells that its tables are unmanaged
    notices = [n for n in superuser_conn.notices if "not managed by pg_lake" in n]
    assert len(notices) == 1 and f'"{server}"' in notices[0]

    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "val", StringType(), required=False),
    )
    table = rest_catalog.create_table(f"{NAMESPACE}.on_unmanaged_server", schema=schema)
    external_append(table, [(1, "spark-1")])
    pg_name = f'"{NAMESPACE}".on_unmanaged_server'

    conn = open_pg_conn(app_user)
    conn.autocommit = True

    try:
        # attaching without managed='false' still gives an unmanaged table
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='{server}')",
            pg_conn,
        )
        pg_conn.commit()
        res = run_query(
            f"""SELECT option_value FROM pg_foreign_table,
                       pg_options_to_table(ftoptions)
                WHERE ftrelid = '{pg_name}'::regclass AND option_name = 'managed'""",
            pg_conn,
        )
        assert res == [["false"]]

        run_command(f"INSERT INTO {pg_name} VALUES (2, 'pg-2')", pg_conn)
        pg_conn.commit()
        assert catalog_rows(table) == [(1, "spark-1"), (2, "pg-2")]
        res = run_query(
            f"SELECT count(*) FROM lake_table.files WHERE table_name = '{pg_name}'::regclass",
            pg_conn,
        )
        assert res == [[0]]
        pg_conn.commit()

        # and it is an attach, so it can follow a write to an unmanaged table
        run_command(f"INSERT INTO {pg_name} VALUES (3, 'pg-3')", pg_conn)
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".on_unmanaged_server_again () USING iceberg
                WITH (catalog='{server}', catalog_table_name='on_unmanaged_server')""",
            pg_conn,
        )
        pg_conn.rollback()

        # a table with columns is created in the catalog as an unmanaged table
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".created_on_unmanaged_server (id bigint)
                USING iceberg WITH (catalog='{server}')""",
            conn,
        )
        run_command(
            f"""INSERT INTO "{NAMESPACE}".created_on_unmanaged_server VALUES (1)""",
            conn,
        )
        created = rest_catalog.load_table(f"{NAMESPACE}.created_on_unmanaged_server")
        assert [row["id"] for row in created.scan().to_arrow().to_pylist()] == [1]

        error = run_command(
            f"""CREATE TABLE "{NAMESPACE}".managed_on_unmanaged_server (id bigint)
                USING iceberg WITH (catalog='{server}', managed='true')""",
            conn,
            raise_error=False,
        )
        assert f'catalog server "{server}" only has unmanaged tables' in str(error)

        # read_only tables are fine
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".read_only_on_unmanaged_server () USING iceberg
                WITH (catalog='{server}', read_only='true',
                      catalog_table_name='on_unmanaged_server')""",
            conn,
        )

        # a server with tables pg_lake keeps the files of stays managed
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".managed_on_server (id bigint)
                USING iceberg WITH (catalog='{managed_server}')""",
            conn,
        )
        res = run_query(
            f"""SELECT count(*) FROM pg_foreign_table, pg_options_to_table(ftoptions)
                WHERE ftrelid = '"{NAMESPACE}".managed_on_server'::regclass
                  AND option_name = 'managed'""",
            superuser_conn,
        )
        assert res == [[0]]
        for alter in ["SET managed 'false'", "DROP managed"]:
            error = run_command(
                f"ALTER SERVER {managed_server} OPTIONS ({alter})",
                superuser_conn,
                raise_error=False,
            )
            assert "while it has managed iceberg tables" in str(error), alter
            superuser_conn.rollback()
    finally:
        pg_conn.rollback()
        superuser_conn.rollback()
        for name in [
            "on_unmanaged_server",
            "on_unmanaged_server_again",
            "created_on_unmanaged_server",
            "read_only_on_unmanaged_server",
            "managed_on_server",
        ]:
            run_command(f'DROP TABLE IF EXISTS "{NAMESPACE}".{name}', conn)
        conn.close()
        run_command(
            f"DROP SERVER IF EXISTS {server}, {managed_server} CASCADE", superuser_conn
        )
        superuser_conn.commit()
        for name in ["on_unmanaged_server", "created_on_unmanaged_server"]:
            if rest_catalog.table_exists(f"{NAMESPACE}.{name}"):
                rest_catalog.drop_table(f"{NAMESPACE}.{name}")


def test_snowflake_catalog_is_unmanaged(pg_conn, rest_catalog, set_polaris_gucs):
    """catalog='snowflake' is the built-in REST catalog with only unmanaged
    tables, while catalog='rest' keeps its managed tables."""
    if rest_catalog is None:
        pytest.skip("needs the test Polaris server")

    schema = Schema(
        NestedField(1, "ID", LongType(), required=True),
        NestedField(2, "VAL", StringType(), required=False),
    )
    table = rest_catalog.create_table(f"{NAMESPACE}.sf_attached", schema=schema)
    pg_name = f'"{NAMESPACE}".sf_attached'
    conn = autocommit_conn()

    def table_options(name):
        return dict(
            run_query(
                f"""SELECT option_name, option_value FROM pg_foreign_table,
                           pg_options_to_table(ftoptions)
                    WHERE ftrelid = '{name}'::regclass""",
                conn,
            )
        )

    try:
        run_command(
            f"CREATE TABLE {pg_name} () USING iceberg WITH (catalog='snowflake')",
            conn,
        )
        options = table_options(pg_name)
        assert options["managed"] == "false"

        # written by column name, so the names stay those of the catalog
        assert "lowercase_column_names" not in options
        run_command(f"""INSERT INTO {pg_name} ("ID", "VAL") VALUES (1, 'pg-1')""", conn)
        table.refresh()
        assert table.scan().to_arrow().to_pylist() == [{"ID": 1, "VAL": "pg-1"}]
        res = run_query(
            f"SELECT count(*) FROM lake_table.files WHERE table_name = '{pg_name}'::regclass",
            conn,
        )
        assert res == [[0]]

        # with columns, the table is created in the catalog as unmanaged
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".sf_created (id bigint)
                USING iceberg WITH (catalog='snowflake')""",
            conn,
        )
        assert table_options(f'"{NAMESPACE}".sf_created')["managed"] == "false"
        run_command(f'INSERT INTO "{NAMESPACE}".sf_created VALUES (1)', conn)
        created = rest_catalog.load_table(f"{NAMESPACE}.sf_created")
        assert [row["id"] for row in created.scan().to_arrow().to_pylist()] == [1]

        error = run_command(
            f"""CREATE TABLE "{NAMESPACE}".sf_managed (id bigint)
                USING iceberg WITH (catalog='snowflake', managed='true')""",
            conn,
            raise_error=False,
        )
        assert 'catalog "snowflake" only has unmanaged tables' in str(error)
        assert "Use catalog 'rest'" in str(error)

        # catalog='rest' is still managed
        run_command(
            f"""CREATE TABLE "{NAMESPACE}".rest_managed (id bigint)
                USING iceberg WITH (catalog='rest')""",
            conn,
        )
        assert "managed" not in table_options(f'"{NAMESPACE}".rest_managed')
    finally:
        for name in ["sf_attached", "sf_created", "sf_managed", "rest_managed"]:
            run_command(f'DROP TABLE IF EXISTS "{NAMESPACE}".{name}', conn)
        conn.close()
        for name in ["sf_attached", "sf_created"]:
            if rest_catalog.table_exists(f"{NAMESPACE}.{name}"):
                rest_catalog.drop_table(f"{NAMESPACE}.{name}")


def test_horizon_catalog_has_no_managed_tables(
    superuser_conn, rest_catalog, set_polaris_gucs
):
    """With horizon authentication the built-in catalog maintains its tables
    itself, so pg_lake neither creates managed tables there nor changes or
    vacuums the ones from before."""
    if rest_catalog is None:
        pytest.skip("needs the test Polaris server")

    pg_name = f'"{NAMESPACE}".horizon_managed'
    run_command(
        f"CREATE TABLE {pg_name} (id bigint) USING iceberg WITH (catalog='rest')",
        superuser_conn,
    )
    run_command(f"INSERT INTO {pg_name} VALUES (1)", superuser_conn)
    superuser_conn.commit()

    try:
        run_command(
            "SET pg_lake_iceberg.rest_catalog_auth_type TO 'horizon'", superuser_conn
        )
        superuser_conn.commit()

        for catalog in ["rest", "snowflake"]:
            error = run_command(
                f"""CREATE TABLE "{NAMESPACE}".horizon_new (id bigint) USING iceberg
                    WITH (catalog='{catalog}', managed='true')""",
                superuser_conn,
                raise_error=False,
            )
            assert f'catalog "{catalog}" only has unmanaged tables' in str(error)
            assert "horizon authentication" in str(error)
            superuser_conn.rollback()

        # writes to a managed table from before are refused, before any file
        # is written
        expected = 'cannot modify managed table "horizon_managed"'
        for statement in [
            f"INSERT INTO {pg_name} VALUES (2)",
            f"INSERT INTO {pg_name} SELECT s FROM generate_series(2, 3) s",
            f"UPDATE {pg_name} SET id = 2",
            f"DELETE FROM {pg_name}",
            f"TRUNCATE {pg_name}",
        ]:
            error = run_command(statement, superuser_conn, raise_error=False)
            assert expected in str(error), statement
            assert "Copy its rows into a new table" in str(error), statement
            superuser_conn.rollback()

        # its rows can still be read, to copy them out as the hint says
        res = run_query(f"SELECT id FROM {pg_name}", superuser_conn)
        assert res == [[1]]

        with pytest.raises(psycopg2.errors.FeatureNotSupported, match=expected):
            superuser_conn.cursor().copy_expert(
                f"COPY {pg_name} FROM STDIN", io.StringIO("2\n")
            )
        superuser_conn.rollback()

        # DDL that changes the table metadata, by commit at the latest
        with pytest.raises(psycopg2.errors.FeatureNotSupported, match=expected):
            run_command(f"ALTER TABLE {pg_name} ADD COLUMN val text", superuser_conn)
            superuser_conn.commit()
        superuser_conn.rollback()

        # it can still be dropped
        run_command(f"DROP TABLE {pg_name}", superuser_conn)
        superuser_conn.rollback()

        # VACUUM skips the table
        superuser_conn.autocommit = True
        del superuser_conn.notices[:]
        run_command(f"VACUUM {pg_name}", superuser_conn)
        assert any("skipping vacuum" in n for n in superuser_conn.notices)
    finally:
        superuser_conn.autocommit = False
        superuser_conn.rollback()
        run_command("RESET pg_lake_iceberg.rest_catalog_auth_type", superuser_conn)
        run_command(f"DROP TABLE IF EXISTS {pg_name}", superuser_conn)
        superuser_conn.commit()


def test_upgrade_keeps_catalog_servers_managed(superuser_conn):
    """Updating pg_lake_iceberg from 3.7 adds managed 'true' to the catalog
    servers that have no managed option, so their tables stay managed."""
    dbname = "upgrade_managed_servers"
    superuser_conn.rollback()
    superuser_conn.autocommit = True
    run_command(f"DROP DATABASE IF EXISTS {dbname} WITH (FORCE)", superuser_conn)
    run_command(f"CREATE DATABASE {dbname}", superuser_conn)

    conn = open_pg_conn_to_db(dbname)
    conn.autocommit = True
    try:
        run_command(
            f"""
            CREATE EXTENSION pg_lake_iceberg VERSION '3.7' CASCADE;
            CREATE SERVER before_upgrade TYPE 'rest' FOREIGN DATA WRAPPER iceberg_catalog
                OPTIONS (rest_endpoint 'http://localhost:1/api/catalog');
            CREATE SERVER unmanaged_before_upgrade TYPE 'rest'
                FOREIGN DATA WRAPPER iceberg_catalog
                OPTIONS (rest_endpoint 'http://localhost:1/api/catalog', managed 'false');
            ALTER EXTENSION pg_lake_iceberg UPDATE;
            """,
            conn,
        )
        res = run_query(
            """SELECT srvname, option_value
               FROM pg_foreign_server
               JOIN pg_foreign_data_wrapper fdw ON fdw.oid = srvfdw
               LEFT JOIN LATERAL pg_options_to_table(srvoptions) o
                 ON o.option_name = 'managed'
               WHERE fdw.fdwname = 'iceberg_catalog' AND srvname LIKE '%before_upgrade'
               ORDER BY srvname""",
            conn,
        )
        assert [tuple(r) for r in res] == [
            ("before_upgrade", "true"),
            ("unmanaged_before_upgrade", "false"),
        ]
    finally:
        conn.close()
        run_command(f"DROP DATABASE IF EXISTS {dbname} WITH (FORCE)", superuser_conn)
        superuser_conn.autocommit = False
