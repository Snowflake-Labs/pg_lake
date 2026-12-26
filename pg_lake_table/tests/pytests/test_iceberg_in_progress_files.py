import pytest
from utils_pytest import *

TEST_TABLE_NAMESPACE = "test_iceberg_in_progress_files_nsp"

transaction_isolation = [("read committed"), ("repeatable read"), ("serializable")]


# insert + update + delete with rollback
@pytest.mark.parametrize("isolation_level", transaction_isolation)
def test_in_progress_files_1(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    isolation_level,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    table_name = create_iceberg_table

    run_command(f"SET transaction_isolation TO '{isolation_level}'", pg_conn)

    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    run_command(
        "SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');",
        pg_conn,
    )

    # some inserts
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1),(2),(3),(4)",
        pg_conn,
    )
    run_command(f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (2)", pg_conn)
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} SELECT i FROM generate_series(0,100)i",
        pg_conn,
    )
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} SELECT i FROM generate_series(0,100)i",
        pg_conn,
    )

    # merge-on-read / positional update + delete
    run_command(
        f"UPDATE {TEST_TABLE_NAMESPACE}.{table_name} SET id = 0 WHERE id < 2", pg_conn
    )
    run_command(
        f"DELETE FROM {TEST_TABLE_NAMESPACE}.{table_name} WHERE id < 5", pg_conn
    )

    # copy-on-write update/delete
    run_command(
        f"UPDATE {TEST_TABLE_NAMESPACE}.{table_name} SET id = 0 WHERE id < 50", pg_conn
    )
    run_command(
        f"DELETE FROM {TEST_TABLE_NAMESPACE}.{table_name} WHERE id < 75", pg_conn
    )

    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    # re-set isolation level
    run_command(f"SET transaction_isolation TO '{isolation_level}'", pg_conn)

    results = run_query(
        f"SELECT count(*) FROM {TEST_TABLE_NAMESPACE}.{table_name}", pg_conn
    )
    assert results[0][0] == 0

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 18

    distinct_id_count = run_query(
        f"SELECT count(DISTINCT operation_id) FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert distinct_id_count[0][0] == 1

    run_command_outside_tx(
        [
            f"SET transaction_isolation TO '{isolation_level}'",
            f"VACUUM {TEST_TABLE_NAMESPACE}.{table_name}",
        ],
        pg_conn,
    )

    pg_conn.commit()
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


# insert + truncate with rollback
def test_in_progress_files_2(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    table_name = create_iceberg_table

    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    run_command(
        "SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');",
        pg_conn,
    )

    # some inserts
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1),(2),(3),(4)",
        pg_conn,
    )

    run_command(f"TRUNCATE {TEST_TABLE_NAMESPACE}.{table_name}", pg_conn)

    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    results = run_query(
        f"SELECT count(*) FROM {TEST_TABLE_NAMESPACE}.{table_name}", pg_conn
    )
    assert results[0][0] == 0

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 1

    run_command_outside_tx([f"VACUUM {TEST_TABLE_NAMESPACE}.{table_name}"], pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


# manifest compaction with rollback
def test_in_progress_files_3(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    run_command(
        "SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');",
        pg_conn,
    )

    table_name = create_iceberg_table

    # trigger manifest compaction after 2nd insert
    run_command(f"SET pg_lake_iceberg.manifest_min_count_to_merge TO 2", pg_conn)
    run_command(f"SET pg_lake_iceberg.enable_manifest_merge_on_write TO on", pg_conn)

    # some inserts
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1),(2),(3),(4)",
        pg_conn,
    )
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1),(2),(3),(4)",
        pg_conn,
    )
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1),(2),(3),(4)",
        pg_conn,
    )

    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    results = run_query(
        f"SELECT count(*) FROM {TEST_TABLE_NAMESPACE}.{table_name}", pg_conn
    )
    assert results[0][0] == 0

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 6

    run_command_outside_tx(
        [f"VACUUM FULL {TEST_TABLE_NAMESPACE}.{table_name}"], pg_conn
    )
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


# insert + savepoint + insert + rollback to savepoint; rollback
@pytest.mark.parametrize("isolation_level", transaction_isolation)
def test_in_progress_files_4(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    isolation_level,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    table_name = create_iceberg_table

    run_command(f"SET transaction_isolation TO '{isolation_level}'", pg_conn)

    run_command(
        "SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');",
        pg_conn,
    )

    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1),(2),(3),(4)",
        pg_conn,
    )
    run_command(f"SAVEPOINT s1;", pg_conn)
    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (10),(20),(30),(40)",
        pg_conn,
    )
    run_command(f"ROLLBACK TO SAVEPOINT s1;", pg_conn)
    run_command(f"SET transaction_isolation TO '{isolation_level}'", pg_conn)

    run_command(
        f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (100),(200),(300),(400)",
        pg_conn,
    )

    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    results = run_query(
        f"SELECT count(*) FROM {TEST_TABLE_NAMESPACE}.{table_name}", pg_conn
    )
    assert results[0][0] == 0

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 6

    run_command_outside_tx(
        [
            f"SET transaction_isolation TO '{isolation_level}'",
            f"VACUUM {TEST_TABLE_NAMESPACE}.{table_name}",
        ],
        pg_conn,
    )

    pg_conn.commit()
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


# insert + savepoint + insert + rollback to savepoint; commit
@pytest.mark.parametrize("isolation_level", transaction_isolation)
def test_in_progress_files_5(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    isolation_level,
):

    table_name = create_iceberg_table

    run_command(f"SET transaction_isolation TO '{isolation_level}'", pg_conn)

    run_command(f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1)", pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )

    run_command(f"SAVEPOINT s1;", pg_conn)
    run_command(f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (2)", pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )

    run_command(f"ROLLBACK TO SAVEPOINT s1;", pg_conn)

    run_command(f"SET transaction_isolation TO '{isolation_level}'", pg_conn)

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )

    run_command(f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (3)", pg_conn)

    pg_conn.commit()

    results = run_query(
        f"SELECT * FROM {TEST_TABLE_NAMESPACE}.{table_name} ORDER BY 1", pg_conn
    )
    assert results == [[1], [3]]

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )

    assert len(in_progress_file_paths) == 1

    run_command_outside_tx(
        [
            f"SET transaction_isolation TO '{isolation_level}'",
            f"VACUUM {TEST_TABLE_NAMESPACE}.{table_name}",
        ],
        pg_conn,
    )

    pg_conn.commit()
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


# pass relevant GUCs
def test_in_progress_files_6(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    table_name = create_iceberg_table

    run_command(
        "SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');",
        pg_conn,
    )

    for i in range(0, 70):
        run_command(
            f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES ({i})", pg_conn
        )

    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )

    assert len(in_progress_file_paths) == 73

    vacuum_commands = [
        "SET pg_lake_table.max_file_removals_per_vacuum TO 50",
        f"VACUUM {TEST_TABLE_NAMESPACE}.{table_name};",
    ]

    # first, remove max_file_removals_per_vacuum(50) entries
    run_command_outside_tx(vacuum_commands, pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 23

    # then, the set the max_file_removals_per_vacuum to 25
    run_command_outside_tx(vacuum_commands, pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    assert_iceberg_s3_file_consistency(pg_conn, s3, TEST_TABLE_NAMESPACE, table_name)


# non-iceberg tables
def test_in_progress_files_7(s3, pg_conn, extension, create_helper_functions):

    table_name = "test_in_progress_files_8"

    # Set up the foreign table
    location = f"s3://{TEST_BUCKET}/test_in_progress_files_8/folder"
    run_command(
        f"""
	    CREATE FOREIGN TABLE {table_name} (a int) SERVER pg_lake OPTIONS (location '{location}', writable 'true', format 'parquet');
	""",
        pg_conn,
    )
    pg_conn.commit()

    run_command(f"""INSERT INTO {table_name} VALUES (1)""", pg_conn)
    pg_conn.rollback()

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '{location}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 1

    # now, flush and see all gone
    run_command(f"SELECT lake_engine.flush_in_progress_queue()", pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files WHERE path ilike '{location}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0


def test_in_progress_files_8(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    table_name = create_iceberg_table

    # todo: improve this by passing the WHERE path ILIKE location
    # show at first the queue is empty
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files  WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    # injection_points_set_local activates injection point only for this process (not for base worker tx)
    # this will rollback due to injection point at precommit hook
    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    run_command(
        f"""
            SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');
			CREATE TABLE {TEST_TABLE_NAMESPACE}.{table_name}_second USING pg_lake_iceberg AS SELECT i FROM generate_series(0,1000)i;
			ALTER FOREIGN TABLE {TEST_TABLE_NAMESPACE}.{table_name}_second OPTIONS (ADD autovacuum_enabled 'false');
		""",
        pg_conn,
    )
    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files ", pg_conn
    )
    assert len(in_progress_file_paths) > 1

    # we should be able to flush, and all should go
    run_command(f"SELECT lake_engine.flush_in_progress_queue()", pg_conn)
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files", pg_conn
    )
    assert len(in_progress_file_paths) == 0


# VACUUM (ICEBERG) gets rid of dropped tables' in_progress records
def test_in_progress_files_9(
    s3,
    pg_conn,
    extension,
    create_iceberg_table,
    create_helper_functions,
    create_injection_extension,
):

    # injection points only supported with 17+
    if get_pg_version_num(pg_conn) < 170000:
        return

    table_name = create_iceberg_table

    # nothing in the in_progress_file
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files  WHERE path ilike '%{table_name}%'",
        pg_conn,
    )
    assert len(in_progress_file_paths) == 0

    run_command(
        f"""
			CREATE TABLE {TEST_TABLE_NAMESPACE}.{table_name}_second USING pg_lake_iceberg AS SELECT i FROM generate_series(0,1000)i;
			ALTER FOREIGN TABLE {TEST_TABLE_NAMESPACE}.{table_name}_second OPTIONS (ADD autovacuum_enabled 'false');
        """,
        pg_conn,
    )
    pg_conn.commit()

    # injection_points_set_local activates injection point only for this process (not for base worker tx)
    # this will rollback due to injection point at precommit hook
    run_command(f"""SELECT public.injection_points_set_local();""", pg_conn)
    pg_conn.commit()

    run_command(
        f"""SELECT public.injection_points_attach('after-apply-iceberg-changes', 'error');
                    INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} VALUES (1);
                    INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name}_second VALUES (1);
                """,
        pg_conn,
    )
    error = run_command("COMMIT;", pg_conn, raise_error=False)
    assert "after-apply-iceberg-changes" in error

    run_command(
        f"SELECT public.injection_points_detach('after-apply-iceberg-changes')", pg_conn
    )
    pg_conn.commit()

    # make sure both tables have entries in the in_progress_file
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files", pg_conn
    )
    paths = {entry["path"] for entry in in_progress_file_paths}
    expected_substrings = {f"{table_name}", f"{table_name}_second"}

    # Assert that each expected substring is found in at least one path
    assert len(paths) > 2 and all(
        any(expected in path for path in paths) for expected in expected_substrings
    ), f"Missing expected substrings in paths: {expected_substrings}"

    # now, drop the _second table
    run_command(f"DROP TABLE {TEST_TABLE_NAMESPACE}.{table_name}_second", pg_conn)
    pg_conn.commit()

    # we should be able to VACUUUM, and all should go
    # and VACUUM is safe to run inside a bg worker
    run_command_outside_tx(
        [f"SELECT extension_base.run_attached($$VACUUM (ICEBERG)$$)"], pg_conn
    )
    in_progress_file_paths = run_query(
        f"SELECT path FROM lake_engine.in_progress_files", pg_conn
    )
    assert len(in_progress_file_paths) == 0


def test_flush_requeues_the_files_it_could_not_remove(s3, superuser_conn, extension):
    """flush_in_progress_queue reports the paths remote storage removed, and
    hands a path it could not remove to the deletion queue.

    The in-progress row is the only record that the file exists, so dropping it
    after a failed attempt would leave the object behind with nothing left to
    retry it. This table has nowhere to record an attempt, so the retry belongs
    to the deletion queue, which has a retry count and a clock. Reporting the
    path would be wrong either way -- the warning right above says the removal
    failed.
    """
    prefix = f"s3://{TEST_BUCKET}/test_in_progress_files_removed_only"
    removable_path = f"{prefix}/removable.parquet"

    bucket, key = parse_s3_path(removable_path)
    s3.put_object(Bucket=bucket, Key=key, Body=b"x")

    run_command(
        f"INSERT INTO lake_engine.in_progress_files (path, operation_id, is_prefix) "
        f"VALUES ('{removable_path}', 0, false)",
        superuser_conn,
    )
    superuser_conn.commit()

    flushed = run_query(
        "SELECT * FROM lake_engine.flush_in_progress_queue()", superuser_conn
    )
    assert {row[0] for row in flushed} == {removable_path}

    # the file the flush reported is the one that actually went
    assert "Contents" not in s3.list_objects_v2(Bucket=bucket, Prefix=key)

    remaining = run_query(
        f"SELECT path FROM lake_engine.in_progress_files "
        f"WHERE path OPERATOR(pg_catalog.=) '{removable_path}'",
        superuser_conn,
    )
    assert remaining == []
    superuser_conn.commit()

    # A path no filesystem can remove: an unknown scheme falls through to the
    # local filesystem, where removing something absent is an error rather than
    # the no-op it is on an object store. Keeping the failure local also keeps
    # the test off the network.
    unremovable_path = (
        "nosuchfs://test_in_progress_files_removed_only/unremovable.parquet"
    )

    run_command(
        f"INSERT INTO lake_engine.in_progress_files (path, operation_id, is_prefix) "
        f"VALUES ('{unremovable_path}', 0, false)",
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        flushed = run_query(
            "SELECT * FROM lake_engine.flush_in_progress_queue()", superuser_conn
        )
        assert {row[0] for row in flushed} == set()

        # the in-progress queue is done with the path, having handed it over
        remaining = run_query(
            f"SELECT path FROM lake_engine.in_progress_files "
            f"WHERE path OPERATOR(pg_catalog.=) '{unremovable_path}'",
            superuser_conn,
        )
        assert remaining == []

        # the deletion queue has it, with the failed attempt recorded and no
        # table of its own, so the dropped-table pass retries it on the retry
        # interval
        requeued = run_query(
            f"SELECT table_name::pg_catalog.oid, retry_count, is_prefix, "
            f"last_attempt_at IS NOT NULL "
            f"FROM lake_engine.deletion_queue "
            f"WHERE path OPERATOR(pg_catalog.=) '{unremovable_path}'",
            superuser_conn,
        )
        assert requeued == [[0, 1, False, True]]
    finally:
        # Leave nothing behind, whether or not the assertions above held. A
        # path that cannot be removed stops a drain before it reaches the
        # paths behind it, and VACUUM FULL skips the retry interval, so a row
        # left here would fail every later test in this database that waits
        # for its own files to go.
        superuser_conn.rollback()
        run_command(
            f"DELETE FROM lake_engine.in_progress_files "
            f"WHERE path OPERATOR(pg_catalog.=) '{unremovable_path}'",
            superuser_conn,
        )
        run_command(
            f"DELETE FROM lake_engine.deletion_queue "
            f"WHERE path OPERATOR(pg_catalog.=) '{unremovable_path}'",
            superuser_conn,
        )
        superuser_conn.commit()


# more than the 50 records that one pass of VACUUM looks at
FILES_PER_LOAD = 60


def in_progress_paths(table_name, conn):
    rows = run_query(
        f"SELECT path FROM lake_engine.in_progress_files "
        f"WHERE path LIKE '%/{table_name}/%'",
        conn,
    )
    conn.commit()
    return {row["path"] for row in rows}


def assert_files_exist(s3, paths, expected):
    for path in paths:
        bucket, key = parse_s3_path(path)
        found = "Contents" in s3.list_objects_v2(Bucket=bucket, Prefix=key)
        assert found == expected, path


def assert_loaded(table_name, conn, expected_count):
    rows = run_query(
        f"SELECT id FROM {TEST_TABLE_NAMESPACE}.{table_name} ORDER BY id", conn
    )
    conn.commit()
    assert [row["id"] for row in rows] == list(range(1, expected_count + 1))


def vacuum_with_open_loads(command, isolation_level="read committed"):
    """Run VACUUM the way autovacuum does, without waiting for a load to end.

    A VACUUM that repeats the same pass runs into the statement timeout.
    """
    run_command_outside_tx(
        [
            f"SET default_transaction_isolation TO '{isolation_level}'",
            "SET lock_timeout TO '1s'",
            "SET statement_timeout TO '20s'",
            command,
        ]
    )


@pytest.mark.parametrize(
    "loads",
    [
        ["open"],
        ["open", "failed"],
        ["failed", "open"],
        ["open", "failed", "open", "failed"],
    ],
    ids="-".join,
)
def test_vacuum_skips_the_files_of_open_loads(
    s3, pg_conn, extension, create_partitioned_tables, start_load, loads
):
    tables = create_partitioned_tables(len(loads))
    conns = [start_load(table) for table in tables]
    paths = [in_progress_paths(table, pg_conn) for table in tables]
    assert all(len(load_paths) >= FILES_PER_LOAD for load_paths in paths)

    for load, conn in zip(loads, conns):
        if load == "failed":
            conn.rollback()

    vacuum_with_open_loads("VACUUM (ICEBERG)")

    for load, table, load_paths in zip(loads, tables, paths):
        still_open = load == "open"
        remaining = load_paths if still_open else set()
        assert in_progress_paths(table, pg_conn) == remaining
        assert_files_exist(s3, load_paths, expected=still_open)

    for load, conn in zip(loads, conns):
        if load == "open":
            conn.commit()

    for load, table in zip(loads, tables):
        assert in_progress_paths(table, pg_conn) == set()
        assert_loaded(table, pg_conn, FILES_PER_LOAD if load == "open" else 0)


@pytest.mark.parametrize("isolation_level", transaction_isolation)
def test_vacuum_of_a_table_with_an_open_load(
    s3, pg_conn, extension, create_partitioned_tables, start_load, isolation_level
):
    (table,) = create_partitioned_tables(1)

    start_load(table).rollback()
    failed_paths = in_progress_paths(table, pg_conn)

    open_load = start_load(table)
    open_paths = in_progress_paths(table, pg_conn) - failed_paths

    vacuum_with_open_loads(f"VACUUM {TEST_TABLE_NAMESPACE}.{table}", isolation_level)

    assert in_progress_paths(table, pg_conn) == open_paths
    assert_files_exist(s3, failed_paths, expected=False)

    open_load.commit()
    assert_loaded(table, pg_conn, FILES_PER_LOAD)


def test_flush_skips_the_files_of_open_loads(
    s3, pg_conn, extension, create_partitioned_tables, start_load
):
    open_table, failed_table = create_partitioned_tables(2)

    open_load = start_load(open_table)
    open_paths = in_progress_paths(open_table, pg_conn)

    start_load(failed_table).rollback()
    failed_paths = in_progress_paths(failed_table, pg_conn)

    flushed = run_query("SELECT * FROM lake_engine.flush_in_progress_queue()", pg_conn)
    pg_conn.commit()

    flushed_paths = {row[0] for row in flushed}
    assert failed_paths <= flushed_paths
    assert not open_paths & flushed_paths
    assert in_progress_paths(open_table, pg_conn) == open_paths

    open_load.commit()
    assert_loaded(open_table, pg_conn, FILES_PER_LOAD)


# Sequence number to generate unique table names
table_counter = 0


# we need to generate unique table names
# otherwise we cannot call assert_iceberg_s3_file_consistency()
# as the s3 bucket would have artifacts from earlier tests
@pytest.fixture
def generate_table_name():
    global table_counter
    table_counter += 1

    TEST_TABLE_NAME = "test_iceberg_in_progress_files_" + str(table_counter)

    return f"{TEST_TABLE_NAME}_" + str(table_counter)


@pytest.fixture
def create_iceberg_table(pg_conn, s3, with_default_location, generate_table_name):
    table_name = generate_table_name  # Get the generated table name

    # Create schema and table
    run_command(f"CREATE SCHEMA {TEST_TABLE_NAMESPACE}", pg_conn)
    run_command(
        f"""
			CREATE TABLE {TEST_TABLE_NAMESPACE}.{table_name} (id int) USING pg_lake_iceberg;
			ALTER FOREIGN TABLE {TEST_TABLE_NAMESPACE}.{table_name} OPTIONS (ADD autovacuum_enabled 'false');
        """,
        pg_conn,
    )

    pg_conn.commit()

    yield table_name  # Yield the table name for further operations in the test

    # Rollback and clean up after test
    pg_conn.rollback()
    run_command(f"DROP SCHEMA {TEST_TABLE_NAMESPACE} CASCADE", pg_conn)
    pg_conn.commit()


@pytest.fixture
def create_partitioned_tables(pg_conn, s3, with_default_location, generate_table_name):
    """Create tables that get one file per row."""
    run_command(f"CREATE SCHEMA {TEST_TABLE_NAMESPACE}", pg_conn)
    pg_conn.commit()

    def create_tables(count):
        tables = [f"{generate_table_name}_{i}" for i in range(count)]
        for table in tables:
            run_command(
                f"CREATE TABLE {TEST_TABLE_NAMESPACE}.{table} (id int) "
                f"USING pg_lake_iceberg "
                f"WITH (partition_by = 'id', autovacuum_enabled = false, "
                f"location = 's3://{TEST_BUCKET}/{table}/')",
                pg_conn,
            )
        pg_conn.commit()
        return tables

    yield create_tables

    pg_conn.rollback()
    run_command(f"DROP SCHEMA {TEST_TABLE_NAMESPACE} CASCADE", pg_conn)
    pg_conn.commit()


# depends on the tables so that its connections are closed before the DROP SCHEMA
@pytest.fixture
def start_load(create_partitioned_tables):
    """Write FILES_PER_LOAD files in a transaction that is left open."""
    conns = []

    def start(table_name):
        conn = open_pg_conn()
        conns.append(conn)
        run_command(
            f"INSERT INTO {TEST_TABLE_NAMESPACE}.{table_name} "
            f"SELECT i FROM generate_series(1,{FILES_PER_LOAD})i",
            conn,
        )
        return conn

    yield start

    for conn in conns:
        conn.close()


@pytest.fixture(scope="module")
def create_helper_functions(superuser_conn):
    # These tests reach find_all_referenced_files through the shared
    # iceberg_get_referenced_files helper on a non-superuser connection.
    # find_all_referenced_files is owned by pg_lake_iceberg and REVOKEd from
    # public by the migration; just grant EXECUTE back for tests.
    run_command(
        "GRANT EXECUTE ON FUNCTION lake_iceberg.find_all_referenced_files(text) TO public;",
        superuser_conn,
    )
    superuser_conn.commit()
    yield
