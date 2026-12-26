import pytest
from utils_pytest import *

SCHEMA = "test_data_file_pruning_row_id"

# Iceberg's reserved field ids for the row lineage columns _row_id and
# _last_updated_sequence_number.
ROW_ID_FIELD_ID = 2147483540
LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2147483539

EXPLAIN = "EXPLAIN (analyze, verbose, format json) "

# The results must not depend on pruning: with it off the file is always read,
# and the footer bounds are still fetched while partition pruning is on.
PRUNING_MODES = {
    "pruning_on": [],
    "data_file_pruning_off": ["pg_lake_table.enable_data_file_pruning"],
    "all_pruning_off": [
        "pg_lake_table.enable_data_file_pruning",
        "pg_lake_table.enable_partition_pruning",
    ],
}


@pytest.fixture(params=PRUNING_MODES.keys())
def pruning_mode(request):
    settings = PRUNING_MODES[request.param]

    run_command_outside_tx(
        [f"ALTER SYSTEM SET {setting} TO off;" for setting in settings]
        + ["SELECT pg_reload_conf()"]
    )

    yield request.param

    run_command_outside_tx(
        [f"ALTER SYSTEM RESET {setting}" for setting in settings]
        + ["SELECT pg_reload_conf()"]
    )


def expected_files_scanned(pruning_mode):
    """Files a query matching no row scans: none when pruned, else the one file."""
    return "0" if pruning_mode == "pruning_on" else "1"


def test_row_id_ahead_of_columns(
    pg_conn, pgduck_conn, add_files_procedure, with_default_location, pruning_mode
):
    """
    With _row_id ahead of a and b in the file, each column must still be pruned
    on its own bounds. Given the bounds of the column before it, a and b would
    look out of range for values the file holds, and the file would be skipped.
    """
    create_external_table(
        pg_conn,
        pgduck_conn,
        f"row_id_first_{pruning_mode}",
        "a bigint, b bigint",
        "SELECT 1000 + i AS _row_id, i AS a, 100 + i AS b FROM range(1, 11) t(i)",
        f"'_row_id': {ROW_ID_FIELD_ID}, 'a': 1, 'b': 2",
    )

    result = run_query(
        f"SELECT sum(a), sum(b) FROM {SCHEMA}.row_id_first_{pruning_mode}", pg_conn
    )
    assert result == [[55, 1055]]

    result = run_query(
        f"SELECT count(*) FROM {SCHEMA}.row_id_first_{pruning_mode} WHERE a = 5",
        pg_conn,
    )
    assert result[0][0] == 1

    result = run_query(
        f"SELECT count(*) FROM {SCHEMA}.row_id_first_{pruning_mode} WHERE b = 105",
        pg_conn,
    )
    assert result[0][0] == 1

    results = run_query(
        f"{EXPLAIN} SELECT * FROM {SCHEMA}.row_id_first_{pruning_mode} WHERE a = 50",
        pg_conn,
    )
    assert fetch_data_files_used(results) == expected_files_scanned(pruning_mode)


def test_row_id_between_columns(
    pg_conn, pgduck_conn, add_files_procedure, with_default_location, pruning_mode
):
    """
    With _row_id between a and ts in the file, ts must keep its own bounds.
    Given _row_id's integers instead, casting the bounds to timestamptz fails.
    """
    create_external_table(
        pg_conn,
        pgduck_conn,
        f"row_id_middle_{pruning_mode}",
        "a bigint, ts timestamptz",
        "SELECT i AS a, 1000 + i AS _row_id, "
        "TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_days(CAST(i AS INTEGER)) AS ts "
        "FROM range(1, 11) t(i)",
        f"'a': 1, '_row_id': {ROW_ID_FIELD_ID}, 'ts': 2",
    )

    result = run_query(
        f"SELECT count(*) FROM {SCHEMA}.row_id_middle_{pruning_mode} "
        "WHERE ts >= '2026-01-06 00:00:00+00'",
        pg_conn,
    )
    assert result[0][0] == 6

    results = run_query(
        f"{EXPLAIN} SELECT * FROM {SCHEMA}.row_id_middle_{pruning_mode} "
        "WHERE ts >= '2027-01-01 00:00:00+00'",
        pg_conn,
    )
    assert fetch_data_files_used(results) == expected_files_scanned(pruning_mode)


def test_row_lineage_columns_as_a_compaction_writes_them(
    pg_conn, pgduck_conn, add_files_procedure, with_default_location, pruning_mode
):
    """
    A compaction that keeps row lineage materializes both lineage columns:
    _row_id lands between the columns and _last_updated_sequence_number after
    them. Every column must keep its own bounds, whatever its type; given its
    neighbour's, the boolean and timestamptz columns fail to cast and the text
    column is pruned on a number.
    """
    create_external_table(
        pg_conn,
        pgduck_conn,
        f"row_lineage_compacted_{pruning_mode}",
        "kind text, a bigint, flag boolean, ts timestamptz",
        "SELECT CASE WHEN i % 2 = 0 THEN 'I' ELSE 'D' END AS kind, "
        "1000 + i AS _row_id, i AS a, i % 3 = 0 AS flag, "
        "TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_days(CAST(i AS INTEGER)) AS ts, "
        "2 AS _last_updated_sequence_number "
        "FROM range(1, 11) t(i)",
        f"'kind': 1, '_row_id': {ROW_ID_FIELD_ID}, 'a': 2, 'flag': 3, 'ts': 4, "
        f"'_last_updated_sequence_number': {LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID}",
    )

    for predicate, expected in [
        ("kind = 'I'", 5),
        ("a = 5", 1),
        ("flag", 3),
        ("ts >= '2026-01-06 00:00:00+00'", 6),
    ]:
        result = run_query(
            f"SELECT count(*) FROM {SCHEMA}.row_lineage_compacted_{pruning_mode} WHERE {predicate}",
            pg_conn,
        )
        assert result[0][0] == expected, predicate


def test_columns_in_a_different_order_than_the_table(
    pg_conn, pgduck_conn, add_files_procedure, with_default_location, pruning_mode
):
    """
    The file lays out b before a, the reverse of the table. Bounds are matched
    by field id, so each column must still be pruned on its own bounds.
    """
    create_external_table(
        pg_conn,
        pgduck_conn,
        f"reordered_{pruning_mode}",
        "a bigint, b text",
        "SELECT 'v' || (100 + i) AS b, i AS a FROM range(1, 11) t(i)",
        "'b': 2, 'a': 1",
    )

    for predicate, expected in [("a = 5", 1), ("b = 'v105'", 1), ("a > 5", 5)]:
        result = run_query(
            f"SELECT count(*) FROM {SCHEMA}.reordered_{pruning_mode} WHERE {predicate}",
            pg_conn,
        )
        assert result[0][0] == expected, predicate

    results = run_query(
        f"{EXPLAIN} SELECT * FROM {SCHEMA}.reordered_{pruning_mode} WHERE a = 50",
        pg_conn,
    )
    assert fetch_data_files_used(results) == expected_files_scanned(pruning_mode)


def test_columns_without_bounds_in_the_manifest(
    pg_conn, add_files_procedure, with_default_location, pruning_mode
):
    """
    With column_stats_mode 'none' the manifest has no bounds for any column, so
    an external table over it cannot prune, and must still return every match.
    """
    run_command(
        f"""
        CREATE TABLE {SCHEMA}.no_bounds_internal_{pruning_mode} (a bigint, b text)
        USING iceberg WITH (autovacuum_enabled = 'false', column_stats_mode = 'none');
        INSERT INTO {SCHEMA}.no_bounds_internal_{pruning_mode}
          SELECT i, 'v' || i FROM generate_series(1, 10) i;
        """,
        pg_conn,
    )
    pg_conn.commit()

    metadata_location = run_query(
        f"""
        SELECT metadata_location FROM iceberg_tables
        WHERE table_namespace = '{SCHEMA}'
          AND table_name = 'no_bounds_internal_{pruning_mode}'
        """,
        pg_conn,
    )[0][0]
    run_command(
        f"CREATE FOREIGN TABLE {SCHEMA}.no_bounds_{pruning_mode} () "
        f"SERVER pg_lake OPTIONS (path '{metadata_location}')",
        pg_conn,
    )
    pg_conn.commit()

    result = run_query(
        f"SELECT count(*) FROM {SCHEMA}.no_bounds_{pruning_mode} WHERE a = 5", pg_conn
    )
    assert result[0][0] == 1

    results = run_query(
        f"{EXPLAIN} SELECT * FROM {SCHEMA}.no_bounds_{pruning_mode} WHERE a = 50",
        pg_conn,
    )
    assert fetch_data_files_used(results) == "1"


def test_uuid_and_bytea_bounds_from_the_footer(
    pg_conn, pgduck_conn, add_files_procedure, with_default_location
):
    """
    The bounds of a blob in the footer have quotes, a backslash and bytes that
    are not text.
    """
    create_external_table(
        pg_conn,
        pgduck_conn,
        "uuid_and_bytea",
        "u uuid, b bytea",
        "SELECT printf('%d0000000-0000-4000-8000-000000000000', i)::UUID AS u, "
        "CASE WHEN i = 1 THEN '\\x5C\\x27\\x22\\x0A'::BLOB ELSE '\\xFF'::BLOB END AS b "
        "FROM range(1, 10) t(i)",
        "'u': 1, 'b': 2",
    )
    for where, rows, files in [
        ("u = '90000000-0000-4000-8000-000000000000'", 1, "1"),
        ("u = 'a0000000-0000-4000-8000-000000000000'", 0, "0"),
        ("b = '\\x5c27220a'", 1, "1"),
        ("b < '\\x5c27220a'", 0, "0"),
        ("b > '\\xff'", 0, "0"),
    ]:
        # the file has no split_offsets, so the external table always reads it
        for table, expected in (("_internal", files), ("", "1")):
            query = f"SELECT * FROM {SCHEMA}.uuid_and_bytea{table} WHERE {where}"
            assert len(run_query(query, pg_conn)) == rows
            assert (
                fetch_data_files_used(run_query(EXPLAIN + query, pg_conn)) == expected
            )


def create_external_table(pg_conn, pgduck_conn, name, columns, file_query, field_ids):
    """
    Write file_query to a Parquet file with the given field ids, add it to an
    Iceberg table, which records the file's footer bounds in its manifest entry,
    and read it through an external table over that table's metadata, whose
    pruning takes the bounds from the manifest.
    """
    url = f"s3://{TEST_BUCKET}/{SCHEMA}/{name}.parquet"
    run_command(
        f"COPY ({file_query}) TO '{url}' (FORMAT parquet, FIELD_IDS {{{field_ids}}})",
        pgduck_conn,
    )

    run_command(
        f"""
        CREATE TABLE {SCHEMA}.{name}_internal ({columns})
        USING iceberg WITH (autovacuum_enabled = 'false')
        """,
        pg_conn,
    )
    pg_conn.commit()

    run_command(
        f"CALL lake_iceberg.add_files_to_table('{SCHEMA}.{name}_internal'::regclass, ARRAY['{url}'])",
        pg_conn,
    )
    pg_conn.commit()

    metadata_location = run_query(
        f"""
        SELECT metadata_location FROM iceberg_tables
        WHERE table_namespace = '{SCHEMA}' AND table_name = '{name}_internal'
        """,
        pg_conn,
    )[0][0]

    run_command(
        f"CREATE FOREIGN TABLE {SCHEMA}.{name} () SERVER pg_lake OPTIONS (path '{metadata_location}')",
        pg_conn,
    )
    pg_conn.commit()


@pytest.fixture(scope="module")
def add_files_procedure(superuser_conn, pg_conn, app_user, extension):
    run_command(
        f"""
        CREATE OR REPLACE PROCEDURE lake_iceberg.add_files_to_table(
                table_name REGCLASS,
                file_paths TEXT[])
        LANGUAGE C
        AS 'pg_lake_table', $function$add_files_to_table$function$;
        GRANT EXECUTE ON PROCEDURE lake_iceberg.add_files_to_table(regclass, text[]) TO {app_user};
        """,
        superuser_conn,
    )
    superuser_conn.commit()

    run_command(f"CREATE SCHEMA {SCHEMA}", pg_conn)
    pg_conn.commit()

    yield

    pg_conn.rollback()
    run_command(f"DROP SCHEMA {SCHEMA} CASCADE", pg_conn)
    pg_conn.commit()

    run_command("DROP PROCEDURE lake_iceberg.add_files_to_table", superuser_conn)
    superuser_conn.commit()
