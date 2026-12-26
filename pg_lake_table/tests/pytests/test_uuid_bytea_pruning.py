"""Data file pruning on the uuid and bytea columns of tables pg_lake writes.

DuckDB reports the bounds of a bytea column as bare hex digits, which Postgres
would read as text, and Iceberg Java orders uuids differently from Postgres. A
file wrongly skipped loses rows, so every filter is also compared with a heap
copy of the table.
"""

import random
import uuid

import pytest
from pyiceberg.table import StaticTable
from test_iceberg_manifest_pruning import scanned_files
from utils_pytest import *

SCHEMA = "uuid_bytea_pruning"

TYPES = ["uuid", "bytea", "uuid_domain", "bytea_domain"]


@pytest.fixture
def schema(pg_conn, superuser_conn, s3, extension, with_default_location):
    run_command(
        f"""
        CREATE SCHEMA {SCHEMA};
        SET search_path TO {SCHEMA};
        CREATE DOMAIN uuid_domain AS uuid;
        CREATE DOMAIN bytea_domain AS bytea;
        """,
        pg_conn,
    )
    pg_conn.commit()
    yield
    pg_conn.rollback()
    superuser_conn.rollback()
    run_command(f"DROP SCHEMA {SCHEMA} CASCADE; RESET ALL;", pg_conn)
    pg_conn.commit()


def literal(column_type, digits):
    """A value of the type that starts with the given hex digits."""
    if column_type.startswith("bytea"):
        return f"'\\x{digits}'"
    return f"'{uuid.UUID(hex=digits.ljust(32, '0'))}'"


def bytea_literal(value):
    return f"'\\x{value.hex()}'"


def create_tables(pg_conn, columns, options=""):
    """An Iceberg table t and its heap copy h."""
    run_command(
        f"""
        CREATE TABLE t ({columns}) USING iceberg
        WITH (autovacuum_enabled = 'false'{options});
        CREATE TABLE h ({columns});
        """,
        pg_conn,
    )
    pg_conn.commit()


def insert_file(pg_conn, rows):
    """Add the rows to both tables, as one data file of the Iceberg table."""
    values = ", ".join(f"({', '.join(str(v) for v in row)})" for row in rows)
    run_command(f"INSERT INTO t VALUES {values}", pg_conn)
    run_command(f"INSERT INTO h VALUES {values}", pg_conn)
    pg_conn.commit()


def assert_same_rows(pg_conn, where="true"):
    rows = [
        run_query(
            f"SELECT row(x.*)::text FROM {table} x WHERE {where} ORDER BY 1", pg_conn
        )
        for table in ("t", "h")
    ]
    assert rows[0] == rows[1], where


def files_scanned(pg_conn, where):
    assert_same_rows(pg_conn, where)
    return int(scanned_files(pg_conn, where, "t")[0])


def dml_files(pg_conn, dml):
    """(files the DML reads, files DELETE drops as all of their rows match)"""
    plan = run_query(f"EXPLAIN (verbose, format json) {dml}", pg_conn)
    return int(fetch_data_files_used(plan)), int(fetch_data_files_skipped(plan) or 0)


def catalog_bounds(superuser_conn, field_id):
    return run_query(
        f"""
        SELECT s.lower_bound, s.upper_bound, s.null_count
        FROM lake_table.data_file_column_stats s
        JOIN lake_table.files f USING (table_name, path)
        WHERE s.table_name = '{SCHEMA}.t'::regclass AND s.field_id = {field_id}
        ORDER BY f.id
        """,
        superuser_conn,
    )


def manifest_data_files(pg_conn):
    metadata = run_query(
        "SELECT metadata_location FROM iceberg_tables "
        f"WHERE table_namespace = '{SCHEMA}' AND table_name = 't'",
        pg_conn,
    )[0][0]
    table = StaticTable.from_metadata(
        metadata,
        properties={
            "s3.endpoint": f"http://localhost:{MOTO_PORT}",
            "s3.access-key-id": TEST_AWS_ACCESS_KEY_ID,
            "s3.secret-access-key": TEST_AWS_SECRET_ACCESS_KEY,
        },
    )
    return [
        entry.data_file
        for manifest in table.current_snapshot().manifests(table.io)
        for entry in manifest.fetch_manifest_entry(table.io)
    ]


@pytest.mark.parametrize(
    "column_type,bytea_output",
    [(t, "hex") for t in TYPES] + [("bytea", "escape"), ("bytea_domain", "escape")],
)
def test_filters(pg_conn, schema, column_type, bytea_output):
    """
    The files hold 10 to 12, 40 to 42, 90 to 92, c0 with a NULL, and only NULLs.
    The last one has no bounds, so every filter scans it.
    """
    create_tables(pg_conn, f"id int, v {column_type}")
    run_command(f"SET bytea_output TO {bytea_output}", pg_conn)

    def v(digits):
        return literal(column_type, digits)

    for file_no, first in enumerate(("1", "4", "9")):
        insert_file(pg_conn, [(file_no * 10 + i, v(f"{first}{i}")) for i in range(3)])
    insert_file(pg_conn, [(30, v("c0")), (31, "NULL")])
    insert_file(pg_conn, [(40, "NULL"), (41, "NULL")])

    for where, expected in [
        (f"v = {v('41')}", 2),
        (f"v = {v('91')}", 2),
        (f"v = {v('50')}", 1),
        (f"v IN ({v('10')}, {v('92')})", 3),
        (f"v BETWEEN {v('40')} AND {v('45')}", 2),
        (f"v > {v('42')}", 3),
        (f"v >= {v('42')}", 4),
        (f"v < {v('10')}", 1),
        (f"v < {v('90')}", 3),
        (f"v <> {v('41')}", 5),
        ("v IS NULL", 5),
    ]:
        assert files_scanned(pg_conn, where) == expected, where


@pytest.mark.parametrize("column_type", TYPES)
def test_random_values(pg_conn, schema, column_type):
    """Values anywhere in the range of the type, several per file."""
    rng = random.Random(809)
    create_tables(pg_conn, f"id int, v {column_type}")
    values = [
        [literal(column_type, rng.randbytes(16).hex()) for _ in range(5)]
        for _ in range(4)
    ]
    for file_no, file_values in enumerate(values):
        insert_file(pg_conn, [(file_no * 10 + i, v) for i, v in enumerate(file_values)])

    for value in sum(values, []):
        assert_same_rows(pg_conn, f"v = {value}")
    for value in values[0]:
        assert_same_rows(pg_conn, f"v < {value}")
        assert_same_rows(pg_conn, f"v >= {value}")


def truncated_bounds(low, high, length):
    """The bounds column_stats_mode keeps, None for a maximum it cannot raise."""
    if len(high) <= length:
        return low[:length], high
    kept = high[:length].rstrip(b"\xff")
    if not kept:
        return low[:length], None
    raised = kept[:-1] + bytes([kept[-1] + 1])
    return low[:length], raised.ljust(length, b"\xff")


@pytest.mark.parametrize("bytea_output", ["hex", "escape"])
@pytest.mark.parametrize("mode,length", [("truncate(16)", 16), ("full", 256)])
@pytest.mark.parametrize("column_type", ["bytea", "bytea_domain"])
def test_bytea_values(
    pg_conn, superuser_conn, schema, column_type, mode, length, bytea_output
):
    """
    One file per value: empty, NUL, quotes and a backslash, text that looks like
    hex, both sides of the length the bounds are cut at, and values whose cut
    maximum has bytes that cannot be raised.
    """
    values = [
        b"",
        b"\x00",
        b"\x5c\x27\x22\x0a",
        b"\\x41",
        b"FF",
        b"\xff",
        bytes(range(16)),
        bytes(range(17)),
        b"\xab" * 256,
        b"\xab" * 257,
        b"\xac" * 15 + b"\xff" * 5,
        b"\xff" * 20,
    ]
    create_tables(
        pg_conn, f"id int, v {column_type}", f", column_stats_mode = '{mode}'"
    )
    run_command(f"SET bytea_output TO {bytea_output}", pg_conn)
    for i, value in enumerate(values):
        insert_file(pg_conn, [(i, bytea_literal(value))])

    bounds = [truncated_bounds(value, value, length) for value in values]
    assert catalog_bounds(superuser_conn, 2) == [
        [f"\\x{low.hex()}", None if high is None else f"\\x{high.hex()}", 0]
        for low, high in bounds
    ]

    for value in values:
        # a file without an upper bound is always scanned
        expected = sum(high is None or low <= value <= high for low, high in bounds)
        assert files_scanned(pg_conn, f"v = {bytea_literal(value)}") == expected


def test_bytea_that_duckdb_has_no_bounds_for(pg_conn, superuser_conn, schema):
    """DuckDB keeps 256 bytes, and cannot raise a maximum of 256 ff bytes."""
    create_tables(pg_conn, "id int, v bytea")
    long_value = bytea_literal(b"\xff" * 300)
    insert_file(pg_conn, [(1, bytea_literal(b"\x01")), (2, long_value)])
    assert catalog_bounds(superuser_conn, 2) == []
    assert files_scanned(pg_conn, f"v = {long_value}") == 1


def test_domain_with_a_length_check(pg_conn, schema):
    """A bound that was cut does not have to pass the check of the domain."""
    run_command(
        """
        CREATE DOMAIN sha1 AS bytea CHECK (octet_length(VALUE) = 20);
        CREATE DOMAIN nested_sha1 AS sha1 NOT NULL;
        """,
        pg_conn,
    )
    create_tables(pg_conn, "id int, v nested_sha1")
    hashes = [bytea_literal(bytes([i]) * 20) for i in (0x11, 0x22, 0x33, 0x44)]
    for i, value in enumerate(hashes[:3]):
        insert_file(pg_conn, [(i, value)])
    assert [files_scanned(pg_conn, f"v = {value}") for value in hashes] == [1, 1, 1, 0]


def test_stored_bytea_bounds_without_hex_prefix(pg_conn, superuser_conn, schema):
    """
    The catalog can hold the bounds of a domain over bytea as bare hex digits.
    They are not used, and the file is read.
    """
    create_tables(pg_conn, "id int, v bytea_domain")
    insert_file(pg_conn, [(1, "'\\xff'"), (2, "'\\x01'")])
    run_command(
        f"""
        UPDATE lake_table.data_file_column_stats
        SET lower_bound = '01', upper_bound = 'FF'
        WHERE table_name = '{SCHEMA}.t'::regclass AND field_id = 2
        """,
        superuser_conn,
    )
    superuser_conn.commit()
    for where in ("v = '\\xff'", "v = '\\x01'", "v > '\\x80'", "v = '\\x4646'"):
        assert files_scanned(pg_conn, where) == 1, where
    run_command("DELETE FROM t WHERE v >= '\\x3031'", pg_conn)
    run_command("DELETE FROM h WHERE v >= '\\x3031'", pg_conn)
    assert_same_rows(pg_conn)


@pytest.mark.parametrize("column_type", TYPES)
def test_update_and_delete(pg_conn, schema, column_type):
    """
    DML reads only the files that can match, and DELETE removes a file whose
    bounds and null count show that all of its rows match without reading it.
    """

    def v(digits):
        return literal(column_type, digits)

    create_tables(pg_conn, f"id int, v {column_type}")
    insert_file(pg_conn, [(1, v("10")), (2, v("20"))])
    insert_file(pg_conn, [(3, v("30")), (4, v("40"))])
    insert_file(pg_conn, [(5, v("90")), (6, v("a0"))])
    insert_file(pg_conn, [(7, v("b0")), (8, "NULL")])

    assert dml_files(pg_conn, f"DELETE FROM t WHERE v = {v('30')}") == (1, 0)
    assert dml_files(pg_conn, f"UPDATE t SET id = 0 WHERE v = {v('30')}") == (1, 0)
    # all rows of the third file match, the last one has a NULL
    assert dml_files(pg_conn, f"DELETE FROM t WHERE v >= {v('90')}") == (1, 1)

    for statement in (
        f"UPDATE {{}} SET v = {v('f0')} WHERE v = {v('30')}",
        f"DELETE FROM {{}} WHERE v = {v('20')}",
        f"DELETE FROM {{}} WHERE v >= {v('90')} AND v < {v('f0')}",
    ):
        for table in ("t", "h"):
            run_command(statement.format(table), pg_conn)
        pg_conn.commit()
        assert_same_rows(pg_conn)


@pytest.mark.parametrize("column_type", TYPES)
def test_delete_does_not_drop_a_file_on_cut_bounds(pg_conn, schema, column_type):
    """Rows next to the bounds of the file, which are cut for bytea, are kept."""
    prefix = "ab" * 15
    low, middle, high = [
        literal(column_type, prefix + end)
        for end in (
            ("01", "02", "03")
            if column_type.startswith("uuid")
            else ("0101", "0102", "0103")
        )
    ]
    create_tables(pg_conn, f"id int, v {column_type}")
    insert_file(pg_conn, [(1, low), (2, middle), (3, high)])
    for operator, value in ((">", low), ("<", high), (">", high), (">=", middle)):
        for table in ("t", "h"):
            run_command(f"DELETE FROM {table} WHERE v {operator} {value}", pg_conn)
        assert_same_rows(pg_conn)
        pg_conn.rollback()
        run_command(f"SET search_path TO {SCHEMA}", pg_conn)


@pytest.mark.parametrize("column_type", ["uuid", "bytea", "uuid_domain"])
def test_vacuum_and_added_column(pg_conn, schema, column_type):
    """
    A file from before ADD COLUMN has no bounds for the column and is read. The
    file VACUUM writes has them. ADD COLUMN with a default fails for a domain
    over bytea.
    """

    def v(digits):
        return literal(column_type, digits)

    create_tables(pg_conn, "id int")
    insert_file(pg_conn, [(1,), (2,)])
    for table in ("t", "h"):
        run_command(
            f"ALTER TABLE {table} ADD COLUMN v {column_type} DEFAULT {v('50')}",
            pg_conn,
        )
    pg_conn.commit()
    insert_file(pg_conn, [(3, v("10"))])
    insert_file(pg_conn, [(4, v("90"))])

    filters = [f"v = {v(digits)}" for digits in ("10", "50", "90", "f0")]
    for where in filters:
        assert_same_rows(pg_conn, where)
    assert files_scanned(pg_conn, f"v = {v('f0')}") == 1

    run_command_outside_tx([f"VACUUM (FULL) {SCHEMA}.t"])
    for where in filters:
        assert_same_rows(pg_conn, where)
    assert files_scanned(pg_conn, f"v = {v('f0')}") == 0


@pytest.mark.parametrize("column_type", TYPES)
def test_partitioned_by_another_column(pg_conn, schema, column_type):
    def v(digits):
        return literal(column_type, digits)

    create_tables(pg_conn, f"id int, v {column_type}", ", partition_by = 'id'")
    insert_file(pg_conn, [(1, v("10")), (1, v("20")), (2, v("30")), (3, v("90"))])
    assert files_scanned(pg_conn, f"v = {v('20')}") == 1
    assert files_scanned(pg_conn, f"v > {v('28')}") == 2


# Java compares both halves of a uuid as signed numbers. In the last two files
# the first half does not tell that the orders differ.
UUID_FILES = [
    ["10000000-0000-4000-8000-000000000000", "30000000-0000-4000-8000-000000000000"],
    ["10000000-0000-4000-8000-000000000000", "90000000-0000-4000-8000-000000000000"],
    ["00000000-0000-0000-1000-000000000000", "00000000-0000-0000-9000-000000000000"],
    ["00000000-0000-0000-9000-000000000000", "10000000-0000-0000-1000-000000000000"],
]


@pytest.mark.parametrize("domain", ["", "_domain"])
def test_bounds_in_manifests(pg_conn, superuser_conn, schema, domain):
    """
    uuid bounds stay in the catalog. The manifest has the null count of both
    columns and the bounds of the bytea column only.
    """
    create_tables(pg_conn, f"id int, u uuid{domain}, b bytea{domain}")
    for i, (low, high) in enumerate(UUID_FILES):
        insert_file(
            pg_conn,
            [
                (i, f"'{low}'", "'\\x01ff'"),
                (i, f"'{high}'", "'\\xff'"),
                (i, "NULL", "NULL"),
            ],
        )

    assert catalog_bounds(superuser_conn, 2) == [[*sorted(v), 1] for v in UUID_FILES]
    assert catalog_bounds(superuser_conn, 3) == [["\\x01ff", "\\xff", 1]] * 4

    data_files = manifest_data_files(pg_conn)
    assert len(data_files) == len(UUID_FILES)
    for data_file in data_files:
        assert set(data_file.lower_bounds) == {1, 3}
        assert set(data_file.upper_bounds) == {1, 3}
        assert data_file.lower_bounds[3] == b"\x01\xff"
        assert data_file.upper_bounds[3] == b"\xff"
        assert data_file.null_value_counts == {1: 0, 2: 1, 3: 1}

    for value in sum(UUID_FILES, []):
        assert_same_rows(pg_conn, f"u = '{value}'")


@pytest.mark.parametrize("file_format", ["csv", "json"])
def test_copy_of_bytea_from_text(pg_conn, pgduck_conn, schema, file_format):
    """
    COPY reads bytea as text in DuckDB. The text can look like hex digits, and
    the bounds are the ones of the bytes that are stored.
    """
    create_tables(pg_conn, "id int, v bytea")
    values = ["cafe", "6162", "hello", ""]
    for i, value in enumerate(values):
        url = f"s3://{TEST_BUCKET}/{SCHEMA}/copy_{i}.{file_format}"
        header = ", HEADER true" if file_format == "csv" else ""
        run_command(
            f"COPY (SELECT {i} AS id, '{value}' AS v) TO '{url}' "
            f"(FORMAT {file_format}{header}{', FORCE_QUOTE (v)' if header else ''})",
            pgduck_conn,
        )
        run_command(f"COPY t FROM '{url}'{' WITH (header)' if header else ''}", pg_conn)
        run_command(
            f"INSERT INTO h VALUES ({i}, {bytea_literal(value.encode())})", pg_conn
        )
    pg_conn.commit()

    assert_same_rows(pg_conn)
    for value in values:
        assert files_scanned(pg_conn, f"v = {bytea_literal(value.encode())}") == 1
    assert files_scanned(pg_conn, "v = '\\xcafe'") == 0
    run_command("DELETE FROM t WHERE v = '\\xcafe'", pg_conn)
    assert_same_rows(pg_conn)


@pytest.mark.parametrize(
    "column_type,values",
    [
        (
            "uuid",
            [
                "B0000000-0000-4000-8000-000000000000",
                "a0000000-0000-4000-8000-000000000000",
            ],
        ),
        ("bytea", ["cafe", "beef"]),
    ],
)
def test_insert_from_a_text_column_of_a_file(
    pg_conn, pgduck_conn, schema, column_type, values
):
    """A foreign table can declare a text column of a Parquet file as the type."""
    url = f"s3://{TEST_BUCKET}/{SCHEMA}/text_{column_type}.parquet"
    run_command(
        f"COPY (SELECT unnest([1, 2]) AS id, unnest({values}) AS v) TO '{url}'",
        pgduck_conn,
    )
    create_tables(pg_conn, f"id int, v {column_type}")
    run_command(
        f"""
        CREATE FOREIGN TABLE source (id int, v {column_type}) SERVER pg_lake
        OPTIONS (path '{url}');
        INSERT INTO t SELECT * FROM source;
        INSERT INTO h VALUES (1, '{values[0]}'), (2, '{values[1]}');
        """,
        pg_conn,
    )
    pg_conn.commit()

    assert_same_rows(pg_conn)
    for value in values:
        assert files_scanned(pg_conn, f"v = '{value}'::{column_type}") == 1


def test_invalid_uuid_in_a_text_column_of_a_file(pg_conn, pgduck_conn, schema):
    """The insert fails, instead of writing a file whose column cannot be read."""
    url = f"s3://{TEST_BUCKET}/{SCHEMA}/invalid.parquet"
    run_command(f"COPY (SELECT 1 AS id, 'x' AS v) TO '{url}'", pgduck_conn)
    create_tables(pg_conn, "id int, v uuid")
    run_command(
        f"""
        CREATE FOREIGN TABLE source (id int, v uuid) SERVER pg_lake
        OPTIONS (path '{url}')
        """,
        pg_conn,
    )
    error = run_command(
        "INSERT INTO t SELECT * FROM source", pg_conn, raise_error=False
    )
    assert "Could not convert string 'x' to" in str(error)
