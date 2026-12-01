"""
Iceberg tables store a top-level geography column as its EWKB bytes (binary),
while tables created before that store the hex string the geography output
function produces. Both must keep reading and writing correctly.
"""

import pytest
from utils_pytest import *

GEOGRAPHY_VALUES = [
    "SRID=4326;POINT(4.8932 52.3731)",
    "SRID=4326;POLYGON((0 0,1 0,1 1,0 1,0 0))",
    "SRID=4326;POINT(1 2 3)",
    "SRID=4326;POINT EMPTY",
    "SRID=4269;POINT(1 2)",
    None,
]


def insert_values(table, conn):
    cur = conn.cursor()
    for i, value in enumerate(GEOGRAPHY_VALUES):
        cur.execute(f"INSERT INTO {table} VALUES (%s, %s::geography)", (i, value))


def table_values(table, conn):
    rows = run_query(f"SELECT id, ST_AsEWKT(g) AS g FROM {table} ORDER BY id", conn)
    return [row["g"] for row in rows]


def expected_values(conn):
    expected = []
    for value in GEOGRAPHY_VALUES:
        if value is None:
            expected.append(None)
            continue
        cur = conn.cursor()
        cur.execute("SELECT ST_AsEWKT(%s::geography)", (value,))
        expected.append(cur.fetchone()[0])
    return expected


def stored_types(table, conn, pgduck_conn):
    paths = run_query(
        f"""
        SELECT file_path FROM lake_iceberg.files(
            (SELECT metadata_location FROM iceberg_tables WHERE table_name = '{table}'))
        WHERE content = 'DATA'
        """,
        conn,
    )
    types = set()
    for row in paths:
        result = run_query(
            f"SELECT DISTINCT typeof(g) AS t FROM read_parquet('{row['file_path']}')",
            pgduck_conn,
        )
        types.update(r["t"] for r in result)
    return types


def create_table(table, conn):
    run_command(
        f"""
        CREATE TABLE {table} (id int, g geography)
        USING iceberg
        WITH (location = 's3://{TEST_BUCKET}/test_iceberg_geography/{table}/',
              autovacuum_enabled = 'false')
        """,
        conn,
    )


def make_string_stored(table, superuser_conn):
    """Make a table look like it was created before geography was binary."""
    run_command(
        f"""
        UPDATE lake_table.field_id_mappings
        SET field_storage_pg_type = NULL, field_storage_pg_typemod = NULL
        WHERE table_name = '{table}'::regclass
        """,
        superuser_conn,
    )
    superuser_conn.commit()


def test_geography_stored_as_binary(
    pg_conn, superuser_conn, pgduck_conn, spatial_analytics_extension, extension, s3
):
    create_table("geog_binary", pg_conn)
    pg_conn.commit()

    insert_values("geog_binary", pg_conn)
    pg_conn.commit()

    assert table_values("geog_binary", pg_conn) == expected_values(pg_conn)
    assert stored_types("geog_binary", pg_conn, pgduck_conn) == {"BLOB"}

    # filters on the column are evaluated on the decoded value
    result = run_query(
        "SELECT id FROM geog_binary WHERE g IS NULL ORDER BY id", pg_conn
    )
    assert [r["id"] for r in result] == [5]

    # compaction reads and rewrites the data files
    pg_conn.commit()
    pg_conn.autocommit = True
    run_command("VACUUM geog_binary", pg_conn)
    pg_conn.autocommit = False

    assert table_values("geog_binary", pg_conn) == expected_values(pg_conn)
    assert stored_types("geog_binary", pg_conn, pgduck_conn) == {"BLOB"}

    run_command("DROP TABLE geog_binary", pg_conn)
    pg_conn.commit()


def test_geography_stored_as_string(
    pg_conn, superuser_conn, pgduck_conn, spatial_analytics_extension, extension, s3
):
    create_table("geog_string", pg_conn)
    pg_conn.commit()
    make_string_stored("geog_string", superuser_conn)

    insert_values("geog_string", pg_conn)
    pg_conn.commit()

    assert table_values("geog_string", pg_conn) == expected_values(pg_conn)
    assert stored_types("geog_string", pg_conn, pgduck_conn) == {"VARCHAR"}

    run_command("DROP TABLE geog_string", pg_conn)
    pg_conn.commit()


def test_geography_insert_select_between_representations(
    pg_conn, superuser_conn, pgduck_conn, spatial_analytics_extension, extension, s3
):
    create_table("geog_src_string", pg_conn)
    create_table("geog_dst_binary", pg_conn)
    create_table("geog_dst_string", pg_conn)
    pg_conn.commit()
    make_string_stored("geog_src_string", superuser_conn)
    make_string_stored("geog_dst_string", superuser_conn)

    insert_values("geog_src_string", pg_conn)
    run_command("INSERT INTO geog_dst_binary SELECT * FROM geog_src_string", pg_conn)
    run_command("INSERT INTO geog_dst_string SELECT * FROM geog_dst_binary", pg_conn)
    pg_conn.commit()

    expected = expected_values(pg_conn)
    assert table_values("geog_dst_binary", pg_conn) == expected
    assert table_values("geog_dst_string", pg_conn) == expected
    assert stored_types("geog_dst_binary", pg_conn, pgduck_conn) == {"BLOB"}
    assert stored_types("geog_dst_string", pg_conn, pgduck_conn) == {"VARCHAR"}

    run_command("DROP TABLE geog_src_string, geog_dst_binary, geog_dst_string", pg_conn)
    pg_conn.commit()


def test_nested_geography_stays_string(
    pg_conn, pgduck_conn, spatial_analytics_extension, extension, s3
):
    run_command(
        f"""
        CREATE TABLE geog_array (id int, g geography[])
        USING iceberg
        WITH (location = 's3://{TEST_BUCKET}/test_iceberg_geography/geog_array/')
        """,
        pg_conn,
    )
    run_command(
        "INSERT INTO geog_array VALUES (1, ARRAY['SRID=4326;POINT(1 2)'::geography])",
        pg_conn,
    )
    pg_conn.commit()

    result = run_query("SELECT ST_AsEWKT(g[1]) AS g FROM geog_array", pg_conn)
    assert result[0]["g"] == "SRID=4326;POINT(1 2)"
    assert stored_types("geog_array", pg_conn, pgduck_conn) == {"VARCHAR[]"}

    run_command("DROP TABLE geog_array", pg_conn)
    pg_conn.commit()
