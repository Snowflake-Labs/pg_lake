import pytest

from utils_pytest import *


def test_create_table_with_filename(s3, pg_conn, extension, with_default_location):
    url = f"s3://{TEST_BUCKET}/test_create_table_with_filename/data.parquet"

    run_command(
        f"""
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(1,5) s) TO '{url}';
    """,
        pg_conn,
    )

    run_command(
        f"""
    CREATE FOREIGN TABLE test_with_filename () SERVER pg_lake OPTIONS (path '{url}', filename 'true');
    CREATE TABLE test_with_filename_iceberg USING iceberg AS SELECT * FROM test_with_filename;
    """,
        pg_conn,
    )

    # test that star-select returns a filename
    res = run_query(f"SELECT * FROM test_with_filename LIMIT 1", pg_conn)

    assert res[0]["_filename"] == url, "select star with filename"

    # test that explicit field returns a filename
    res = run_query(f"SELECT _filename FROM test_with_filename LIMIT 1", pg_conn)

    assert res[0]["_filename"] == url, "select explicit filename field"

    # should also have been copied to iceberg
    res = run_query(
        f"SELECT _filename FROM test_with_filename_iceberg LIMIT 1", pg_conn
    )

    assert res[0]["_filename"] == url, "select explicit filename field"

    pg_conn.rollback()


def test_create_table_with_filename_multifile(s3, pg_conn, extension):
    url = f"s3://{TEST_BUCKET}/test_create_table_with_filename_multifile/"

    run_command(
        f"""
        COPY (SELECT 1 AS id, 'a'::text AS desc) TO '{url}/data1.parquet';
        COPY (SELECT 2 AS id, 'b'::text AS desc) TO '{url}/data2.parquet';
    """,
        pg_conn,
    )

    run_command(
        f"""
    CREATE FOREIGN TABLE test_with_filename () SERVER pg_lake OPTIONS (path '{url}/*.parquet', filename 'true');
    """,
        pg_conn,
    )

    res = run_query(f"SELECT id, _filename FROM test_with_filename ORDER BY 1", pg_conn)

    assert res == [
        [1, f"{url}/data1.parquet"],
        [2, f"{url}/data2.parquet"],
    ], "got correlated filenames"

    pg_conn.rollback()


def test_create_table_with_filename_hive_partitioning(s3, pg_conn, extension):
    url = f"s3://{TEST_BUCKET}/test_create_table_with_filename_hive/"

    for file_format in ["parquet", "csv", "json"]:
        copy_options = ""

        if file_format == "csv":
            copy_options = "with header"

        run_command(
            f"""
            COPY (SELECT 1 AS id, 'a'::text AS desc) TO '{url}/year=2025/month=1/data1.{file_format}' {copy_options};
            COPY (SELECT 2 AS id, 'b'::text AS desc) TO '{url}/year=2025/month=2/data2.{file_format}' {copy_options};
        """,
            pg_conn,
        )

        run_command(
            f"""
        CREATE FOREIGN TABLE test_with_filename () SERVER pg_lake OPTIONS (path '{url}/**/*.{file_format}', filename 'true');
        """,
            pg_conn,
        )

        # Check that we can query a table with filename and hive partitioning
        res = run_query(
            f"SELECT id, _filename FROM test_with_filename WHERE month = 2", pg_conn
        )

        assert res[0] == [2, f"{url}/year=2025/month=2/data2.{file_format}"]

        # Check empty result by pruning non-existent filename
        res = run_query(
            f"SELECT id, _filename FROM test_with_filename WHERE _filename = ''",
            pg_conn,
        )

        assert len(res) == 0

        pg_conn.rollback()


@pytest.mark.parametrize("file_format", ["parquet", "csv", "json", "gdal"])
@pytest.mark.parametrize(
    "columns",
    [
        "_filename text, a text, b text, c text",
        "a text, _filename text, b text, c text",
        "a text, b text, c text, _filename text",
    ],
)
def test_filename_column_position(s3, pg_conn, extension, file_format, columns):
    """_filename can be listed anywhere, the other columns match by position."""
    extension_name = file_format

    if file_format == "gdal":
        # GDAL can read the CSV file, and adds a row number as the first column
        extension_name = "csv"
        columns = columns.replace("a text", "ogc_fid bigint, a text")

    url = f"s3://{TEST_BUCKET}/test_filename_column_position/data.{extension_name}"
    header = ", header 'true'" if file_format == "csv" else ""

    run_command(
        f"""
        COPY (SELECT 'a1' AS a, 'b1' AS b, 'c1' AS c) TO '{url}'
        {"WITH (header)" if extension_name == "csv" else ""};
        CREATE FOREIGN TABLE filename_position ({columns}) SERVER pg_lake
        OPTIONS (path '{url}', format '{file_format}', filename 'true'{header});
    """,
        pg_conn,
    )

    res = run_query("SELECT a, b, c, _filename FROM filename_position", pg_conn)
    assert res == [["a1", "b1", "c1", url]]

    res = run_query(
        f"SELECT b FROM filename_position WHERE _filename = '{url}' AND a = 'a1'",
        pg_conn,
    )
    assert res == [["b1"]]

    pg_conn.rollback()


@pytest.mark.parametrize("file_format", ["parquet", "json"])
@pytest.mark.parametrize(
    "columns",
    [
        "_filename text, a text, b text, region text",
        "a text, _filename text, b text, region text",
        "a text, b text, _filename text, region text",
        "a text, b text, region text, _filename text",
    ],
)
def test_filename_column_position_hive_partitioning(
    s3, pg_conn, extension, file_format, columns
):
    """DuckDB returns the partition columns after the filename column."""
    url = f"s3://{TEST_BUCKET}/test_filename_column_position_hive"

    run_command(
        f"""
        COPY (SELECT 'a1' AS a, 'b1' AS b) TO '{url}/region=eu/data.{file_format}';
        COPY (SELECT 'a2' AS a, 'b2' AS b) TO '{url}/region=us/data.{file_format}';
        CREATE FOREIGN TABLE filename_position ({columns}) SERVER pg_lake
        OPTIONS (path '{url}/**/*.{file_format}', filename 'true');
    """,
        pg_conn,
    )

    res = run_query(
        "SELECT a, b, region, _filename FROM filename_position ORDER BY a", pg_conn
    )
    assert res == [
        ["a1", "b1", "eu", f"{url}/region=eu/data.{file_format}"],
        ["a2", "b2", "us", f"{url}/region=us/data.{file_format}"],
    ]

    res = run_query("SELECT a FROM filename_position WHERE region = 'us'", pg_conn)
    assert res == [["a2"]]

    pg_conn.rollback()


def test_filename_with_position_deletes(s3, pg_conn, extension, with_default_location):
    """Position deletes need the file name as well, under an internal name."""
    run_command(
        """
        CREATE TABLE filename_deletes (id int, a text) USING iceberg;
        INSERT INTO filename_deletes SELECT s, 'a' || s FROM generate_series(1,100) s;
    """,
        pg_conn,
    )
    pg_conn.commit()

    run_command("DELETE FROM filename_deletes WHERE id = 2", pg_conn)
    pg_conn.commit()

    metadata_location, data_file = run_query(
        """
        SELECT metadata_location,
               (SELECT path FROM lake_table.files
                WHERE table_name = 'filename_deletes'::regclass
                  AND content = 0)
        FROM iceberg_tables WHERE table_name = 'filename_deletes'
    """,
        pg_conn,
    )[0]

    for columns in ["", "_filename text, id int, a text"]:
        run_command(
            f"""
            CREATE FOREIGN TABLE filename_deletes_read ({columns}) SERVER pg_lake
            OPTIONS (path '{metadata_location}', filename 'true');
        """,
            pg_conn,
        )

        query = "SELECT id, a, _filename FROM filename_deletes_read WHERE id < 4 ORDER BY id"
        explain = run_query(f"EXPLAIN (verbose, format json) {query}", pg_conn)
        assert fetch_delete_files_used(explain) == "1"

        res = run_query(query, pg_conn)
        assert res == [[1, "a1", data_file], [3, "a3", data_file]]

        pg_conn.rollback()

    run_command("DROP TABLE filename_deletes", pg_conn)
    pg_conn.commit()


def test_copy_with_filename_first(s3, pg_conn, extension):
    url = f"s3://{TEST_BUCKET}/test_copy_with_filename_first/data.parquet"

    run_command(
        f"""
        COPY (SELECT 'a1' AS a, 'b1' AS b) TO '{url}';
        CREATE TABLE copy_filename_first (_filename text, a text, b text);
        COPY copy_filename_first FROM '{url}' WITH (filename 'true');
    """,
        pg_conn,
    )

    res = run_query("SELECT _filename, a, b FROM copy_filename_first", pg_conn)
    assert res == [[url, "a1", "b1"]]

    pg_conn.rollback()


def test_create_table_with_explicit_fields(s3, pg_conn, extension):
    url = f"s3://{TEST_BUCKET}/test_create_table_with_explicit_fields/data.json"

    run_command(
        f"""
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(1,5) s) TO '{url}';
    """,
        pg_conn,
    )

    error = run_command(
        f"""
    CREATE FOREIGN TABLE test_explicit_name_1 (id bigint, "desc" text) SERVER pg_lake OPTIONS (path '{url}', filename 'true');
    """,
        pg_conn,
        raise_error=False,
    )
    assert "no _filename column found" in error

    pg_conn.rollback()

    error = run_command(
        f"""
    CREATE FOREIGN TABLE test_explicit_name_3 (id bigint, "desc" text, _filename int) SERVER pg_lake OPTIONS (path '{url}', filename 'true');
    """,
        pg_conn,
        raise_error=False,
    )
    assert "_filename column must have type text" in error

    pg_conn.rollback()

    run_command(
        f"""
    CREATE FOREIGN TABLE test_explicit_name (id bigint, "desc" text, _filename text) SERVER pg_lake OPTIONS (path '{url}', filename 'true');
    """,
        pg_conn,
    )

    # test that star-select returns a filename
    res = run_query(f"SELECT * FROM test_explicit_name LIMIT 1", pg_conn)
    assert res[0]["_filename"] == url, "select star with filename"

    pg_conn.rollback()


def test_load_from_with_filename(s3, pg_conn, extension, with_default_location):
    url = f"s3://{TEST_BUCKET}/test_create_table_load_from_with_filename/data.csv"

    run_command(
        f"""
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(1,5) s) TO '{url}';
    """,
        pg_conn,
    )

    # should be able to load_from with a filename
    run_command(
        f"""
    CREATE TABLE test_load_from_with_filename ()
    WITH (load_from = '{url}', filename = 'true');
    """,
        pg_conn,
    )

    res = run_query(f"SELECT * FROM test_load_from_with_filename LIMIT 1", pg_conn)
    assert res[0]["_filename"] == url, "select star with filename"

    # Iceberg is also allowed
    error = run_command(
        f"""
    CREATE TABLE test_load_from_with_filename_iceberg ()
    USING iceberg
    WITH (load_from = '{url}', filename = 'true');
    """,
        pg_conn,
        raise_error=False,
    )

    res = run_query(
        f"SELECT * FROM test_load_from_with_filename_iceberg LIMIT 1", pg_conn
    )
    assert res[0]["_filename"] == url, "select star with filename"

    pg_conn.rollback()


def test_copy_with_filename(s3, pg_conn, extension):
    url = f"s3://{TEST_BUCKET}/test_copy_with_filename/data.csv"

    run_command(
        f"""
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(1,5) s) TO '{url}';
    """,
        pg_conn,
    )

    # mix things up a bit by reading the CSV with GDAL
    run_command(
        f"""
    CREATE TABLE test_copy_with_filename ()
    WITH (definition_from = '{url}', filename = 'true', format = 'gdal');
    COPY test_copy_with_filename FROM '{url}' WITH (format 'gdal', filename 'true');
    """,
        pg_conn,
    )

    res = run_query(f"SELECT * FROM test_copy_with_filename LIMIT 1", pg_conn)
    assert res[0]["_filename"] == url, "select star with filename"

    pg_conn.rollback()


def test_filename_pruning(s3, pg_conn, extension):
    explain_prefix = "EXPLAIN (analyze, verbose, format json) "
    url_prefix = f"s3://{TEST_BUCKET}/test_filename_pruning"

    run_command(
        f"""
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(1,5) s) TO '{url_prefix}/1.parquet';
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(6,10) s) TO '{url_prefix}/2.parquet';
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(11,15) s) TO '{url_prefix}/3.parquet';
        COPY (SELECT s AS id, s::text AS desc FROM generate_series(101,105) s) TO '{url_prefix}/other/1.parquet';
    """,
        pg_conn,
    )

    run_command(
        f"""
        CREATE FOREIGN TABLE test_filename_pruning ()
        SERVER pg_lake
        OPTIONS (path '{url_prefix}/*.parquet', filename 'true');
    """,
        pg_conn,
    )

    # Prune to a single file
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename = '{url_prefix}/1.parquet'
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "1"

    result = run_query(
        f"""
        SELECT count(*), min(id), max(id) FROM test_filename_pruning WHERE _filename = '{url_prefix}/1.parquet'
    """,
        pg_conn,
    )
    assert result[0]["count"] == 5
    assert result[0]["min"] == 1
    assert result[0]["max"] == 5

    # Prune to two files
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename in ('{url_prefix}/1.parquet', '{url_prefix}/3.parquet')
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "2"

    result = run_query(
        f"""
        SELECT count(*), min(id), max(id) FROM test_filename_pruning WHERE _filename in ('{url_prefix}/1.parquet', '{url_prefix}/3.parquet')
    """,
        pg_conn,
    )
    assert result[0]["count"] == 10
    assert result[0]["min"] == 1
    assert result[0]["max"] == 15

    # Prune to not a file
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename <> '{url_prefix}/1.parquet'
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "2"

    result = run_query(
        f"""
        SELECT count(*), min(id), max(id) FROM test_filename_pruning WHERE _filename <> '{url_prefix}/1.parquet'
    """,
        pg_conn,
    )
    assert result[0]["count"] == 10
    assert result[0]["min"] == 6
    assert result[0]["max"] == 15

    # Prune greater than
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename > '{url_prefix}/1.parquet'
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "2"

    result = run_query(
        f"""
        SELECT count(*), min(id), max(id) FROM test_filename_pruning WHERE _filename > '{url_prefix}/1.parquet'
    """,
        pg_conn,
    )
    assert result[0]["count"] == 10
    assert result[0]["min"] == 6
    assert result[0]["max"] == 15

    # Prune to other file (no results, we don't read files that are not part of the table)
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename = '{url_prefix}/other/1.parquet'
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) is "0"

    result = run_query(
        f"""
        SELECT count(*) FROM test_filename_pruning WHERE _filename = '{url_prefix}/other/1.parquet'
    """,
        pg_conn,
    )
    assert result[0]["count"] == 0

    # Prune using large batch that includes 2 of the files
    large_url_batch = ",".join(f"'{url_prefix}/{i}.parquet'" for i in range(2, 151))

    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename = any(array[{large_url_batch}])
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "2"

    # non-equality falls back to predicate_refuted_by, which does not prune
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename >= any(array[{large_url_batch}])
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "3"

    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename = all(array[{large_url_batch}])
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "3"

    # IN is internally the same as = ANY(...), add a NULL to mix it up
    result = run_query(
        f"""
        {explain_prefix} SELECT * FROM test_filename_pruning WHERE _filename in ({large_url_batch}, NULL)
    """,
        pg_conn,
    )
    assert fetch_data_files_used(result) == "2"

    result = run_query(
        f"""
        SELECT count(*) FROM test_filename_pruning WHERE _filename in ({large_url_batch})
    """,
        pg_conn,
    )
    assert result[0]["count"] == 10

    pg_conn.rollback()
