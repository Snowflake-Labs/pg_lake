import os
import pytest
import re
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from moto.server import ThreadedMotoServer
import boto3
from utils_pytest import *
import psycopg2


def test_copy_to_parquet_s3(s3, pgduck_conn):
    perform_query(
        f"""
        COPY (SELECT * FROM generate_series(1,100))
        TO 's3://{TEST_BUCKET}/test_copy_to_parquet_s3/data.parquet';
    """,
        pgduck_conn,
    )

    assert list_objects(s3, TEST_BUCKET, "test_copy_to_parquet_s3/") == [
        "test_copy_to_parquet_s3/data.parquet"
    ]

    perform_query(
        f"""
        CREATE TABLE mytable (x int);
        COPY mytable
        FROM 's3://{TEST_BUCKET}/test_copy_to_parquet_s3/data.parquet';
    """,
        pgduck_conn,
    )

    results = perform_query_on_cursor("SELECT count(*) FROM mytable", pgduck_conn)
    assert len(results) == 1
    assert results[0][0] == 100

    pgduck_conn.rollback()


def test_s3_upload_part_size(s3, pgduck_conn):
    """
    The S3 uploader holds one part buffer per file being written, sized as
    s3_uploader_max_filesize / s3_uploader_max_parts_per_file. At DuckDB's
    800GB default that is 76.5MiB, more than the whole memory_limit below.
    """
    results = perform_query_on_cursor(
        "SELECT current_setting('s3_uploader_max_filesize')", pgduck_conn
    )
    assert results[0][0] == "50GB"

    prefix = "test_s3_upload_part_size"
    perform_query("SET GLOBAL memory_limit TO '64MB'", pgduck_conn)
    try:
        # ~16MB of incompressible CSV, so the upload spans several 5MiB parts
        perform_query(
            f"""
            COPY (SELECT range, md5(range::text) || md5((range + 1)::text) FROM range(250000))
            TO 's3://{TEST_BUCKET}/{prefix}/data.csv';
        """,
            pgduck_conn,
        )
    finally:
        perform_query("RESET GLOBAL memory_limit", pgduck_conn)

    results = perform_query_on_cursor(
        f"SELECT count(*) FROM read_csv('s3://{TEST_BUCKET}/{prefix}/data.csv')",
        pgduck_conn,
    )
    assert results[0][0] == 250000

    pgduck_conn.rollback()


def test_s3_connection_caching(s3, pgduck_conn):
    """
    Later requests to the same host reuse a pooled connection rather than
    doing a new TCP and TLS handshake.
    """
    results = perform_query_on_cursor(
        "SELECT current_setting('httpfs_connection_caching')", pgduck_conn
    )
    assert results[0][0] == True

    # upload directly, so reads are not served from the cache-on-write copy
    key = "test_s3_connection_caching/data.csv"
    s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=b"x\n1\n2\n3\n")

    perform_query("CALL enable_logging('HTTPFSInfo')", pgduck_conn)
    try:
        for _ in range(3):
            results = perform_query_on_cursor(
                f"SELECT count(*) FROM read_csv('s3://{TEST_BUCKET}/{key}')",
                pgduck_conn,
            )
            assert results[0][0] == 3

        results = perform_query_on_cursor(
            "SELECT count(*) FROM duckdb_logs WHERE message LIKE '%connection_cache_hit%'",
            pgduck_conn,
        )
        assert results[0][0] > 0
    finally:
        perform_query("CALL disable_logging()", pgduck_conn)
        perform_query("CALL truncate_duckdb_logs()", pgduck_conn)

    pgduck_conn.rollback()


def test_copy_to_parquet_gcs(gcs, pgduck_conn):
    perform_query(
        f"""
        COPY (SELECT * FROM generate_series(1,100))
        TO 'gs://{TEST_BUCKET_GCS}/test_copy_to_parquet_gcs/data.parquet';
    """,
        pgduck_conn,
    )

    assert list_objects(gcs, TEST_BUCKET_GCS, "test_copy_to_parquet_gcs/") == [
        "test_copy_to_parquet_gcs/data.parquet"
    ]

    perform_query(
        f"""
        CREATE TABLE mytable (x int);
        COPY mytable
        FROM 'gs://{TEST_BUCKET_GCS}/test_copy_to_parquet_gcs/data.parquet';
    """,
        pgduck_conn,
    )

    results = perform_query_on_cursor("SELECT count(*) FROM mytable", pgduck_conn)
    assert len(results) == 1
    assert results[0][0] == 100

    pgduck_conn.rollback()


def test_copy_to_parquet_azure(azure, pgduck_conn):
    perform_query(
        f"""
        COPY (SELECT * FROM generate_series(1,100))
        TO 'az://{TEST_BUCKET}/test_copy_to_parquet_az/data.parquet';
    """,
        pgduck_conn,
    )

    blob_list = list(azure.list_blobs(name_starts_with="test_copy_to_parquet_az/"))
    assert len(blob_list) == 1
    assert blob_list[0].name == "test_copy_to_parquet_az/data.parquet"

    perform_query(
        f"""
        CREATE TABLE mytable (x int);
        COPY mytable
        FROM 'az://{TEST_BUCKET}/test_copy_to_parquet_az/data.parquet';
    """,
        pgduck_conn,
    )

    results = perform_query_on_cursor("SELECT count(*) FROM mytable", pgduck_conn)
    assert len(results) == 1
    assert results[0][0] == 100

    pgduck_conn.rollback()


def test_copy_to_parquet_azure_long_prefix(azure, pgduck_conn):
    """Test that azure:// prefix (long form) works the same as az://"""
    perform_query(
        f"""
        COPY (SELECT * FROM generate_series(1,100))
        TO 'azure://{TEST_BUCKET}/test_copy_to_parquet_azure_long/data.parquet';
    """,
        pgduck_conn,
    )

    blob_list = list(
        azure.list_blobs(name_starts_with="test_copy_to_parquet_azure_long/")
    )
    assert len(blob_list) == 1
    assert blob_list[0].name == "test_copy_to_parquet_azure_long/data.parquet"

    perform_query(
        f"""
        CREATE TABLE mytable (x int);
        COPY mytable
        FROM 'azure://{TEST_BUCKET}/test_copy_to_parquet_azure_long/data.parquet';
    """,
        pgduck_conn,
    )

    results = perform_query_on_cursor("SELECT count(*) FROM mytable", pgduck_conn)
    assert len(results) == 1
    assert results[0][0] == 100

    pgduck_conn.rollback()


def test_copy_to_azure_multiple_blocks(azure, pgduck_conn, tmp_path):
    """A file that does not fit in one write block is staged as several blocks that are
    committed together, so check that such a file still ends up with exactly the bytes we
    wrote. The block size is lowered rather than the file grown, so the test stays small.
    """
    key = "test_copy_to_azure_multiple_blocks/data.csv"
    local_path = tmp_path / "data.csv"

    perform_query(
        f"""
        SET azure_write_block_size = 1048576;
        CREATE TABLE bigtable AS
        SELECT i, repeat('x', 100) padding FROM generate_series(1,20000) t(i);
        COPY bigtable TO '{local_path}';
        COPY bigtable TO 'az://{TEST_BUCKET}/{key}';
        SET azure_write_block_size = 0;
    """,
        pgduck_conn,
    )

    blob_client = azure.get_blob_client(key)

    # more than one block went into this blob, and none was left uncommitted
    committed, uncommitted = blob_client.get_block_list(block_list_type="all")
    assert len(committed) > 1
    assert uncommitted == []

    # and the blob is exactly as long as the same data written locally
    assert blob_client.get_blob_properties().size == os.path.getsize(local_path)

    perform_query(
        f"""
        CREATE TABLE roundtrip (i int, padding text);
        COPY roundtrip FROM 'az://{TEST_BUCKET}/{key}';
    """,
        pgduck_conn,
    )

    results = perform_query_on_cursor(
        "SELECT count(*), sum(i) FROM roundtrip", pgduck_conn
    )
    assert len(results) == 1
    assert results[0][0] == 20000
    assert int(results[0][1]) == 200010000

    pgduck_conn.rollback()


def test_copy_from_non_existent(s3, pgduck_conn):
    perform_query("CREATE TABLE mytable (x int)", pgduck_conn)

    results = perform_query_on_cursor(
        f"""
        COPY mytable
        FROM 's3://{TEST_BUCKET}/test_copy_from_non_existent/notexisting.parquet';
    """,
        pgduck_conn,
    )

    assert results == None

    pgduck_conn.rollback()


def test_s3_express(pgduck_conn):
    result = run_query(
        "select pg_lake_test_add_s3_express('s3://test--use1-az4--x-s3/test.csv') test",
        pgduck_conn,
    )
    assert (
        result[0]["test"]
        == "s3://test--use1-az4--x-s3/test.csv?s3_region=us-east-1&s3_endpoint=s3express-use1-az4.us-east-1.amazonaws.com"
    )

    result = run_query(
        "select pg_lake_test_add_s3_express('s3://test--eun1-az4--x-s3/test.csv') test",
        pgduck_conn,
    )
    assert (
        result[0]["test"]
        == "s3://test--eun1-az4--x-s3/test.csv?s3_region=eu-north-1&s3_endpoint=s3express-eun1-az4.eu-north-1.amazonaws.com"
    )

    # unknown region
    error = run_query(
        "select pg_lake_test_add_s3_express('s3://test--nono-az4--x-s3/test.csv') test",
        pgduck_conn,
        raise_error=False,
    )
    assert "not an S3 express URL" in error

    pgduck_conn.rollback()

    # missing suffix
    error = run_query(
        "select pg_lake_test_add_s3_express('s3://test--nono-az4/test.csv') test",
        pgduck_conn,
        raise_error=False,
    )
    assert "not an S3 express URL" in error

    pgduck_conn.rollback()

    # only available for S3
    error = run_query(
        "select pg_lake_test_add_s3_express('gs://test--use1-az4--x-s3/test.csv') test",
        pgduck_conn,
        raise_error=False,
    )
    assert "not an S3 express URL" in error

    pgduck_conn.rollback()


def test_s3_get_region_invalid(pgduck_conn):
    """A bucket whose host does not resolve reports the connection failure, with
    the URL it failed on."""
    error = run_command(
        "select pg_lake_get_bucket_region('s3://.../abc/') test",
        pgduck_conn,
        raise_error=False,
    )
    assert "Could not resolve hostname error for HTTP HEAD to 'https://" in error

    # The failed statement above aborts the transaction on this module-scoped
    # connection; roll back so the following tests start clean.
    pgduck_conn.rollback()


def test_denied_key_containing_301_keeps_its_own_error(
    enforcing_s3_server, pgduck_conn
):
    """A denied read reports the denial, on an object whose key happens to
    contain a substring that reads like a redirect status.

    RegionAwareS3FileSystem retries against a freshly probed region when a
    request looks like it went to the wrong one, and it used to decide that by
    searching the error text for "301". That text carries the URL of the object,
    and Iceberg names data files after a uuid, so about one key in a hundred
    turned an unrelated failure into a region probe -- whose own error then
    replaced the denial the caller was about to report.

    The second key is the control: it differs only in not containing "301"."""
    server = enforcing_s3_server
    prefix = "region_mismatch_classification"
    keys = [
        f"{prefix}/00000-0-3016a9de-0e0f-4a1b-9f0e-3b0d1e2f4a5b.parquet",
        f"{prefix}/00000-0-7c4a9de0-0e0f-4a1b-9f0e-3b0d1e2f4a5b.parquet",
    ]

    for key in keys:
        server.client().put_object(Bucket=server.bucket, Key=key, Body=b"denied")

    # allowed under a sibling prefix only, so every read below is denied
    access_key_id, secret_access_key = server.create_scoped_user(
        "region301_reader", [f"{prefix}_allowed"]
    )

    # DuckDB holds secrets in a transactional catalog set, and a denied read
    # aborts the transaction it ran in -- so the rollback that clears the abort
    # takes the secret with it. Re-assert it before each read; without it the
    # second read has no endpoint and goes to the real s3.amazonaws.com.
    create_secret = f"""
        CREATE OR REPLACE SECRET region301 (
            TYPE S3, KEY_ID '{access_key_id}', SECRET '{secret_access_key}',
            REGION '{server.region}', ENDPOINT '{server.endpoint}',
            SCOPE 's3://{server.bucket}/{prefix}',
            URL_STYLE 'path', USE_SSL false
        );
        """
    server.enforce()

    try:
        for key in keys:
            perform_query(create_secret, pgduck_conn)
            error = run_command(
                f"SELECT count(*) FROM read_parquet('s3://{server.bucket}/{key}')",
                pgduck_conn,
                raise_error=False,
            )
            pgduck_conn.rollback()

            assert error is not None, f"the read of {key} was not denied"
            assert "403" in error, f"expected a denial for {key}, got: {error}"
            # a read that lost the secret leaves for the real S3, which can deny
            # it too -- for having no credentials, which proves nothing here
            assert server.endpoint in error, f"{key} missed moto: {error}"
            assert key in error, f"{key}: the error is about another request: {error}"
    finally:
        server.relax()
        perform_query("DROP SECRET IF EXISTS region301", pgduck_conn)
        pgduck_conn.rollback()


def test_pg_lake_remove_file_glob_recursive(s3, pgduck_conn):
    """The glob + pg_lake_remove_file form that DeleteRemotePrefix uses deletes
    every object under a prefix, recursing into sub-prefixes, and leaves objects
    outside the pattern untouched.

    The call goes in WHERE rather than the select list because DuckDB prunes a
    projection that nothing reads, and count(*) reads none of it."""
    prefix = "test_remove_files/tbl"

    keys = [
        f"{prefix}/metadata/v1.metadata.json",
        f"{prefix}/metadata/snap.avro",
        f"{prefix}/data/a.parquet",
        f"{prefix}/data/nested/b.parquet",
    ]
    for key in keys:
        s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=b"x")

    # a sibling object outside the pattern must survive
    survivor = "test_remove_files/other/keep.parquet"
    s3.put_object(Bucket=TEST_BUCKET, Key=survivor, Body=b"x")

    results = perform_query_on_cursor(
        f"SELECT count(*) FROM glob('s3://{TEST_BUCKET}/{prefix}/**') "
        "WHERE pg_lake_remove_file(file)",
        pgduck_conn,
    )
    assert results[0][0] == len(keys)

    assert list_objects(s3, TEST_BUCKET, f"{prefix}/") == []
    assert list_objects(s3, TEST_BUCKET, survivor) == [survivor]

    # cleanup
    s3.delete_object(Bucket=TEST_BUCKET, Key=survivor)
    pgduck_conn.rollback()


def test_pg_lake_remove_file_glob_batches_over_1000(s3, pgduck_conn):
    """More than 1000 matched objects must all be deleted: the DeleteObjects
    request caps at 1000 keys, so this crosses the batch boundary and exercises
    the multi-batch loop."""
    prefix = "test_remove_files_batch"
    count = 1001

    for i in range(count):
        s3.put_object(Bucket=TEST_BUCKET, Key=f"{prefix}/f{i}.parquet", Body=b"x")

    results = perform_query_on_cursor(
        f"SELECT count(*) FROM glob('s3://{TEST_BUCKET}/{prefix}/**') "
        "WHERE pg_lake_remove_file(file)",
        pgduck_conn,
    )
    assert results[0][0] == count

    # nothing left under the prefix (list_objects_v2 caps a page at 1000, so a
    # non-empty first page would already prove leftovers)
    assert list_objects(s3, TEST_BUCKET, f"{prefix}/") == []

    pgduck_conn.rollback()


def test_pg_lake_remove_file_glob_xml_special_chars(s3, pgduck_conn):
    """S3 allows '&', '<' and '>' in object keys. Those have to be escaped in the
    DeleteObjects XML body: unescaped, the body is malformed XML and S3 rejects
    the whole batch, so a table whose location prefix contains one of them would
    never be cleaned up."""
    prefix = "test_remove_files_xml"

    keys = [
        f"{prefix}/a&b/data.parquet",
        f"{prefix}/c<d>e/data.parquet",
        f"{prefix}/plain/data.parquet",
    ]
    for key in keys:
        s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=b"x")

    results = perform_query_on_cursor(
        f"SELECT count(*) FROM glob('s3://{TEST_BUCKET}/{prefix}/**') "
        "WHERE pg_lake_remove_file(file)",
        pgduck_conn,
    )
    assert results[0][0] == len(keys)

    assert list_objects(s3, TEST_BUCKET, f"{prefix}/") == []

    pgduck_conn.rollback()


def test_pg_lake_remove_file_glob_empty(s3, pgduck_conn):
    """A prefix with nothing under it is not an error: dropping a table whose
    files are already gone, or that never wrote any, still has to succeed."""
    results = perform_query_on_cursor(
        f"SELECT count(*) FROM glob('s3://{TEST_BUCKET}/test_remove_files_empty/**') "
        "WHERE pg_lake_remove_file(file)",
        pgduck_conn,
    )
    assert results[0][0] == 0

    pgduck_conn.rollback()


def test_pg_lake_remove_file_multiple_rows(s3, pgduck_conn):
    """pg_lake_remove_file is a scalar function, but DuckDB calls it with a whole
    vector at a time, so a multi-row statement deletes a set of files that share
    no common glob -- and the ones that live in the same bucket go out in a single
    DeleteObjects request rather than one request each."""
    keys = [
        "test_remove_file_rows/a/one.parquet",
        "test_remove_file_rows/b/two.parquet",
        "test_remove_file_rows/deep/nested/three.parquet",
        "test_remove_file_rows_elsewhere/four.parquet",
    ]
    for key in keys:
        s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=b"x")

    # a sibling object that no row names must survive
    survivor = "test_remove_file_rows/a/keep.parquet"
    s3.put_object(Bucket=TEST_BUCKET, Key=survivor, Body=b"x")

    values = ", ".join(f"('s3://{TEST_BUCKET}/{key}')" for key in keys)
    results = perform_query_on_cursor(
        f"SELECT count(*) FROM (VALUES {values}) v(f) WHERE pg_lake_remove_file(f)",
        pgduck_conn,
    )
    assert results[0][0] == len(keys)

    assert list_objects(s3, TEST_BUCKET, "test_remove_file_rows") == [survivor]

    # cleanup
    s3.delete_object(Bucket=TEST_BUCKET, Key=survivor)
    pgduck_conn.rollback()


def test_pg_lake_remove_file_rows_over_1000(s3, pgduck_conn):
    """A multi-row pg_lake_remove_file batches at 1000 keys per DeleteObjects
    request, and DuckDB's vector size is not a multiple of that, so the rows of a
    single vector can straddle a batch boundary.

    The call sits in WHERE rather than the select list because DuckDB prunes a
    projection that nothing reads, and count(*) reads none of it."""
    prefix = "test_remove_file_rows_batch"
    count = 2500

    for i in range(count):
        s3.put_object(Bucket=TEST_BUCKET, Key=f"{prefix}/f{i}.parquet", Body=b"x")

    results = perform_query_on_cursor(
        f"""
        SELECT count(*) FROM generate_series(0,{count - 1}) t(i)
        WHERE pg_lake_remove_file('s3://{TEST_BUCKET}/{prefix}/f' || i || '.parquet')
        """,
        pgduck_conn,
    )
    assert results[0][0] == count

    assert list_objects(s3, TEST_BUCKET, f"{prefix}/") == []

    pgduck_conn.rollback()


def test_pg_lake_remove_file_already_gone(s3, pgduck_conn):
    """Removing a file that is not there is not an error -- a retry after a partly
    completed cleanup has to be able to finish -- and it must not stop the other
    files in the same vector from being deleted."""
    prefix = "test_remove_file_gone"

    present = f"{prefix}/present.parquet"
    s3.put_object(Bucket=TEST_BUCKET, Key=present, Body=b"x")

    values = ", ".join(
        f"('s3://{TEST_BUCKET}/{key}')"
        for key in [f"{prefix}/missing.parquet", present]
    )
    perform_query(
        f"SELECT pg_lake_remove_file(f) FROM (VALUES {values}) v(f)",
        pgduck_conn,
    )

    assert list_objects(s3, TEST_BUCKET, f"{prefix}/") == []

    # and again, now that nothing is left
    perform_query(
        f"SELECT pg_lake_remove_file('s3://{TEST_BUCKET}/{present}')", pgduck_conn
    )

    pgduck_conn.rollback()


def test_poisoned_bucket_region_header_is_rejected(pgduck_conn):
    """Region discovery must only accept a plain AWS region name from the
    x-amz-bucket-region response header, and cache nothing otherwise.

    The endpoint is configured through a scoped secret rather than an
    ?s3_endpoint= query argument, because the probe builds its URL from the
    ParsedS3Url host that S3UrlParse derives from the endpoint before
    ReadQueryParams applies the query string. A URL-level override would never
    reach the probe at all. The assertion that the local server was contacted is
    what keeps this test from passing without exercising the header path.
    """
    poison = "attacker.example/evil"
    bucket = "region-poison-victim"
    hits = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _respond(self):
            # Mimic S3: the bucket-region header is returned even for an
            # unauthenticated HEAD, which is exactly the response the region
            # discovery reads.
            hits.append((self.command, self.path))
            self.send_response(200)
            self.send_header("x-amz-bucket-region", poison)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_HEAD(self):
            self._respond()

        def do_GET(self):
            self._respond()

        def log_message(self, *args):
            pass

    # Bind port 0 and read back the assigned port, so nothing else can claim
    # it between choosing and listening.
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    url = f"s3://{bucket}/object"

    try:
        # Point region discovery at our endpoint over plain HTTP with
        # path-style addressing, so the host stays 127.0.0.1 and the HEAD
        # lands on "/".
        run_command(
            f"""
            CREATE OR REPLACE SECRET region_poison_endpoint (
                TYPE S3,
                KEY_ID 'AKIAIOSFODNN7EXAMPLE',
                SECRET 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
                SCOPE 's3://{bucket}',
                ENDPOINT '127.0.0.1:{port}',
                USE_SSL false,
                URL_STYLE 'path'
            );
            """,
            pgduck_conn,
        )
        pgduck_conn.commit()

        # Ensure we exercise GetBucketRegionFromS3 rather than a cached entry
        # left by an earlier test on this module-scoped connection.
        run_command(f"SELECT pg_lake_clear_region_cache('{url}')", pgduck_conn)

        region = run_query(
            f"SELECT pg_lake_get_bucket_region('{url}') AS region",
            pgduck_conn,
        )[0]["region"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)
        run_command(
            "DROP SECRET IF EXISTS region_poison_endpoint",
            pgduck_conn,
            raise_error=False,
        )
        pgduck_conn.commit()

    # The probe has to have reached us, or the header under test was never
    # served in the first place.
    assert hits, (
        "region discovery never contacted the local endpoint, so this test did "
        "not exercise the x-amz-bucket-region path at all"
    )

    # The value must not be returned, and must not be cached.
    assert region != poison, f"invalid x-amz-bucket-region {region!r} was accepted"

    # Only a plain region name, or an empty result meaning "no usable region",
    # is acceptable here.
    assert region == "" or re.fullmatch(
        r"[a-z0-9]+(-[a-z0-9]+)*", region
    ), f"region discovery returned a value that is not a region: {region!r}"


def test_direct_s3_region_override_is_rejected(pgduck_conn):
    """A region set directly in the URL as ?s3_region= must be refused too.

    That value skips region discovery, since RegionAwareS3FileSystem passes an
    explicit-region URL straight to the underlying S3 file system, so
    RewriteAmazonEndpointForRegion is what has to check it. No s3_endpoint
    override is given here, which keeps the endpoint on *.amazonaws.com so the
    region rewrite is the path exercised.
    """
    poison = "attacker.example/evil"

    # glob() reaches PgLakeS3FileSystem::List, one of the two sites that rewrite
    # an .amazonaws.com endpoint to s3.<region>.amazonaws.com.
    url = f"s3://region-poison-victim/**?s3_region={poison}"

    error = run_command(
        f"SELECT count(*) FROM glob('{url}')",
        pgduck_conn,
        raise_error=False,
    )
    pgduck_conn.rollback()

    # The region has to be refused with a validation error, before any request
    # is built from it. Without the check the statement still fails, but with a
    # connection error naming the host the region was formatted into, which is
    # what the second assertion looks for.
    assert error is not None and "invalid S3 region" in error, (
        "an ?s3_region= value that is not a region was not rejected before "
        f"endpoint construction; got: {error!r}"
    )
    assert (
        error is None or "s3.attacker.example" not in error
    ), f"the region was formatted into the endpoint host: {error!r}"


def test_pg_lake_remove_file_azure(azure, pgduck_conn):
    """Only S3 has a batch delete API, so every other back end takes the fallback
    that removes one file at a time through the file system the ClientContext hands
    out. Nothing else covers that branch.

    That file system is an OpenerFileSystem: it pushes its own opener into each
    call and rejects one from the caller with "OpenerFileSystem cannot take an
    opener". Since that is an InternalException, getting it wrong does not fail the
    statement -- it terminates the server, and every later test with it."""
    prefix = "test_remove_file_azure"

    keys = [f"{prefix}/a.parquet", f"{prefix}/b.parquet"]
    for key in keys:
        azure.upload_blob(name=key, data=b"x")

    values = ", ".join(f"('az://{TEST_BUCKET}/{key}')" for key in keys)
    results = perform_query_on_cursor(
        f"SELECT count(*) FROM (VALUES {values}) v(f) WHERE pg_lake_remove_file(f)",
        pgduck_conn,
    )
    assert results[0][0] == len(keys)

    assert list(azure.list_blobs(name_starts_with=f"{prefix}/")) == []

    pgduck_conn.rollback()


def _moto_s3_secret(name, key_id, secret, server, scope):
    return f"""
        CREATE OR REPLACE SECRET {name} (
            TYPE S3, KEY_ID '{key_id}', SECRET '{secret}',
            REGION '{server.region}', ENDPOINT '{server.endpoint}',
            SCOPE '{scope}',
            URL_STYLE 'path', USE_SSL false
        );
        """


def test_batch_delete_signs_with_the_objects_own_secret(
    enforcing_s3_server, pgduck_conn
):
    """A batch delete has to be signed with the credentials its objects resolve
    to, not with the ones the bucket resolves to.

    The keys of a DeleteObjects request travel in the body of a POST to the
    bucket, so the bucket is the only URL the request itself names. But DuckDB
    selects a secret by longest matching URL prefix, and a secret scoped to a
    prefix inside the bucket does not match the bucket URL -- so reading the
    credentials from there picks up whatever covers the bucket as a whole, and
    the delete is refused even though the caller holds a credential for exactly
    the objects it is deleting.

    The bucket-wide secret here is the one that must not be chosen: its user can
    only reach a sibling prefix."""
    server = enforcing_s3_server
    prefix = "delete_objects_prefix_scope"
    keys = [f"{prefix}/data/{name}.parquet" for name in ("a", "b", "c")]

    for key in keys:
        server.client().put_object(Bucket=server.bucket, Key=key, Body=b"x")

    scoped_key_id, scoped_secret = server.create_bucket_user("delete_prefix_scoped")
    # deliberately powerless over the objects above
    bucket_key_id, bucket_secret = server.create_scoped_user(
        "delete_bucket_wide", [f"{prefix}_elsewhere"], actions=("s3:DeleteObject",)
    )

    create_secrets = _moto_s3_secret(
        "deletebucketwide",
        bucket_key_id,
        bucket_secret,
        server,
        f"s3://{server.bucket}",
    ) + _moto_s3_secret(
        "deleteprefixscoped",
        scoped_key_id,
        scoped_secret,
        server,
        f"s3://{server.bucket}/{prefix}",
    )

    values = ", ".join(f"('s3://{server.bucket}/{key}')" for key in keys)
    server.enforce()

    try:
        perform_query(create_secrets, pgduck_conn)
        results = run_query(
            f"SELECT count(*) AS removed FROM (VALUES {values}) removals(path) "
            "WHERE pg_lake_remove_file(path)",
            pgduck_conn,
        )
        assert results[0]["removed"] == len(keys)
        assert list_objects(server.client(), server.bucket, prefix) == []
    finally:
        pgduck_conn.rollback()
        server.relax()
        perform_query(
            "DROP SECRET IF EXISTS deletebucketwide; "
            "DROP SECRET IF EXISTS deleteprefixscoped",
            pgduck_conn,
        )
        pgduck_conn.rollback()


def test_batch_delete_does_not_share_one_secret_across_scopes(
    enforcing_s3_server, pgduck_conn
):
    """One bucket can hold several prefixes with a secret of their own, so the
    first object's secret is not necessarily the right one for the whole set: a
    request only carries one signature, which means one request per credential.

    The second prefix's secret here names a key that is not a principal at all,
    so a request signed with it is refused. If both prefixes went out in one
    request, signed from whichever object came first, that refusal would never
    happen and the second prefix's objects would be deleted with the first
    prefix's credentials."""
    server = enforcing_s3_server
    prefix = "delete_objects_two_scopes"
    known_keys = [f"{prefix}/known/{name}.parquet" for name in ("a", "b")]
    unknown_keys = [f"{prefix}/unknown/{name}.parquet" for name in ("a", "b")]

    for key in known_keys + unknown_keys:
        server.client().put_object(Bucket=server.bucket, Key=key, Body=b"x")

    known_key_id, known_secret = server.create_bucket_user("delete_known_scope")

    create_secrets = _moto_s3_secret(
        "deleteknownscope",
        known_key_id,
        known_secret,
        server,
        f"s3://{server.bucket}/{prefix}/known",
    ) + _moto_s3_secret(
        "deleteunknownscope",
        "AKIAUNKNOWNPRINCIPAL",
        "no-such-secret",
        server,
        f"s3://{server.bucket}/{prefix}/unknown",
    )

    values = ", ".join(
        f"('s3://{server.bucket}/{key}')" for key in known_keys + unknown_keys
    )
    server.enforce()

    try:
        perform_query(create_secrets, pgduck_conn)
        error = run_command(
            f"SELECT count(*) FROM (VALUES {values}) removals(path) "
            "WHERE pg_lake_remove_file(path)",
            pgduck_conn,
            raise_error=False,
        )
        pgduck_conn.rollback()

        assert error is not None, "the unknown principal's batch was not refused"
        # moto rejects the signature of a list whose Prefix contains a slash,
        # so list the whole prefix and split the keys here
        remaining = list_objects(server.client(), server.bucket, prefix)

        # the refused batch's objects are still there: they were never part of a
        # request signed with the other prefix's credentials
        assert set(unknown_keys) <= set(remaining), f"deleted anyway: {remaining}"

        # and the batch whose credentials do work went through. Batches go out in
        # path order, so that one ran before the refusal ended the statement.
        assert set(known_keys).isdisjoint(remaining), f"not deleted: {remaining}"
    finally:
        server.relax()
        perform_query(
            "DROP SECRET IF EXISTS deleteknownscope; "
            "DROP SECRET IF EXISTS deleteunknownscope",
            pgduck_conn,
        )
        pgduck_conn.rollback()


@pytest.fixture
def applied_but_failed_proxy(s3, pgduck_conn):
    bucket = "nooverwritebucket"
    if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(
            Bucket=bucket,
            CreateBucketConfiguration={"LocationConstraint": TEST_AWS_REGION},
        )
    s3.put_bucket_versioning(
        Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}
    )
    proxy = AppliedButFailedS3Proxy()
    proxy.bucket = bucket

    try:
        perform_query(
            f"""
            CREATE OR REPLACE SECRET no_overwrite_proxy (
                TYPE S3, KEY_ID 'testing', SECRET 'testing',
                ENDPOINT '127.0.0.1:{proxy.port}',
                SCOPE 's3://{bucket}', URL_STYLE 'path', USE_SSL false
            );
            """,
            pgduck_conn,
        )
        pgduck_conn.commit()
        yield proxy
    finally:
        proxy.close()
        perform_query("DROP SECRET IF EXISTS no_overwrite_proxy", pgduck_conn)
        perform_query("RESET pg_lake_no_overwrite_prefix", pgduck_conn)
        pgduck_conn.commit()


def _versions(s3, bucket, key):
    response = s3.list_object_versions(Bucket=bucket, Prefix=key)
    return [v["ETag"] for v in response.get("Versions", []) if v["Key"] == key]


def test_no_overwrite_write_survives_retry_and_rejects_late_replay(
    s3, pgduck_conn, applied_but_failed_proxy
):
    """A file written under pg_lake_no_overwrite_prefix is sent with
    If-None-Match: *. When the first attempt is applied but answered with a
    503, httpfs's retry finds the key taken, sees that it holds our bytes and
    succeeds. A late copy of the first attempt is then refused, so the
    committed object is never replaced."""
    proxy = applied_but_failed_proxy
    bucket = proxy.bucket
    key = "fresh/0c8a6e1e/data_0.parquet"

    perform_query(
        f"SET pg_lake_no_overwrite_prefix TO 's3://{bucket}/fresh/0c8a6e1e'",
        pgduck_conn,
    )
    perform_query(
        f"COPY (SELECT * FROM range(100)) TO 's3://{bucket}/{key}'", pgduck_conn
    )
    pgduck_conn.commit()

    assert all(h.get("If-None-Match") == "*" for h in proxy.put_headers)
    assert len(proxy.put_headers) >= 2, "the 503 should have caused a retry"
    assert len(_versions(s3, bucket, key)) == 1

    # the abandoned first attempt arrives after the write has finished
    assert proxy.replay_first_put(f"/{bucket}/{key}") == 412
    assert len(_versions(s3, bucket, key)) == 1

    result = run_query(f"SELECT count(*) AS n FROM 's3://{bucket}/{key}'", pgduck_conn)
    assert result[0]["n"] == 100


def test_write_outside_no_overwrite_prefix_can_be_replaced(
    s3, pgduck_conn, applied_but_failed_proxy
):
    """Writes that are not under pg_lake_no_overwrite_prefix, such as a user's
    COPY ... TO, keep overwriting, which is also what lets a late copy of an
    earlier attempt replace the object."""
    proxy = applied_but_failed_proxy
    bucket = proxy.bucket
    key = "user/data.parquet"

    perform_query(
        f"SET pg_lake_no_overwrite_prefix TO 's3://{bucket}/fresh/0c8a6e1e'",
        pgduck_conn,
    )
    perform_query(
        f"COPY (SELECT * FROM range(100)) TO 's3://{bucket}/{key}'", pgduck_conn
    )
    pgduck_conn.commit()

    assert all("If-None-Match" not in h for h in proxy.put_headers)
    versions_before = len(_versions(s3, bucket, key))

    assert proxy.replay_first_put(f"/{bucket}/{key}") == 200
    assert len(_versions(s3, bucket, key)) == versions_before + 1


def test_no_overwrite_write_refuses_a_different_object(
    s3, pgduck_conn, applied_but_failed_proxy
):
    """A no-overwrite write to a key that holds some other object fails rather
    than replacing it."""
    proxy = applied_but_failed_proxy
    bucket = proxy.bucket
    key = "fresh/7d41b2c9/data_0.parquet"
    original = s3.put_object(Bucket=bucket, Key=key, Body=b"not ours")["ETag"]

    # no injected failure for this key
    proxy.first_puts[f"/{bucket}/{key}"] = None

    perform_query(
        f"SET pg_lake_no_overwrite_prefix TO 's3://{bucket}/fresh/7d41b2c9'",
        pgduck_conn,
    )
    error = run_command(
        f"COPY (SELECT * FROM range(100)) TO 's3://{bucket}/{key}'",
        pgduck_conn,
        raise_error=False,
    )
    pgduck_conn.rollback()
    assert "Precondition Failed" in str(error), error

    # DuckDB removes the output of a failed COPY, but nothing replaced it
    assert all(h.get("If-None-Match") == "*" for h in proxy.put_headers)
    assert _versions(s3, bucket, key) == [original]
