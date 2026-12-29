"""
pg_lake writes every data file to a fresh path, and a committed data file must
never be replaced. The upload of such a file is create-only (If-None-Match: *),
so that a delayed copy of an earlier attempt cannot overwrite it after the
transaction committed (#1040).

The proxy applies the first PutObject of each Parquet file but answers it with
503 SlowDown, so httpfs retries an upload that S3 has already applied, and the
test can deliver that first attempt again after commit.
"""

import pytest
from utils_pytest import *

BUCKET = "createonlylake"


@pytest.fixture
def lake_proxy(s3, pgduck_conn):
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(
            Bucket=BUCKET,
            CreateBucketConfiguration={"LocationConstraint": TEST_AWS_REGION},
        )
    s3.put_bucket_versioning(
        Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"}
    )

    proxy = AppliedButFailedS3Proxy(fail_key=r"\.parquet$")

    try:
        run_command(
            f"""
            CREATE OR REPLACE SECRET create_only_lake (
                TYPE S3, KEY_ID 'testing', SECRET 'testing',
                ENDPOINT '127.0.0.1:{proxy.port}',
                SCOPE 's3://{BUCKET}', URL_STYLE 'path', USE_SSL false
            );
            """,
            pgduck_conn,
        )
        pgduck_conn.commit()
        yield proxy
    finally:
        proxy.close()
        run_command("DROP SECRET IF EXISTS create_only_lake", pgduck_conn)
        pgduck_conn.commit()


def _versions(s3, path):
    key = path.removeprefix(f"s3://{BUCKET}/")
    response = s3.list_object_versions(Bucket=BUCKET, Prefix=key)
    return [v["ETag"] for v in response.get("Versions", []) if v["Key"] == key]


def _data_files(table, conn):
    return [
        row[0]
        for row in run_query(
            f"SELECT path FROM lake_table.files WHERE table_name = '{table}'::regclass",
            conn,
        )
    ]


def _proxy_path(path):
    return "/" + path.removeprefix("s3://")


def test_data_files_survive_retry_and_late_replay(
    s3, superuser_conn, extension, lake_proxy
):
    table = "create_only_data_files"
    run_command(
        f"""
        CREATE TABLE {table} (id int, label text)
        USING iceberg WITH (location = 's3://{BUCKET}/{table}');
        INSERT INTO {table} VALUES (1, 'a'), (2, 'b');
        """,
        superuser_conn,
    )
    superuser_conn.commit()

    # copy-on-write and merge-on-read deletes write new files as well
    run_command(f"UPDATE {table} SET label = 'z' WHERE id = 1", superuser_conn)
    superuser_conn.commit()
    run_command(f"INSERT INTO {table} VALUES (3, 'c')", superuser_conn)
    superuser_conn.commit()
    run_command(f"DELETE FROM {table} WHERE id = 3", superuser_conn)
    superuser_conn.commit()

    written = [p for p in lake_proxy.first_puts if p.endswith(".parquet")]
    assert len(written) >= 3
    parquet_puts = [
        h for h in lake_proxy.put_headers if h.get("If-None-Match") is not None
    ]
    assert len(parquet_puts) >= 2 * len(written), "each injected 503 is retried"

    # the abandoned first attempts arrive after commit, and are refused
    for path in written:
        assert lake_proxy.replay_first_put(path) == 412

    for path in _data_files(table, superuser_conn):
        assert len(_versions(s3, path)) == 1, path

    assert run_query(f"SELECT id, label FROM {table} ORDER BY id", superuser_conn) == [
        [1, "z"],
        [2, "b"],
    ]

    run_command(f"DROP TABLE {table}", superuser_conn)
    superuser_conn.commit()


def test_data_files_can_be_replaced_when_create_only_is_off(
    s3, superuser_conn, extension, lake_proxy
):
    """With pg_lake_engine.create_only_data_files off, a late copy of the
    first attempt replaces the committed data file, as in #1040."""
    table = "create_only_data_files_off"
    run_command("SET pg_lake_engine.create_only_data_files TO off", superuser_conn)
    try:
        run_command(
            f"""
            CREATE TABLE {table} (id int, label text)
            USING iceberg WITH (location = 's3://{BUCKET}/{table}');
            INSERT INTO {table} VALUES (1, 'a'), (2, 'b');
            """,
            superuser_conn,
        )
        superuser_conn.commit()

        assert all("If-None-Match" not in h for h in lake_proxy.put_headers)

        [path] = _data_files(table, superuser_conn)
        versions_at_commit = len(_versions(s3, path))

        assert lake_proxy.replay_first_put(_proxy_path(path)) == 200
        assert len(_versions(s3, path)) == versions_at_commit + 1
    finally:
        superuser_conn.rollback()
        run_command("RESET pg_lake_engine.create_only_data_files", superuser_conn)
        run_command(f"DROP TABLE IF EXISTS {table}", superuser_conn)
        superuser_conn.commit()
