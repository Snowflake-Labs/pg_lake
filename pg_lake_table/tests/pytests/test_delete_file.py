import pytest
from utils_pytest import *


def test_delete_not_allowed(pg_conn, s3, extension):
    url = "s3://{TEST_BUCKET}/test_delete_not_allowed/test.parquet"

    error = run_command(
        f"""
        select lake_file.delete('{url}');
    """,
        pg_conn,
        raise_error=False,
    )
    assert "permission denied for function delete" in error

    pg_conn.rollback()


def test_delete_granted(pg_conn, superuser_conn, app_user, s3, extension):
    url = f"s3://{TEST_BUCKET}/test_delete_granted/test.parquet"

    run_command(f"copy (select 1) to '{url}'", superuser_conn)
    run_command(
        f"grant execute on function lake_file.delete(text) to {app_user}",
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        run_command(f"select lake_file.delete('{url}')", pg_conn)
        result = run_query(f"select lake_file.exists('{url}') exists", pg_conn)
        assert not result[0]["exists"]
    finally:
        pg_conn.rollback()
        run_command(
            f"revoke execute on function lake_file.delete(text) from {app_user}",
            superuser_conn,
        )
        superuser_conn.commit()


def test_delete_deprecated_setting_off(superuser_conn, s3, extension):
    url = f"s3://{TEST_BUCKET}/test_delete_setting_off/test.parquet"

    error = run_command(
        f"""
        set local pg_lake_table.enable_delete_file_function to off;
        select lake_file.delete('{url}');
    """,
        superuser_conn,
        raise_error=False,
    )
    assert "file deletion has been disabled" in error

    superuser_conn.rollback()


def test_delete(superuser_conn, s3, extension):
    url = f"s3://{TEST_BUCKET}/test_delete/test.parquet"
    cached_path = Path(
        f"{server_params.PGDUCK_CACHE_DIR}/s3/{TEST_BUCKET}/test_delete/pgl-cache.test.parquet"
    )

    run_command(
        f"""
        copy (select 1) to '{url}';
    """,
        superuser_conn,
    )

    result = run_query(f"select lake_file.exists('{url}') exists", superuser_conn)
    assert result[0]["exists"]
    assert cached_path.exists()

    error = run_command(
        f"""
        select lake_file.delete('{url}')
    """,
        superuser_conn,
        raise_error=False,
    )

    result = run_query(f"select lake_file.exists('{url}') exists", superuser_conn)
    assert not result[0]["exists"]
    assert not cached_path.exists()

    superuser_conn.rollback()
