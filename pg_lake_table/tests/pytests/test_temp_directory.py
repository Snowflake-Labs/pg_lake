"""pg_lake_engine.temp_directory validation and cleanup of leftover temp files."""

import os
import pathlib
import signal
import socket
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Optional

import psycopg2
import pytest
from utils_pytest import *

LEFTOVER_FILE = "pgsql_tmp4242.0"
UNRELATED_FILE = "keep_me.txt"


@pytest.mark.parametrize(
    argnames=("value", "message"),
    argvalues=[
        pytest.param("relative/path", "must be an absolute path", id="relative"),
        pytest.param(
            "/" + "a" * 4096, "must be shorter than", id="longer_than_maxpgpath"
        ),
    ],
)
def test_temp_directory_rejects_invalid_values(
    superuser_conn, value: str, message: str
) -> None:
    # ALTER SYSTEM cannot run in a transaction block, and the check hook rejects
    # the value before anything is written to postgresql.auto.conf.
    conn = open_pg_conn()
    conn.autocommit = True
    try:
        with pytest.raises(psycopg2.errors.InvalidParameterValue, match=message):
            run_command(
                query=f"ALTER SYSTEM SET pg_lake_engine.temp_directory TO '{value}'",
                conn=conn,
            )
    finally:
        conn.close()


def _free_port() -> int:
    with socket.socket() as port_socket:
        port_socket.bind(("127.0.0.1", 0))
        return port_socket.getsockname()[1]


def _pg_ctl_start(*, data_directory: str, port: int) -> None:
    subprocess.run(
        [
            f"{PG_BINDIR}/pg_ctl",
            "-D",
            data_directory,
            "-o",
            f"-p {port} -k /tmp",
            "-l",
            f"{data_directory}/logfile",
            "-w",
            "start",
        ],
        check=True,
    )


def _connect(*, port: int) -> psycopg2.extensions.connection:
    conn = psycopg2.connect(
        host="localhost", port=port, dbname="postgres", user=server_params.PG_USER
    )
    conn.autocommit = True
    return conn


def _wait_for_connection(*, port: int, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            _connect(port=port).close()
            return
        except psycopg2.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def _plant_files(*, temp_directory: pathlib.Path) -> None:
    (temp_directory / LEFTOVER_FILE).write_text("leftover")
    (temp_directory / UNRELATED_FILE).write_text("unrelated")


def _file_names(*, temp_directory: pathlib.Path) -> set[str]:
    return {entry.name for entry in temp_directory.iterdir()}


@contextmanager
def _instance(
    *,
    directory: pathlib.Path,
    remove_temp_files_after_crash: bool,
    temp_directory: Optional[pathlib.Path],
) -> Iterator[tuple[str, int]]:
    """Run a separate PostgreSQL instance, since the setting is postmaster-only."""
    data_directory = str(directory / "pgdata")
    port = _free_port()
    with pytest.MonkeyPatch.context() as patch:
        # This extra cluster tests the installed version; the shared suite
        # cluster owns any requested pg_upgrade run.
        patch.delenv("TEST_PG_UPGRADE_FROM_BINDIR", raising=False)
        extra_args = os.environ.get("PGLAKE_EXTRA_INITDB_ARGS", "")
        temp_directory_arg = (
            f" --set pg_lake_engine.temp_directory={temp_directory}"
            if temp_directory is not None
            else ""
        )
        patch.setenv(
            "PGLAKE_EXTRA_INITDB_ARGS",
            extra_args
            + temp_directory_arg
            + f" --set remove_temp_files_after_crash={'on' if remove_temp_files_after_crash else 'off'}",
        )
        start_postgres(
            db_path=data_directory, db_user=server_params.PG_USER, db_port=port
        )
    try:
        yield data_directory, port
    finally:
        stop_postgres(db_path=data_directory)


def test_temp_directory_is_cleaned_at_server_start(tmp_path_factory) -> None:
    directory = tmp_path_factory.mktemp("temp_directory_start")
    temp_directory = directory / "lake_tmp"
    temp_directory.mkdir(mode=0o700)

    with _instance(
        directory=directory,
        remove_temp_files_after_crash=True,
        temp_directory=temp_directory,
    ) as (data_directory, port):
        conn = _connect(port=port)
        assert run_query(query="SHOW pg_lake_engine.temp_directory", conn=conn) == [
            [str(temp_directory)]
        ]
        conn.close()

        stop_postgres(db_path=data_directory)
        _plant_files(temp_directory=temp_directory)
        _pg_ctl_start(data_directory=data_directory, port=port)

        assert _file_names(temp_directory=temp_directory) == {UNRELATED_FILE}


@pytest.mark.parametrize(
    argnames=("remove_temp_files_after_crash", "expected_files"),
    argvalues=[
        pytest.param(True, {UNRELATED_FILE}, id="removed"),
        pytest.param(False, {LEFTOVER_FILE, UNRELATED_FILE}, id="kept"),
    ],
)
def test_temp_directory_cleanup_after_crash_follows_postgres_setting(
    tmp_path_factory,
    remove_temp_files_after_crash: bool,
    expected_files: set[str],
) -> None:
    directory = tmp_path_factory.mktemp("temp_directory_crash")
    temp_directory = directory / "lake_tmp"
    temp_directory.mkdir(mode=0o700)

    with _instance(
        directory=directory,
        remove_temp_files_after_crash=remove_temp_files_after_crash,
        temp_directory=temp_directory,
    ) as (_, port):
        _plant_files(temp_directory=temp_directory)

        conn = _connect(port=port)
        backend_pid = run_query(query="SELECT pg_backend_pid()", conn=conn)[0][0]
        # A killed backend makes the postmaster restart all backends.
        os.kill(backend_pid, signal.SIGKILL)
        conn.close()
        _wait_for_connection(port=port)

        assert _file_names(temp_directory=temp_directory) == expected_files


def _copy_to_s3(*, port: int, name: str) -> None:
    """Run a statement that stages its data in a local temporary file."""
    conn = _connect(port=port)
    try:
        run_command("CREATE EXTENSION IF NOT EXISTS pg_lake_copy CASCADE", conn)
        run_command(
            f"""
            COPY (SELECT s AS id FROM generate_series(1, 1000) s)
            TO 's3://{TEST_BUCKET}/{name}/data.parquet'
            """,
            conn,
        )
    finally:
        conn.close()


def _leftover_temp_files(*, temp_directory: pathlib.Path) -> list[str]:
    return sorted(
        name
        for name in _file_names(temp_directory=temp_directory)
        if name.startswith("pgsql_tmp")
    )


def test_temp_files_are_written_to_temp_directory(
    pgduck_server, tmp_path_factory
) -> None:
    directory = tmp_path_factory.mktemp("temp_directory_used")
    # The directory does not exist yet; only generating a temporary file in it
    # creates it, so its existence shows that the setting is used.
    temp_directory = directory / "lake_tmp"

    with _instance(
        directory=directory,
        remove_temp_files_after_crash=True,
        temp_directory=temp_directory,
    ) as (data_directory, port):
        assert not temp_directory.exists()

        _copy_to_s3(port=port, name="temp_directory_used")

        assert temp_directory.is_dir()
        assert _leftover_temp_files(temp_directory=temp_directory) == []
        assert not list(pathlib.Path(data_directory, "base", "pgsql_tmp").glob("*"))


def test_temp_files_default_to_data_directory(pgduck_server, tmp_path_factory) -> None:
    directory = tmp_path_factory.mktemp("temp_directory_default")

    with _instance(
        directory=directory,
        remove_temp_files_after_crash=True,
        temp_directory=None,
    ) as (data_directory, port):
        default_directory = pathlib.Path(data_directory, "base", "pgsql_tmp")
        assert not default_directory.exists()

        _copy_to_s3(port=port, name="temp_directory_default")

        assert default_directory.is_dir()
        assert _leftover_temp_files(temp_directory=default_directory) == []
