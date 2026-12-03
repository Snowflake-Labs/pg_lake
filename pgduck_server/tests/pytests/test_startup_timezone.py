import socket
from pathlib import Path

import psycopg2
import pytest
from utils_pytest import *
from utils_protocol import *


def connect(options=None):
    params = {
        "host": server_params.PGDUCK_UNIX_DOMAIN_PATH,
        "port": server_params.PGDUCK_PORT,
    }
    if options is not None:
        params["options"] = options

    conn = psycopg2.connect(**params)
    conn.autocommit = True
    return conn


def current_timezone(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT current_setting('TimeZone')")
        return cur.fetchone()[0]


@pytest.fixture(scope="module")
def default_timezone(pgduck_server):
    conn = connect()
    try:
        yield current_timezone(conn)
    finally:
        conn.close()


@pytest.mark.parametrize(
    "options",
    [
        "-c TimeZone=Asia/Tokyo",
        "-cTimeZone=Asia/Tokyo",
        "--TimeZone=Asia/Tokyo",
        "-c timezone=Asia/Tokyo",
        "-c work_mem=12MB -c TimeZone=UTC -c TimeZone=Asia/Tokyo",
        "-c TimeZone=Asia\\/Tokyo",
    ],
)
def test_startup_options_set_timezone(pgduck_server, options):
    conn = connect(options)
    try:
        assert current_timezone(conn) == "Asia/Tokyo"
        assert conn.get_parameter_status("TimeZone") == "Asia/Tokyo"
    finally:
        conn.close()


@pytest.mark.parametrize(
    "options", [None, "-c work_mem=12MB", "-c TimeZone=Asia/Xxxxx", "-c TimeZone=UTC'"]
)
def test_startup_reports_default_timezone(pgduck_server, default_timezone, options):
    # an unknown zone is ignored, as a SET of one is
    conn = connect(options)
    try:
        assert current_timezone(conn) == default_timezone
        assert conn.get_parameter_status("TimeZone") == default_timezone
    finally:
        conn.close()


def test_set_reports_timezone(pgduck_server, default_timezone):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET TimeZone = 'America/New_York'")
            assert conn.get_parameter_status("TimeZone") == "America/New_York"

            with pytest.raises(psycopg2.Error, match="Unknown TimeZone"):
                cur.execute("SET TimeZone = 'Asia/Xxxxx'")
            assert conn.get_parameter_status("TimeZone") == "America/New_York"

            cur.execute(
                "SET TimeZone = 'Asia/Tokyo'; SELECT current_setting('TimeZone')"
            )
            assert cur.fetchone()[0] == "Asia/Tokyo"
            assert conn.get_parameter_status("TimeZone") == "Asia/Tokyo"

            cur.execute("RESET TimeZone")
            assert conn.get_parameter_status("TimeZone") == current_timezone(conn)
            assert current_timezone(conn) != "Asia/Tokyo"
    finally:
        conn.close()


def test_set_after_another_statement_reports_timezone(pgduck_server, default_timezone):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1; SET TimeZone = 'Asia/Tokyo'")
        assert conn.get_parameter_status("TimeZone") == "Asia/Tokyo"
    finally:
        conn.close()


def test_set_before_a_failing_statement_reports_timezone(
    pgduck_server, default_timezone
):
    # the SET has run when the statement after it fails
    conn = connect()
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg2.Error):
                cur.execute(
                    "SELECT 1; SET TimeZone = 'Asia/Tokyo'; SELECT * FROM no_such_table"
                )
        assert conn.get_parameter_status("TimeZone") == "Asia/Tokyo"
        assert current_timezone(conn) == "Asia/Tokyo"
    finally:
        conn.close()


def test_extended_protocol_set_reports_timezone(pgduck_server, default_timezone):
    socket_path = str(
        Path(server_params.PGDUCK_UNIX_DOMAIN_PATH)
        / f".s.PGSQL.{server_params.PGDUCK_PORT}"
    )
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(5)
        s.connect(socket_path)
        send_startup_message(s)
        read_until(s, "Z")

        send_parse_message(s, "SET TimeZone = 'Asia/Tokyo'")
        send_bind_message(s)
        send_execute_message(s)
        send_sync_message(s)
        statuses = [payload for msg, payload in read_until(s, "Z") if msg == "S"]
        assert b"TimeZone\x00Asia/Tokyo\x00" in statuses

        send_termination(s)
