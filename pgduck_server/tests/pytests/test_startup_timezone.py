import psycopg2
import pytest
from utils_pytest import *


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
