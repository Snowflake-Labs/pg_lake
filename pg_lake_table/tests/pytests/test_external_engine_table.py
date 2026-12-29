import io
import re
import socket
import subprocess
import threading
import time

import psycopg2
import pytest
from utils_pytest import *

# Tables of the pg_lake_remote foreign data wrapper are served by an external
# query engine: any server that speaks the PostgreSQL wire protocol and runs
# DuckDB SQL. Most tests use the test pgduck_server itself as that engine, and
# create the remote tables in this schema of its DuckDB database.
ENGINE_SCHEMA = "ext_engine_remote"


def engine_conninfo():
    # Read at run time: installcheck moves pgduck_server to another port after
    # this module is imported.
    return (
        f"host={server_params.PGDUCK_UNIX_DOMAIN_PATH} port={server_params.PGDUCK_PORT}"
    )


# Other tests use the test PostgreSQL server as the engine, which runs the
# simple queries they send, and which makes these remote users authenticate
# with a password.
PG_ENGINE_SCHEMA = "ext_engine_pg_remote"
PG_ENGINE_READER = "ext_engine_reader"
PG_ENGINE_OWNER = "ext_engine_owner"
PG_ENGINE_PASSWORD = "it's a back\\slash"


def quote_literal(value):
    return "'" + value.replace("'", "''") + "'"


@pytest.fixture(scope="module")
def engine_tables(pgduck_conn):
    run_command(
        f"""
        CREATE SCHEMA {ENGINE_SCHEMA};

        -- the columns are in a different order than in the foreign table
        CREATE TABLE {ENGINE_SCHEMA}.events (label varchar, id integer, amount double);
        INSERT INTO {ENGINE_SCHEMA}.events
            SELECT 'event ' || i, i, i * 1.5 FROM range(1, 101) t(i);

        CREATE TABLE {ENGINE_SCHEMA}.users (id integer, name varchar);
        INSERT INTO {ENGINE_SCHEMA}.users SELECT i, 'user ' || i FROM range(1, 11) t(i);

        -- two columns of the same type, swapped compared to the foreign table
        CREATE TABLE {ENGINE_SCHEMA}.swapped (b integer, extra varchar, a integer);
        INSERT INTO {ENGINE_SCHEMA}.swapped SELECT i * 10, 'x', i FROM range(1, 4) t(i);

        -- takes minutes unless the engine cancels it, in constant memory
        CREATE VIEW {ENGINE_SCHEMA}.slow AS SELECT range AS x FROM range(1000000000000);
    """,
        pgduck_conn,
    )
    pgduck_conn.commit()

    yield

    run_command(f"DROP SCHEMA {ENGINE_SCHEMA} CASCADE", pgduck_conn)
    pgduck_conn.commit()


@pytest.fixture(scope="module")
def engine_server(superuser_conn, extension, engine_tables, app_user):
    run_command(
        f"""
        CREATE SERVER ext_engine FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo '{engine_conninfo()}');

        -- the engine uses trust authentication
        CREATE USER MAPPING FOR PUBLIC SERVER ext_engine
            OPTIONS (password_required 'false');

        CREATE SCHEMA ext_engine;
        GRANT USAGE ON SCHEMA ext_engine TO {app_user};

        CREATE FOREIGN TABLE ext_engine.events (id int, amount float8, label text)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'events');

        CREATE FOREIGN TABLE ext_engine.users (id int, name text)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');

        CREATE FOREIGN TABLE ext_engine.slow (x bigint)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'slow');

        -- writes are refused by the table, not by missing privileges
        GRANT ALL ON ALL TABLES IN SCHEMA ext_engine TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    yield

    run_command(
        "DROP SCHEMA ext_engine CASCADE; DROP SERVER ext_engine CASCADE;",
        superuser_conn,
    )
    superuser_conn.commit()


@pytest.fixture(scope="module")
def pg_engine(installcheck, superuser_conn, engine_server, app_user):
    """
    The test PostgreSQL server as an external engine. Its remote users have to
    authenticate with a password, so a query returns the remote user only if
    the user and password of the user mapping reached the engine intact.
    """
    if installcheck:
        pytest.skip("Changes pg_hba.conf of the test server")

    hba_file = run_query("SHOW hba_file", superuser_conn)[0][0]
    with open(hba_file) as f:
        original_hba = f.read()

    with open(hba_file, "w") as f:
        f.write(
            f"host all {PG_ENGINE_READER},{PG_ENGINE_OWNER} 127.0.0.1/32 scram-sha-256\n"
            + original_hba
        )

    password = quote_literal(PG_ENGINE_PASSWORD)

    try:
        run_command(
            f"""
            SELECT pg_reload_conf();

            CREATE ROLE {PG_ENGINE_READER} LOGIN PASSWORD {password};
            CREATE ROLE {PG_ENGINE_OWNER} LOGIN PASSWORD {password};

            CREATE SCHEMA {PG_ENGINE_SCHEMA};
            CREATE VIEW {PG_ENGINE_SCHEMA}.whoami AS SELECT current_user::text AS name;
            CREATE VIEW {PG_ENGINE_SCHEMA}.slow AS SELECT 1 AS x FROM pg_sleep(600);
            GRANT USAGE ON SCHEMA {PG_ENGINE_SCHEMA} TO {PG_ENGINE_READER}, {PG_ENGINE_OWNER};
            GRANT SELECT ON ALL TABLES IN SCHEMA {PG_ENGINE_SCHEMA}
                TO {PG_ENGINE_READER}, {PG_ENGINE_OWNER};

            CREATE SERVER ext_engine_pg FOREIGN DATA WRAPPER pg_lake_remote
                OPTIONS (conninfo 'host=127.0.0.1 port={server_params.PG_PORT} dbname={server_params.PG_DATABASE}');

            -- no password_required 'false', the engine asks for the password
            CREATE USER MAPPING FOR {app_user} SERVER ext_engine_pg
                OPTIONS (user '{PG_ENGINE_READER}', password {password});

            CREATE FOREIGN TABLE ext_engine.whoami (name text)
                SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'whoami');
            CREATE FOREIGN TABLE ext_engine.pg_slow (x int)
                SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'slow');
            GRANT SELECT ON ext_engine.whoami, ext_engine.pg_slow TO {app_user};
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        wait_for_password_authentication(PG_ENGINE_READER)

        yield
    finally:
        superuser_conn.rollback()

        with open(hba_file, "w") as f:
            f.write(original_hba)

        run_command(
            f"""
            SELECT pg_reload_conf();
            DROP SERVER IF EXISTS ext_engine_pg CASCADE;
            DROP SCHEMA IF EXISTS {PG_ENGINE_SCHEMA} CASCADE;
            DROP ROLE IF EXISTS {PG_ENGINE_READER}, {PG_ENGINE_OWNER};
        """,
            superuser_conn,
        )
        superuser_conn.commit()


@pytest.fixture(autouse=True)
def fresh_transactions(superuser_conn, pg_conn):
    """Start each test outside a transaction, also after a failed test."""
    rollback(pg_conn, superuser_conn)
    yield


def wait_for_password_authentication(user):
    """Wait until the server has reloaded pg_hba.conf and asks the user for a password."""

    def asks_for_password():
        try:
            psycopg2.connect(
                host="127.0.0.1",
                port=server_params.PG_PORT,
                dbname=server_params.PG_DATABASE,
                user=user,
                password="",
            ).close()
            return False
        except psycopg2.OperationalError as error:
            assert "password" in str(error), error
            return True

    wait_for(asks_for_password, "pg_hba.conf to be reloaded")


def rollback(*conns):
    """End the transactions of connections, which hold locks after a failed test."""
    for conn in conns:
        conn.rollback()


def wait_for(condition, what, timeout=30):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.1)


def current_count(query, conn):
    """Run a count query in a new transaction, so that it sees fresh statistics."""
    conn.rollback()
    count = run_query(query, conn)[0][0]
    conn.rollback()
    return count


def explain(query, conn):
    result = run_query(f"EXPLAIN (VERBOSE, COSTS OFF) {query}", conn)
    return "\n".join(row[0] for row in result)


def explain_servers(plan):
    return [
        line.strip().removeprefix("Server: ")
        for line in plan.splitlines()
        if line.strip().startswith("Server: ")
    ]


def set_full_pushdown(full_pushdown, conn):
    run_command(
        f"SET pg_lake_table.enable_full_query_pushdown TO {full_pushdown}", conn
    )


def test_server_options(superuser_conn, engine_server):
    error = run_command(
        "CREATE SERVER ext_bad FOREIGN DATA WRAPPER pg_lake_remote",
        superuser_conn,
        raise_error=False,
    )
    assert '"conninfo" option is required' in error
    superuser_conn.rollback()

    error = run_command(
        "CREATE SERVER ext_bad FOREIGN DATA WRAPPER pg_lake_remote OPTIONS (conninfo '')",
        superuser_conn,
        raise_error=False,
    )
    assert 'option "conninfo" cannot be empty' in error
    superuser_conn.rollback()

    # anyone can read the options of a server, so the user and the secrets
    # go into user mappings, and debug options are not offered at all
    server_version = int(run_query("SHOW server_version_num", superuser_conn)[0][0])
    refused = ["user", "password", "sslpassword", "replication"]
    if server_version >= 180000:
        refused += ["oauth_client_secret", "sslkeylogfile"]

    for keyword in refused:
        error = run_command(
            f"""CREATE SERVER ext_bad FOREIGN DATA WRAPPER pg_lake_remote
                   OPTIONS (conninfo 'host=/tmp {keyword}=value')""",
            superuser_conn,
            raise_error=False,
        )
        assert f'"conninfo" option cannot contain "{keyword}"' in error, keyword
        superuser_conn.rollback()

    # client certificates of the server's own
    run_command(
        """CREATE SERVER ext_tls FOREIGN DATA WRAPPER pg_lake_remote
               OPTIONS (conninfo 'host=/tmp sslmode=verify-full sslcert=/certs/c.crt sslkey=/certs/c.key')""",
        superuser_conn,
    )
    superuser_conn.rollback()

    error = run_command(
        """CREATE SERVER ext_bad FOREIGN DATA WRAPPER pg_lake_remote
               OPTIONS (conninfo 'not a conninfo')""",
        superuser_conn,
        raise_error=False,
    )
    assert 'invalid "conninfo" option' in error
    superuser_conn.rollback()

    error = run_command(
        """CREATE SERVER ext_bad FOREIGN DATA WRAPPER pg_lake_remote
               OPTIONS (connifo 'host=/tmp')""",
        superuser_conn,
        raise_error=False,
    )
    assert 'Perhaps you meant the option "conninfo"' in error
    superuser_conn.rollback()

    error = run_command(
        "ALTER SERVER ext_engine OPTIONS (DROP conninfo)",
        superuser_conn,
        raise_error=False,
    )
    assert '"conninfo" option is required' in error
    superuser_conn.rollback()


def test_table_options(superuser_conn, engine_server):
    error = run_command(
        """CREATE FOREIGN TABLE ext_engine.bad (a int) SERVER ext_engine
               OPTIONS (table_name 'users', path 's3://bucket/file.parquet')""",
        superuser_conn,
        raise_error=False,
    )
    assert 'invalid option "path"' in error
    superuser_conn.rollback()

    error = run_command(
        """CREATE FOREIGN TABLE ext_engine.bad (a int) SERVER ext_engine
               OPTIONS (table_name '')""",
        superuser_conn,
        raise_error=False,
    )
    assert 'option "table_name" cannot be empty' in error
    superuser_conn.rollback()

    # the remote table is never named after the foreign table
    error = run_command(
        "CREATE FOREIGN TABLE ext_engine.users_2 (a int) SERVER ext_engine",
        superuser_conn,
        raise_error=False,
    )
    assert '"table_name" option is required for pg_lake_remote tables' in error
    superuser_conn.rollback()

    error = run_command(
        "ALTER FOREIGN TABLE ext_engine.users OPTIONS (DROP table_name)",
        superuser_conn,
        raise_error=False,
    )
    assert '"table_name" option is required for pg_lake_remote tables' in error
    superuser_conn.rollback()


def test_user_mapping_options(superuser_conn, pg_conn, engine_server, app_user):
    error = run_command(
        """CREATE USER MAPPING FOR CURRENT_USER SERVER ext_engine
               OPTIONS (passwd 'secret')""",
        superuser_conn,
        raise_error=False,
    )
    assert 'Perhaps you meant the option "password"' in error
    superuser_conn.rollback()

    error = run_command(
        """CREATE USER MAPPING FOR CURRENT_USER SERVER ext_engine
               OPTIONS (sslmode 'require')""",
        superuser_conn,
        raise_error=False,
    )
    assert 'invalid option "sslmode"' in error
    superuser_conn.rollback()

    run_command(
        f"""
        CREATE SERVER ext_engine_tls FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo '{engine_conninfo()} sslmode=prefer');
        GRANT USAGE ON FOREIGN SERVER ext_engine_tls TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        # users set their own credentials, including the passphrase of the
        # client key that a superuser set up for them
        run_command(
            """CREATE USER MAPPING FOR CURRENT_USER SERVER ext_engine_tls
                   OPTIONS (user 'me', password 'secret', sslpassword 'passphrase')""",
            pg_conn,
        )
        pg_conn.rollback()

        # client certificate and key files of this server are superuser-only
        for option in ["sslcert '/certs/me.crt'", "sslkey '/certs/me.key'"]:
            error = run_command(
                f"""CREATE USER MAPPING FOR CURRENT_USER SERVER ext_engine_tls
                       OPTIONS (user 'me', {option})""",
                pg_conn,
                raise_error=False,
            )
            assert "sslcert and sslkey are superuser-only" in error
            pg_conn.rollback()

        run_command(
            f"""CREATE USER MAPPING FOR {app_user} SERVER ext_engine_tls
                   OPTIONS (user 'me', sslcert '/certs/me.crt', sslkey '/certs/me.key')""",
            superuser_conn,
        )
        superuser_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command("DROP SERVER ext_engine_tls CASCADE", superuser_conn)
        superuser_conn.commit()


def test_non_superuser_cannot_create_server(pg_conn, engine_server):
    error = run_command(
        f"""CREATE SERVER ext_mine FOREIGN DATA WRAPPER pg_lake_remote
                OPTIONS (conninfo '{engine_conninfo()}')""",
        pg_conn,
        raise_error=False,
    )
    assert "permission denied for foreign-data wrapper pg_lake_remote" in error
    pg_conn.rollback()


def test_non_superuser_cannot_choose_the_remote_table(
    superuser_conn, pg_conn, engine_server, app_user
):
    # DuckDB reads a name it does not find in its catalog as a file or URL,
    # with the engine's access to the file system and object storage
    run_command(
        f"""
        GRANT USAGE ON FOREIGN SERVER ext_engine TO {app_user};

        CREATE FOREIGN TABLE ext_engine_owned (id int, name text)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');
        ALTER FOREIGN TABLE ext_engine_owned OWNER TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        for options in [
            "table_name '/tmp/secret.csv'",
            f"table_name 's3://{TEST_BUCKET}/secret.parquet'",
            "schema_name '/tmp/secret', table_name 'csv'",
            "table_name 'users'",
        ]:
            error = run_command(
                f"""CREATE FOREIGN TABLE mine (a text) SERVER ext_engine
                        OPTIONS ({options})""",
                pg_conn,
                raise_error=False,
            )
            assert "table_name and schema_name are superuser-only" in error, options
            pg_conn.rollback()

        # nor is the name of the foreign table used instead
        error = run_command(
            'CREATE FOREIGN TABLE "/tmp/secret.csv" (a text) SERVER ext_engine',
            pg_conn,
            raise_error=False,
        )
        assert '"table_name" option is required' in error
        pg_conn.rollback()

        # the owner of a table can rename it, which does not change what it reads
        run_command(
            'ALTER FOREIGN TABLE ext_engine_owned RENAME TO "/tmp/secret.csv"', pg_conn
        )
        assert run_query('SELECT count(*) FROM "/tmp/secret.csv"', pg_conn) == [[10]]

        for alter in [
            "SET table_name '/tmp/secret.csv'",
            "DROP schema_name",
            "SET schema_name '/tmp/secret'",
        ]:
            run_command("SAVEPOINT alter_options", pg_conn)
            error = run_command(
                f'ALTER FOREIGN TABLE "/tmp/secret.csv" OPTIONS ({alter})',
                pg_conn,
                raise_error=False,
            )
            assert "table_name and schema_name are superuser-only" in error, alter
            run_command("ROLLBACK TO SAVEPOINT alter_options", pg_conn)

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            f"""
            DROP FOREIGN TABLE ext_engine_owned;
            REVOKE USAGE ON FOREIGN SERVER ext_engine FROM {app_user};
        """,
            superuser_conn,
        )
        superuser_conn.commit()


def test_create_without_column_list(
    superuser_conn, pg_conn, pgduck_conn, engine_server, app_user
):
    run_command(
        f"""
        CREATE TABLE {ENGINE_SCHEMA}.typed (
            id bigint, price decimal(10,2), happened timestamptz, day date,
            ok boolean, tags integer[], "Mixed Case" varchar);
        INSERT INTO {ENGINE_SCHEMA}.typed VALUES
            (1, 12.34, '2026-01-02 03:04:05+00', '2026-01-02', true, [1, 2], 'x');
    """,
        pgduck_conn,
    )
    pgduck_conn.commit()

    run_command(
        f"""
        CREATE FOREIGN TABLE ext_engine.events_described ()
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'events');
        CREATE FOREIGN TABLE ext_engine.typed ()
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'typed');
        GRANT SELECT ON ext_engine.events_described, ext_engine.typed TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        columns_query = """
            SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
            WHERE attrelid = '{}'::regclass AND attnum > 0 ORDER BY attnum
        """

        # the columns are in the order of the engine's table
        columns = run_query(
            columns_query.format("ext_engine.events_described"), superuser_conn
        )
        assert columns == [
            ["label", "text"],
            ["id", "integer"],
            ["amount", "double precision"],
        ]

        columns = run_query(columns_query.format("ext_engine.typed"), superuser_conn)
        assert columns == [
            ["id", "bigint"],
            ["price", "numeric(10,2)"],
            ["happened", "timestamp with time zone"],
            ["day", "date"],
            ["ok", "boolean"],
            ["tags", "integer[]"],
            ["Mixed Case", "text"],
        ]

        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)

            query = "SELECT id, label FROM ext_engine.events_described WHERE id = 3"
            assert run_query(query, pg_conn) == [[3, "event 3"]]

            query = """
                SELECT id, price::text, happened = '2026-01-02 03:04:05+00', day::text,
                       ok, tags, "Mixed Case"
                FROM ext_engine.typed
            """
            assert run_query(query, pg_conn) == [
                [1, "12.34", True, "2026-01-02", True, [1, 2], "x"]
            ]

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            "DROP FOREIGN TABLE ext_engine.events_described, ext_engine.typed",
            superuser_conn,
        )
        superuser_conn.commit()
        run_command(f"DROP TABLE {ENGINE_SCHEMA}.typed", pgduck_conn)
        pgduck_conn.commit()


def test_create_without_column_list_refuses_fixed_size_arrays(
    superuser_conn, pg_conn, pgduck_conn, engine_server, app_user
):
    # the engine would compare and combine them as arrays of their size
    for column_type in [
        "INTEGER[3]",
        "INTEGER[2][]",
        "INTEGER[][2]",
        "STRUCT(x INTEGER[2])",
        "STRUCT(x INTEGER)[2]",
        "MAP(VARCHAR, INTEGER[2])",
    ]:
        run_command(
            f"CREATE TABLE {ENGINE_SCHEMA}.fixed_array (c {column_type})", pgduck_conn
        )
        pgduck_conn.commit()

        try:
            error = run_command(
                f"""CREATE FOREIGN TABLE ext_engine.fixed_array ()
                        SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'fixed_array')""",
                superuser_conn,
                raise_error=False,
            )
            assert (
                f'type {column_type} of column "c" is not supported' in error
            ), column_type
            superuser_conn.rollback()
        finally:
            run_command(f"DROP TABLE {ENGINE_SCHEMA}.fixed_array", pgduck_conn)
            pgduck_conn.commit()

    # but not lists, nor brackets in a field name or an ENUM value, and a view
    # on the engine that casts a fixed-size array to a list can be read
    run_command(
        f"""
        CREATE TABLE {ENGINE_SCHEMA}.fixed_arrays (
            ints INTEGER[3], lists INTEGER[][], maps MAP(VARCHAR, INTEGER)[],
            s STRUCT("x[2]" INTEGER), e ENUM('a[1]', 'b'));
        INSERT INTO {ENGINE_SCHEMA}.fixed_arrays VALUES (
            [1, 2, 3], [[1, 2], [3, 4]], [MAP {{'k': 1}}, MAP {{'j': 2}}],
            {{'x[2]': 5}}, 'a[1]');
        CREATE VIEW {ENGINE_SCHEMA}.fixed_arrays_as_lists AS
            SELECT ints::INTEGER[] AS ints, lists, maps, s, e
            FROM {ENGINE_SCHEMA}.fixed_arrays;
    """,
        pgduck_conn,
    )
    pgduck_conn.commit()

    run_command(
        f"""
        CREATE FOREIGN TABLE ext_engine.fixed_arrays ()
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'fixed_arrays_as_lists');
        GRANT SELECT ON ext_engine.fixed_arrays TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        columns = run_query(
            """SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
               WHERE attrelid = 'ext_engine.fixed_arrays'::regclass AND attnum > 0
               ORDER BY attnum""",
            superuser_conn,
        )
        types = dict(columns)
        assert types["ints"] == "integer[]"
        assert types["lists"] == "integer[]"
        assert types["maps"].endswith("[]")
        assert not types["s"].endswith("[]")

        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)

            query = "SELECT ints, lists, maps, s, e FROM ext_engine.fixed_arrays"
            assert run_query(query, pg_conn) == [
                [
                    [1, 2, 3],
                    [[1, 2], [3, 4]],
                    r'{"{\"(k,1)\"}","{\"(j,2)\"}"}',
                    "(5)",
                    "a[1]",
                ]
            ], full_pushdown

            query = "SELECT ints FROM ext_engine.fixed_arrays WHERE ints = ARRAY[1, 2]"
            assert run_query(query, pg_conn) == [], full_pushdown

            query = """SELECT ints FROM ext_engine.fixed_arrays
                       UNION ALL SELECT ARRAY[9, 9] ORDER BY 1"""
            assert run_query(query, pg_conn) == [[[1, 2, 3]], [[9, 9]]], full_pushdown

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command("DROP FOREIGN TABLE ext_engine.fixed_arrays", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""DROP VIEW {ENGINE_SCHEMA}.fixed_arrays_as_lists;
                DROP TABLE {ENGINE_SCHEMA}.fixed_arrays""",
            pgduck_conn,
        )
        pgduck_conn.commit()


def test_create_without_column_list_checks_first(
    superuser_conn, pg_conn, pgduck_conn, engine_server, app_user
):
    # an existing table is skipped without asking the engine about a missing one
    run_command(
        f"""CREATE FOREIGN TABLE IF NOT EXISTS ext_engine.events ()
                SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'missing')""",
        superuser_conn,
    )
    superuser_conn.rollback()

    # but only one in the schema that the table would be created in
    run_command(
        f"""
        CREATE SCHEMA ext_engine_first;
        CREATE SCHEMA ext_engine_second;
        CREATE FOREIGN TABLE ext_engine_second.events (id int)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'events');
        SET LOCAL search_path TO ext_engine_first, ext_engine_second;
        CREATE FOREIGN TABLE IF NOT EXISTS events ()
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'events');
    """,
        superuser_conn,
    )
    columns = run_query(
        """SELECT attname FROM pg_attribute
           WHERE attrelid = 'ext_engine_first.events'::regclass AND attnum > 0
           ORDER BY attnum""",
        superuser_conn,
    )
    assert columns == [["label"], ["id"], ["amount"]]
    superuser_conn.rollback()

    error = run_command(
        f"""CREATE FOREIGN TABLE ext_engine.missing ()
                SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'missing')""",
        superuser_conn,
        raise_error=False,
    )
    assert "missing does not exist" in error
    superuser_conn.rollback()

    error = run_command(
        "CREATE FOREIGN TABLE ext_engine.no_name () SERVER ext_engine",
        superuser_conn,
        raise_error=False,
    )
    assert '"table_name" option is required' in error
    superuser_conn.rollback()

    long_name = "c" * 70
    run_command(
        f'CREATE TABLE {ENGINE_SCHEMA}.long_name ("{long_name}" int)', pgduck_conn
    )
    pgduck_conn.commit()

    try:
        error = run_command(
            f"""CREATE FOREIGN TABLE ext_engine.long_name ()
                    SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'long_name')""",
            superuser_conn,
            raise_error=False,
        )
        assert f'column name "{long_name}" is too long' in error
        superuser_conn.rollback()
    finally:
        run_command(f"DROP TABLE {ENGINE_SCHEMA}.long_name", pgduck_conn)
        pgduck_conn.commit()

    # a non-superuser gets the errors of CREATE FOREIGN TABLE, not the engine's
    secret = "OPTIONS (table_name '/tmp/secret.csv')"
    error = run_command(
        f"CREATE FOREIGN TABLE mine () SERVER ext_engine {secret}",
        pg_conn,
        raise_error=False,
    )
    assert "permission denied for foreign server ext_engine" in error
    pg_conn.rollback()

    run_command(
        f"GRANT USAGE ON FOREIGN SERVER ext_engine TO {app_user}", superuser_conn
    )
    superuser_conn.commit()

    try:
        error = run_command(
            f"CREATE FOREIGN TABLE mine () SERVER ext_engine {secret}",
            pg_conn,
            raise_error=False,
        )
        assert "table_name and schema_name are superuser-only" in error
        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            f"REVOKE USAGE ON FOREIGN SERVER ext_engine FROM {app_user}",
            superuser_conn,
        )
        superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_scan_and_filter(pg_conn, engine_server, full_pushdown):
    set_full_pushdown(full_pushdown, pg_conn)

    result = run_query(
        "SELECT id, amount, label FROM ext_engine.events WHERE id IN (3, 42) ORDER BY id",
        pg_conn,
    )
    assert result == [[3, 4.5, "event 3"], [42, 63.0, "event 42"]]

    result = run_query("SELECT count(*), sum(id) FROM ext_engine.events", pg_conn)
    assert result == [[100, 5050]]

    query = "SELECT label FROM ext_engine.events WHERE id = 7"
    plan = explain(query, pg_conn)
    scan = "Custom Scan (Query Pushdown)" if full_pushdown else "Foreign Scan"
    assert scan in plan
    assert "Server: ext_engine" in plan
    assert f"FROM {ENGINE_SCHEMA}.events" in plan
    assert '("id" = 7)' in plan
    assert run_query(query, pg_conn) == [["event 7"]]

    pg_conn.rollback()


def test_aggregates_and_joins_pushed_down_whole(pg_conn, engine_server):
    query = """
        SELECT u.name, count(*), sum(e.amount)
        FROM ext_engine.events e JOIN ext_engine.users u ON (e.id % 10 + 1 = u.id)
        WHERE e.id <= 50
        GROUP BY u.name
        ORDER BY u.name
        LIMIT 3
    """
    plan = explain(query, pg_conn)
    assert plan.count("Custom Scan (Query Pushdown)") == 1
    assert "Foreign Scan" not in plan
    assert f"FROM {ENGINE_SCHEMA}.events" in plan
    assert f"FROM {ENGINE_SCHEMA}.users" in plan
    assert "JOIN" in plan and "GROUP BY" in plan

    result = run_query(query, pg_conn)
    assert result == [["user 1", 5, 225.0], ["user 10", 5, 217.5], ["user 2", 5, 157.5]]

    # functions that pg_lake rewrites into its DuckDB functions run on the engine
    query = "SELECT initcap(label) FROM ext_engine.events WHERE id = 1"
    assert_query_pushdownable(query, pg_conn)
    assert run_query(query, pg_conn) == [["Event 1"]]

    # the FDW path pushes the join and aggregate down too
    set_full_pushdown(False, pg_conn)
    plan = explain(
        "SELECT count(*) FROM ext_engine.events e JOIN ext_engine.users u USING (id)",
        pg_conn,
    )
    assert plan.count("Foreign Scan") == 1
    assert "JOIN" in plan and "count(*)" in plan
    assert run_query(
        "SELECT count(*) FROM ext_engine.events e JOIN ext_engine.users u USING (id)",
        pg_conn,
    ) == [[10]]

    pg_conn.rollback()


def test_set_operations(pg_conn, engine_server, with_default_location):
    # tables of one engine are pushed down whole
    queries = [
        (
            "SELECT id FROM ext_engine.events WHERE id <= 2 UNION ALL "
            "SELECT id FROM ext_engine.users WHERE id <= 2 ORDER BY 1",
            [[1], [1], [2], [2]],
        ),
        (
            "SELECT id FROM ext_engine.events INTERSECT "
            "SELECT id + 95 FROM ext_engine.users ORDER BY 1",
            [[96], [97], [98], [99], [100]],
        ),
        (
            "SELECT id FROM ext_engine.users EXCEPT "
            "SELECT id FROM ext_engine.events WHERE id > 3 ORDER BY 1",
            [[1], [2], [3]],
        ),
    ]

    for query, expected in queries:
        plan = explain(query, pg_conn)
        assert plan.count("Custom Scan (Query Pushdown)") == 1, query
        assert "Foreign Scan" not in plan, query
        assert run_query(query, pg_conn) == expected, query

    # with a table of another engine, each side is scanned by its own engine
    run_command(
        """
        CREATE TABLE ext_engine_lake_ids (id int) USING iceberg;
        INSERT INTO ext_engine_lake_ids VALUES (2), (1000);
    """,
        pg_conn,
    )

    query = """
        SELECT id FROM ext_engine.users WHERE id <= 3
        UNION SELECT id FROM ext_engine_lake_ids ORDER BY 1
    """
    plan = explain(query, pg_conn)
    assert "Custom Scan (Query Pushdown)" not in plan
    assert "Foreign Scan on ext_engine.users" in plan
    assert "Table on another query engine" in plan
    assert run_query(query, pg_conn) == [[1], [2], [3], [1000]]

    pg_conn.rollback()


def test_join_with_heap_table(pg_conn, engine_server):
    run_command(
        """
        CREATE TABLE ext_engine_heap (id int, city text);
        INSERT INTO ext_engine_heap VALUES (2, 'Ankara'), (5, 'Izmir'), (500, 'nowhere');
    """,
        pg_conn,
    )

    query = """
        SELECT e.id, e.label, h.city
        FROM ext_engine.events e JOIN ext_engine_heap h USING (id)
        ORDER BY e.id
    """
    plan = explain(query, pg_conn)
    assert "Custom Scan (Query Pushdown)" not in plan
    assert "Foreign Scan on ext_engine.events" in plan
    assert "Server: ext_engine" in plan

    result = run_query(query, pg_conn)
    assert result == [[2, "event 2", "Ankara"], [5, "event 5", "Izmir"]]

    pg_conn.rollback()


def test_join_with_lake_table(pg_conn, engine_server, with_default_location):
    run_command(
        """
        CREATE TABLE ext_engine_lake (id int, city text) USING iceberg;
        INSERT INTO ext_engine_lake VALUES (3, 'Paris'), (4, 'Berlin'), (400, 'nowhere');
    """,
        pg_conn,
    )

    queries = [
        "SELECT e.id, e.label, l.city FROM ext_engine.events e JOIN ext_engine_lake l USING (id) ORDER BY 1",
        # the engines also have to match across subqueries
        "SELECT e.id, e.label, (SELECT city FROM ext_engine_lake l WHERE l.id = e.id) FROM ext_engine.events e WHERE e.id IN (3, 4) ORDER BY 1",
    ]

    for query in queries:
        # each table is scanned by its own engine
        plan = explain(query, pg_conn)
        assert "Custom Scan (Query Pushdown)" not in plan
        assert "Foreign Scan on ext_engine.events" in plan
        assert "Foreign Scan on public.ext_engine_lake" in plan
        assert "Table on another query engine" in plan

        result = run_query(query, pg_conn)
        assert result == [[3, "event 3", "Paris"], [4, "event 4", "Berlin"]]

    # the lake table alone is still pushed down to pgduck_server
    plan = explain("SELECT count(*) FROM ext_engine_lake", pg_conn)
    assert "Custom Scan (Query Pushdown)" in plan
    assert "Server:" not in plan

    pg_conn.rollback()


def test_partitions_and_inheritance(superuser_conn, pg_conn, engine_server, app_user):
    run_command(
        f"""
        -- a partitioned table with a partition on the engine
        CREATE TABLE ext_engine.parted (id int, name text) PARTITION BY RANGE (id);
        CREATE FOREIGN TABLE ext_engine.parted_remote PARTITION OF ext_engine.parted
            FOR VALUES FROM (1) TO (11)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');
        CREATE TABLE ext_engine.parted_local PARTITION OF ext_engine.parted
            FOR VALUES FROM (11) TO (MAXVALUE);
        INSERT INTO ext_engine.parted_local VALUES (11, 'local 11'), (12, 'local 12');

        -- a heap table with a child on the engine
        CREATE TABLE ext_engine.heap_parent (id int, name text);
        INSERT INTO ext_engine.heap_parent VALUES (100, 'parent');
        CREATE FOREIGN TABLE ext_engine.remote_child () INHERITS (ext_engine.heap_parent)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');

        -- a table on the engine with a heap child
        CREATE FOREIGN TABLE ext_engine.remote_parent (id int, name text)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');
        CREATE TABLE ext_engine.heap_child () INHERITS (ext_engine.remote_parent);
        INSERT INTO ext_engine.heap_child VALUES (200, 'child');

        GRANT SELECT ON ext_engine.parted, ext_engine.heap_parent,
            ext_engine.remote_parent TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)

            for table, expected in [
                ("parted", [[12, 78]]),
                ("heap_parent", [[11, 155]]),
                ("remote_parent", [[11, 255]]),
            ]:
                query = f"SELECT count(*), sum(id) FROM ext_engine.{table}"
                plan = explain(query, pg_conn)
                assert "Custom Scan (Query Pushdown)" not in plan, query
                assert "Foreign Scan on ext_engine." in plan, query
                assert run_query(query, pg_conn) == expected, query

            # partition pruning leaves only the engine
            query = "SELECT name FROM ext_engine.parted WHERE id = 3"
            plan = explain(query, pg_conn)
            assert "parted_local" not in plan
            assert run_query(query, pg_conn) == [["user 3"]]

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            """
            DROP TABLE ext_engine.parted;
            DROP TABLE ext_engine.heap_parent CASCADE;
            DROP FOREIGN TABLE ext_engine.remote_parent CASCADE;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


def test_views(superuser_conn, pg_conn, engine_server, app_user):
    run_command(
        f"""
        CREATE ROLE ext_engine_view_owner;
        GRANT USAGE ON SCHEMA ext_engine TO ext_engine_view_owner;
        GRANT SELECT ON ext_engine.events, ext_engine.users TO ext_engine_view_owner;

        CREATE VIEW ext_engine.event_users AS
            SELECT e.id, e.label, u.name
            FROM ext_engine.events e JOIN ext_engine.users u USING (id);
        ALTER VIEW ext_engine.event_users OWNER TO ext_engine_view_owner;
        GRANT SELECT ON ext_engine.event_users TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        # the tables of the view are read as its owner, so the view alone is
        # pushed down whole
        query = "SELECT count(*), min(label), max(name) FROM ext_engine.event_users"
        plan = explain(query, pg_conn)
        assert plan.count("Custom Scan (Query Pushdown)") == 1
        assert "Foreign Scan" not in plan
        assert run_query(query, pg_conn) == [[10, "event 1", "user 9"]]

        # a query engine gets a query as one user, while here one table is
        # read as the owner of the view and the other as the current user
        query = """
            SELECT v.id, u.name FROM ext_engine.event_users v
            JOIN ext_engine.users u ON (u.id = v.id + 1)
            WHERE v.id <= 2 ORDER BY 1
        """
        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)
            plan = explain(query, pg_conn)
            assert "Custom Scan (Query Pushdown)" not in plan
            if full_pushdown:
                assert "Table read as another user" in plan

            # the join in the view is still pushed down to the engine
            assert plan.count("Foreign Scan") == 2
            assert run_query(query, pg_conn) == [[1, "user 2"], [2, "user 3"]]

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            """
            DROP VIEW ext_engine.event_users;
            DROP OWNED BY ext_engine_view_owner;
            DROP ROLE ext_engine_view_owner;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_cursors(pg_conn, engine_server, full_pushdown):
    pg_conn.notices.clear()

    try:
        check_cursors(pg_conn, full_pushdown)
    finally:
        pg_conn.rollback()
        run_command("RESET pg_lake_table.enable_full_query_pushdown", pg_conn)
        pg_conn.commit()

    # every scan released its connection
    assert not any("released" in notice for notice in pg_conn.notices), pg_conn.notices


def check_cursors(pg_conn, full_pushdown):
    set_full_pushdown(full_pushdown, pg_conn)

    run_command(
        "DECLARE c CURSOR FOR SELECT id FROM ext_engine.events ORDER BY id", pg_conn
    )
    assert run_query("FETCH 3 FROM c", pg_conn) == [[1], [2], [3]]
    assert run_query("FETCH 2 FROM c", pg_conn) == [[4], [5]]
    run_command("CLOSE c", pg_conn)

    # scrollable cursors are never pushed down whole
    run_command(
        """DECLARE s SCROLL CURSOR FOR
               SELECT id FROM ext_engine.events WHERE id <= 5 ORDER BY id""",
        pg_conn,
    )
    assert run_query("FETCH LAST FROM s", pg_conn) == [[5]]
    assert run_query("FETCH BACKWARD 2 FROM s", pg_conn) == [[4], [3]]
    assert run_query("FETCH ABSOLUTE 1 FROM s", pg_conn) == [[1]]
    run_command("CLOSE s", pg_conn)
    pg_conn.commit()

    # a holdable cursor reads the whole result when the transaction commits
    run_command(
        """DECLARE h CURSOR WITH HOLD FOR
               SELECT id, name FROM ext_engine.users WHERE id <= 3 ORDER BY id""",
        pg_conn,
    )
    pg_conn.commit()
    assert run_query("FETCH ALL FROM h", pg_conn) == [
        [1, "user 1"],
        [2, "user 2"],
        [3, "user 3"],
    ]
    run_command("CLOSE h", pg_conn)
    pg_conn.commit()


def test_tables_on_different_servers(superuser_conn, pg_conn, engine_server, app_user):
    run_command(
        f"""
        CREATE SERVER ext_engine_other FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo '{engine_conninfo()}');
        CREATE USER MAPPING FOR PUBLIC SERVER ext_engine_other
            OPTIONS (password_required 'false');
        CREATE FOREIGN TABLE ext_engine.other_users (id int, name text)
            SERVER ext_engine_other OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');
        GRANT SELECT ON ext_engine.other_users TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        query = """
            SELECT e.label, u.name
            FROM ext_engine.events e JOIN ext_engine.other_users u USING (id)
            WHERE e.id <= 2 ORDER BY 1
        """

        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)
            plan = explain(query, pg_conn)
            assert "Custom Scan (Query Pushdown)" not in plan
            assert plan.count("Foreign Scan") == 2
            assert sorted(explain_servers(plan)) == ["ext_engine", "ext_engine_other"]

            result = run_query(query, pg_conn)
            assert result == [["event 1", "user 1"], ["event 2", "user 2"]]

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command("DROP SERVER ext_engine_other CASCADE", superuser_conn)
        superuser_conn.commit()


def test_columns_are_matched_by_name(superuser_conn, pg_conn, engine_server, app_user):
    # the engine has (b, extra, a), the foreign table (a, b)
    run_command(
        f"""
        CREATE FOREIGN TABLE ext_engine.swapped (a int, b int)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'swapped');
        GRANT SELECT ON ext_engine.swapped TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)
            assert run_query(
                "SELECT a, b FROM ext_engine.swapped ORDER BY a", pg_conn
            ) == [[1, 10], [2, 20], [3, 30]]
            assert run_query(
                "SELECT b FROM ext_engine.swapped WHERE a = 2", pg_conn
            ) == [[20]]
            assert run_query(
                "SELECT sum(a), sum(b) FROM ext_engine.swapped", pg_conn
            ) == [[6, 60]]
        pg_conn.rollback()

        # dropped columns and columns added later are matched by name too,
        # now (a, dropped b, extra, b) against (b, extra, a)
        run_command(
            """
            ALTER FOREIGN TABLE ext_engine.swapped DROP COLUMN b;
            ALTER FOREIGN TABLE ext_engine.swapped ADD COLUMN extra text;
            ALTER FOREIGN TABLE ext_engine.swapped ADD COLUMN b int;
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)
            assert run_query(
                "SELECT * FROM ext_engine.swapped ORDER BY a", pg_conn
            ) == [[1, "x", 10], [2, "x", 20], [3, "x", 30]]
        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command("DROP FOREIGN TABLE ext_engine.swapped", superuser_conn)
        superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_columns_are_cast_to_declared_types(
    superuser_conn, pg_conn, engine_server, app_user, full_pushdown
):
    # the engine has (label varchar, id integer, amount double)
    run_command(
        f"""
        CREATE FOREIGN TABLE ext_engine.retyped (id text, amount numeric(10,2), label text)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'events');
        CREATE FOREIGN TABLE ext_engine.unbounded (id int, amount numeric)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'events');
        GRANT SELECT ON ext_engine.retyped, ext_engine.unbounded TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        set_full_pushdown(full_pushdown, pg_conn)

        # the engine compares and sorts the integers as text
        assert run_query("SELECT max(id) FROM ext_engine.retyped", pg_conn) == [["99"]]
        assert run_query(
            "SELECT id FROM ext_engine.retyped ORDER BY id LIMIT 3", pg_conn
        ) == [["1"], ["10"], ["100"]]
        assert run_query(
            "SELECT count(*) FROM ext_engine.retyped WHERE id < '2'", pg_conn
        ) == [[12]]

        # and rounds the doubles to the declared scale
        result = run_query(
            "SELECT amount FROM ext_engine.retyped WHERE id = '3'", pg_conn
        )
        assert str(result[0][0]) == "4.50"

        plan = explain("SELECT id FROM ext_engine.retyped WHERE id = '7'", pg_conn)
        assert "CAST(id AS VARCHAR) AS id" in plan
        assert "CAST(amount AS DECIMAL(10,2)) AS amount" in plan

        # a cast to the type the engine column already has is dropped by
        # DuckDB, so the filter is applied by the scan of the engine table
        plan = explain("SELECT label FROM ext_engine.events WHERE id = 7", pg_conn)
        assert "CAST(id AS INTEGER) AS id" in plan
        assert "Filters: id=7" in plan

        # numeric without a precision has no exact DuckDB type and is not cast
        plan = explain("SELECT amount FROM ext_engine.unbounded WHERE id = 3", pg_conn)
        assert "CAST(id AS INTEGER) AS id, amount FROM" in plan
        assert run_query(
            "SELECT amount FROM ext_engine.unbounded WHERE id = 3", pg_conn
        ) == [[4.5]]

        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            "DROP FOREIGN TABLE ext_engine.retyped, ext_engine.unbounded",
            superuser_conn,
        )
        superuser_conn.commit()


def test_read_only(pg_conn, engine_server, with_default_location):
    parquet_url = f"s3://{TEST_BUCKET}/test_external_engine_table/rows.parquet"
    run_command(
        f"COPY (SELECT 1000 AS id, 1.0::float8 AS amount, 'new' AS label) TO '{parquet_url}'",
        pg_conn,
    )
    pg_conn.commit()

    statements = [
        (
            "INSERT INTO ext_engine.events VALUES (1000, 1.0, 'new')",
            "does not allow inserts",
        ),
        ("UPDATE ext_engine.events SET label = 'changed'", "does not allow updates"),
        ("DELETE FROM ext_engine.events", "does not allow deletes"),
        (f"COPY ext_engine.events FROM '{parquet_url}'", "does not allow inserts"),
        ("TRUNCATE ext_engine.events", 'cannot truncate foreign table "events"'),
    ]

    for statement, expected_error in statements:
        error = run_command(statement, pg_conn, raise_error=False)
        assert expected_error in error, statement
        pg_conn.rollback()

    with pg_conn.cursor() as cursor:
        with pytest.raises(psycopg2.Error, match="does not allow inserts"):
            cursor.copy_expert("COPY ext_engine.events FROM STDIN", io.StringIO(""))
    pg_conn.rollback()

    assert run_query("SELECT count(*) FROM ext_engine.events", pg_conn) == [[100]]
    pg_conn.rollback()


def test_insert_select_into_lake_table(pg_conn, engine_server, with_default_location):
    run_command(
        """
        CREATE TABLE ext_engine_target (id int, label text) USING iceberg;
        CREATE TABLE ext_engine_ids (id int) USING iceberg;
        INSERT INTO ext_engine_ids VALUES (1), (2), (3), (4), (5);
    """,
        pg_conn,
    )

    # pgduck_server, which writes the lake table, cannot read the engine's
    # table, so these read from the engine through the FDW, wherever the
    # engine table is in the statement
    queries = [
        "INSERT INTO ext_engine_target SELECT id, label FROM ext_engine.events WHERE id <= 5",
        """WITH src AS (SELECT id, label FROM ext_engine.events WHERE id <= 5)
           INSERT INTO ext_engine_target SELECT * FROM src""",
        """INSERT INTO ext_engine_target
           WITH src AS (SELECT id, label FROM ext_engine.events WHERE id <= 5)
           SELECT * FROM src""",
        """INSERT INTO ext_engine_target
           SELECT id, 'event ' || id FROM ext_engine_ids
           WHERE id IN (SELECT id FROM ext_engine.events)""",
    ]

    for count, query in enumerate(queries, start=1):
        plan = explain(query, pg_conn)
        assert "Custom Scan (Query Pushdown)" not in plan, query
        assert "Insert on public.ext_engine_target" in plan, query
        assert "Foreign Scan on ext_engine.events" in plan, query

        run_command(query, pg_conn)
        assert run_query(
            "SELECT count(*), min(label), max(id) FROM ext_engine_target", pg_conn
        ) == [[5 * count, "event 1", 5]], query

    # INSERT..SELECT from a lake table is still pushed down
    plan = explain(
        "INSERT INTO ext_engine_target SELECT * FROM ext_engine_target", pg_conn
    )
    assert "Custom Scan (Query Pushdown)" in plan

    pg_conn.rollback()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_prepared_generic_plan(pg_conn, engine_server, full_pushdown):
    run_command(
        f"""
        SET pg_lake_table.enable_full_query_pushdown TO {full_pushdown};
        SET plan_cache_mode TO force_generic_plan;
        PREPARE ext_label(int) AS SELECT label FROM ext_engine.events WHERE id = $1;
        PREPARE ext_count(int, text) AS
            SELECT count(*) FROM ext_engine.events WHERE id <= $1 AND label <> $2;
    """,
        pg_conn,
    )

    # more executions than it takes to cache a plan
    for i in range(1, 8):
        assert run_query(f"EXECUTE ext_label({i * 3})", pg_conn) == [[f"event {i * 3}"]]
        assert run_query(f"EXECUTE ext_count({i * 10}, 'event 1')", pg_conn) == [
            [i * 10 - 1]
        ]

    plan = explain("EXECUTE ext_label(5)", pg_conn)
    assert "$1" in plan
    assert "Server: ext_engine" in plan

    run_command("DEALLOCATE ext_label; DEALLOCATE ext_count", pg_conn)
    pg_conn.rollback()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_uses_session_timezone(
    superuser_conn, pg_conn, pgduck_conn, engine_server, app_user, full_pushdown
):
    run_command(
        f"""
        CREATE TABLE {ENGINE_SCHEMA}.moments (ts timestamptz);
        INSERT INTO {ENGINE_SCHEMA}.moments
            VALUES ('2024-01-01 20:00:00+00'), ('2024-01-02 01:00:00+00');
    """,
        pgduck_conn,
    )
    pgduck_conn.commit()

    run_command(
        f"""
        CREATE FOREIGN TABLE ext_engine.moments (ts timestamptz)
            SERVER ext_engine OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'moments');
        GRANT SELECT ON ext_engine.moments TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        set_full_pushdown(full_pushdown, pg_conn)
        run_command("SET TimeZone TO 'Asia/Tokyo'", pg_conn)

        # both are on January 2 in Tokyo, but not in UTC
        query = "SELECT date_trunc('day', ts) FROM ext_engine.moments ORDER BY ts"
        plan = explain(query, pg_conn)
        assert "date_trunc" in plan

        expected = run_query(
            """SELECT date_trunc('day', ts) FROM (VALUES
                   ('2024-01-01 20:00:00+00'::timestamptz),
                   ('2024-01-02 01:00:00+00'::timestamptz)) v(ts) ORDER BY ts""",
            pg_conn,
        )
        assert run_query(query, pg_conn) == expected
        assert len({row[0] for row in expected}) == 1
        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command("DROP FOREIGN TABLE ext_engine.moments", superuser_conn)
        superuser_conn.commit()
        run_command(f"DROP TABLE {ENGINE_SCHEMA}.moments", pgduck_conn)
        pgduck_conn.commit()


def run_query_in_thread(query, conn):
    """Start running a query in a thread, and return the thread and its errors."""
    errors = []

    def run():
        try:
            run_query(query, conn)
        except psycopg2.Error as error:
            errors.append(error)

    thread = threading.Thread(target=run)
    thread.start()
    return thread, errors


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_cancellation(superuser_conn, pg_conn, engine_server, full_pushdown):
    set_full_pushdown(full_pushdown, pg_conn)
    pg_conn.notices.clear()

    backend_pid = pg_conn.get_backend_pid()
    thread, errors = run_query_in_thread("SELECT sum(x) FROM ext_engine.slow", pg_conn)

    try:
        # cancelling before the query started would leave it running
        wait_for(
            lambda: current_count(
                f"""SELECT count(*) FROM pg_stat_activity
                    WHERE pid = {backend_pid} AND state = 'active'
                      AND wait_event_type = 'Extension'""",
                superuser_conn,
            )
            == 1,
            "the query to wait for the engine",
        )
        # connecting takes milliseconds, after which it waits for the query
        time.sleep(0.5)

        cancelled_at = time.monotonic()
        pg_conn.cancel()
        thread.join(timeout=30)
    finally:
        # keep the engine from running the query for minutes
        while thread.is_alive():
            pg_conn.cancel()
            thread.join(timeout=5)

    assert len(errors) == 1
    assert isinstance(errors[0], psycopg2.errors.QueryCanceled)

    # the engine stopped the query when it got the cancel request, instead of
    # us giving up on it after the cleanup timeout
    assert time.monotonic() - cancelled_at < 15
    assert not any("cancel request" in notice for notice in pg_conn.notices)
    pg_conn.rollback()

    # the session can query the engine again
    start = time.time()
    assert run_query("SELECT count(*) FROM ext_engine.events", pg_conn) == [[100]]
    assert time.time() - start < 10
    pg_conn.rollback()


def run_in_background_worker(command, conn, raise_error=True):
    return run_command(
        f"SELECT * FROM extension_base.run_attached($${command}$$)",
        conn,
        raise_error=raise_error,
    )


def test_background_worker_query_timeout(superuser_conn, engine_server):
    settings = "SET pg_lake_engine.background_worker_query_timeout TO '1s';"

    # the engine sends nothing until it has read all rows, which takes minutes
    start = time.monotonic()
    error = run_in_background_worker(
        settings + "SELECT sum(x) FROM ext_engine.slow",
        superuser_conn,
        raise_error=False,
    )
    superuser_conn.rollback()
    assert "the query engine sent nothing for 1000 ms" in error

    # the engine took the cancel request
    assert time.monotonic() - start < 15

    # a query that keeps receiving rows can take longer than the timeout
    start = time.monotonic()
    run_in_background_worker(
        settings + "SELECT x, pg_sleep(0.3) FROM ext_engine.slow LIMIT 5",
        superuser_conn,
    )
    superuser_conn.rollback()
    assert time.monotonic() - start > 1


def test_background_worker_query_timeout_in_a_session(pg_conn, engine_server):
    run_command(
        """
        SET pg_lake_engine.background_worker_query_timeout TO '100ms';
        SET statement_timeout TO '1s';
    """,
        pg_conn,
    )

    # only the statement_timeout applies
    error = run_command(
        "SELECT sum(x) FROM ext_engine.slow", pg_conn, raise_error=False
    )
    pg_conn.rollback()
    assert "canceling statement due to statement timeout" in error


def test_background_worker_query_timeout_with_a_frozen_engine(
    superuser_conn, engine_server
):
    # an engine that accepts connections and queries, but answers neither
    # queries nor cancel requests
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    port = listener.getsockname()[1]
    clients = []

    def serve():
        while True:
            try:
                client, _ = listener.accept()
                clients.append(client)
                length = int.from_bytes(recv_exactly(client, 4), "big")
                startup = recv_exactly(client, length - 4)

                if startup[:4] != (80877102).to_bytes(4, "big"):
                    client.sendall(
                        b"R\0\0\0\x08\0\0\0\0"  # AuthenticationOk
                        b"K\0\0\0\x0c\0\0\0\x01\0\0\0\x01"  # BackendKeyData
                        b"Z\0\0\0\x05I"  # ReadyForQuery
                    )
            except OSError:
                return

    threading.Thread(target=serve, daemon=True).start()

    try:
        run_command(
            f"""
            CREATE SERVER ext_engine_frozen FOREIGN DATA WRAPPER pg_lake_remote
                OPTIONS (conninfo 'host=127.0.0.1 port={port} sslmode=disable gssencmode=disable');
            CREATE FOREIGN TABLE ext_engine.frozen (id int)
                SERVER ext_engine_frozen OPTIONS (table_name 'frozen');
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        # a worker that hangs anyway fails the test instead of blocking it
        run_command("SET statement_timeout TO '90s'", superuser_conn)

        # from PostgreSQL 17, the one cancel request gives up after 30 seconds
        start = time.monotonic()
        error = run_in_background_worker(
            """
            SET pg_lake_engine.background_worker_query_timeout TO '1s';
            SELECT * FROM ext_engine.frozen
            """,
            superuser_conn,
            raise_error=False,
        )
        assert "the query engine sent nothing for 1000 ms" in error
        assert time.monotonic() - start < 50
    finally:
        superuser_conn.rollback()
        listener.close()
        for client in clients:
            client.close()
        run_command("RESET statement_timeout", superuser_conn)
        run_command("DROP SERVER ext_engine_frozen CASCADE", superuser_conn)
        superuser_conn.commit()


def test_connecting_can_be_interrupted(
    superuser_conn, pg_conn, engine_server, app_user
):
    # a server that accepts the connection but never answers, like a host
    # whose network drops the packets
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    port = listener.getsockname()[1]

    try:
        # without an interruptible connection, connect_timeout would end it
        run_command(
            f"""
            CREATE SERVER ext_engine_hang FOREIGN DATA WRAPPER pg_lake_remote
                OPTIONS (conninfo 'host=127.0.0.1 port={port} connect_timeout=30');
            CREATE USER MAPPING FOR PUBLIC SERVER ext_engine_hang
                OPTIONS (password_required 'false');
            CREATE FOREIGN TABLE ext_engine.hang (id int)
                SERVER ext_engine_hang OPTIONS (table_name 'hang');
            GRANT SELECT ON ext_engine.hang TO {app_user};
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)
            run_command("SET statement_timeout TO '1s'", pg_conn)

            start = time.monotonic()
            error = run_command(
                "SELECT * FROM ext_engine.hang", pg_conn, raise_error=False
            )
            assert "canceling statement due to statement timeout" in error
            assert time.monotonic() - start < 15
            pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        listener.close()
        run_command("DROP SERVER ext_engine_hang CASCADE", superuser_conn)
        superuser_conn.commit()


def recv_exactly(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise OSError("connection closed")
        data += chunk
    return data


def test_abort_with_an_engine_that_ignores_cancel_requests(
    superuser_conn, pg_conn, engine_server, app_user
):
    if int(run_query("SHOW server_version_num", superuser_conn)[0][0]) < 170000:
        pytest.skip("cancel requests only wait with a timeout from PostgreSQL 17")

    # a proxy in front of the engine that passes connections through, but
    # accepts cancel requests and never answers them
    engine_socket = (
        f"{server_params.PGDUCK_UNIX_DOMAIN_PATH}/.s.PGSQL.{server_params.PGDUCK_PORT}"
    )
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    port = listener.getsockname()[1]
    ignored_cancel_requests = []

    def forward(source, target):
        try:
            while data := source.recv(65536):
                target.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (source, target):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def serve():
        while True:
            try:
                client, _ = listener.accept()
                startup = recv_exactly(client, 8)
            except OSError:
                return

            if startup[4:8] == (80877102).to_bytes(4, "big"):
                ignored_cancel_requests.append(client)
                continue

            engine = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            engine.connect(engine_socket)
            engine.sendall(startup)
            for source, target in [(client, engine), (engine, client)]:
                threading.Thread(
                    target=forward, args=(source, target), daemon=True
                ).start()

    threading.Thread(target=serve, daemon=True).start()

    try:
        run_command(
            f"""
            CREATE SERVER ext_engine_proxy FOREIGN DATA WRAPPER pg_lake_remote
                OPTIONS (conninfo 'host=127.0.0.1 port={port} sslmode=disable');
            CREATE USER MAPPING FOR PUBLIC SERVER ext_engine_proxy
                OPTIONS (password_required 'false');
            CREATE FOREIGN TABLE ext_engine.slow_proxy (x bigint)
                SERVER ext_engine_proxy OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'slow');
            GRANT SELECT ON ext_engine.slow_proxy TO {app_user};
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        # the engine still runs the query when the transaction aborts
        run_command(
            "DECLARE slow CURSOR FOR SELECT x FROM ext_engine.slow_proxy", pg_conn
        )
        assert run_query("FETCH 1 FROM slow", pg_conn) == [[0]]
        pg_conn.notices.clear()

        start = time.monotonic()
        thread = threading.Thread(target=pg_conn.rollback, daemon=True)
        thread.start()
        thread.join(timeout=120)

        # the cancel request gives up after the cleanup timeout
        assert not thread.is_alive(), "ROLLBACK waits for the cancel request"
        assert time.monotonic() - start < 90
        assert len(ignored_cancel_requests) == 1
        assert any("could not send cancel request" in n for n in pg_conn.notices)

        # the session can query the engine again
        assert run_query("SELECT count(*) FROM ext_engine.events", pg_conn) == [[100]]
        pg_conn.rollback()
    finally:
        listener.close()
        for sock in ignored_cancel_requests:
            sock.close()
        rollback(superuser_conn)
        run_command("DROP SERVER ext_engine_proxy CASCADE", superuser_conn)
        superuser_conn.commit()


def test_explain(pg_conn, engine_server):
    query = "SELECT id, label FROM ext_engine.events WHERE amount > 140"

    plan = explain(query, pg_conn)
    assert "Engine: DuckDB" in plan
    assert "Server: ext_engine" in plan
    assert (
        "FROM (SELECT CAST(id AS INTEGER) AS id, CAST(amount AS DOUBLE) AS amount, "
        f"CAST(label AS VARCHAR) AS label FROM {ENGINE_SCHEMA}.events)" in plan
    ), plan
    # there are no files that pg_lake knows of
    assert "Data Files Scanned" not in plan

    # the engine explains its part of the query
    assert "SEQ_SCAN" in plan
    assert "Filters: amount>140.0" in plan

    result = run_query(f"EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) {query}", pg_conn)
    assert find_key_in_json(result[0][0], "Server") == "ext_engine"
    assert ENGINE_SCHEMA in fetch_remote_sql(result)

    pg_conn.rollback()


def test_user_mapping(superuser_conn, pg_conn, engine_server, app_user):
    run_command(
        f"""
        CREATE SERVER ext_engine_auth FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo '{engine_conninfo()}');
        GRANT USAGE ON FOREIGN SERVER ext_engine_auth TO {app_user};
        CREATE FOREIGN TABLE ext_engine.auth_users (id int, name text)
            SERVER ext_engine_auth OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');
        GRANT SELECT ON ext_engine.auth_users TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    query = "SELECT count(*) FROM ext_engine.auth_users"

    try:
        # a superuser needs no user mapping
        assert run_query(query, superuser_conn) == [[10]]
        superuser_conn.commit()

        # a non-superuser needs a password
        error = run_command(query, pg_conn, raise_error=False)
        assert "password is required" in error
        assert "Non-superusers must provide a password in the user mapping" in error
        pg_conn.rollback()

        # which the engine has to ask for
        run_command(
            f"""CREATE USER MAPPING FOR {app_user} SERVER ext_engine_auth
                    OPTIONS (user 'remote_user', password 'secret')""",
            superuser_conn,
        )
        superuser_conn.commit()

        error = run_command(query, pg_conn, raise_error=False)
        assert "password is required" in error
        assert "does not request a password" in error
        pg_conn.rollback()

        # only a superuser can lift that requirement
        error = run_command(
            f"""ALTER USER MAPPING FOR {app_user} SERVER ext_engine_auth
                    OPTIONS (ADD password_required 'false')""",
            pg_conn,
            raise_error=False,
        )
        assert "password_required=false is superuser-only" in error
        pg_conn.rollback()

        run_command(
            f"""ALTER USER MAPPING FOR {app_user} SERVER ext_engine_auth
                    OPTIONS (ADD password_required 'false')""",
            superuser_conn,
        )
        superuser_conn.commit()

        assert run_query(query, pg_conn) == [[10]]
        pg_conn.rollback()

        # credentials with quotes and backslashes still form a valid
        # conninfo, also when the server conninfo is a URI (the engine does
        # not check them, test_engine_credentials does)
        run_command(
            f"""
            ALTER SERVER ext_engine_auth OPTIONS (SET conninfo
                'postgresql:///?host={server_params.PGDUCK_UNIX_DOMAIN_PATH}&port={server_params.PGDUCK_PORT}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER ext_engine_auth
                OPTIONS (user 'o''brien', password 'back\\slash ''quoted''');
        """,
            superuser_conn,
        )
        superuser_conn.commit()

        assert run_query(query, superuser_conn) == [[10]]
        assert run_query(query, pg_conn) == [[10]]
        superuser_conn.commit()
        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command("DROP SERVER ext_engine_auth CASCADE", superuser_conn)
        superuser_conn.commit()


def test_drop_server_and_table(superuser_conn, pgduck_conn, engine_server):
    run_command(
        f"""
        CREATE TABLE {ENGINE_SCHEMA}.dropme (id integer);
        INSERT INTO {ENGINE_SCHEMA}.dropme VALUES (1), (2);
    """,
        pgduck_conn,
    )
    pgduck_conn.commit()

    run_command(
        f"""
        CREATE SERVER ext_engine_drop FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo '{engine_conninfo()}');
        CREATE USER MAPPING FOR PUBLIC SERVER ext_engine_drop;
        CREATE FOREIGN TABLE ext_engine.dropme_1 (id int)
            SERVER ext_engine_drop OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'dropme');
        CREATE FOREIGN TABLE ext_engine.dropme_2 (id int)
            SERVER ext_engine_drop OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'dropme');
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    assert run_query("SELECT sum(id) FROM ext_engine.dropme_1", superuser_conn) == [[3]]

    # dropping a foreign table leaves the remote table alone
    run_command("DROP FOREIGN TABLE ext_engine.dropme_1", superuser_conn)
    superuser_conn.commit()
    assert run_query(f"SELECT count(*) FROM {ENGINE_SCHEMA}.dropme", pgduck_conn) == [
        [2]
    ]
    pgduck_conn.commit()

    # the server has a dependent table
    error = run_command(
        "DROP SERVER ext_engine_drop", superuser_conn, raise_error=False
    )
    assert (
        "cannot drop server ext_engine_drop because other objects depend on it" in error
    )
    superuser_conn.rollback()

    # a server that cannot be reached reports why
    run_command(
        "ALTER SERVER ext_engine_drop OPTIONS (SET conninfo 'host=/nonexistent port=1')",
        superuser_conn,
    )
    error = run_command(
        "SELECT * FROM ext_engine.dropme_2", superuser_conn, raise_error=False
    )
    assert 'could not connect to server "ext_engine_drop"' in error
    superuser_conn.rollback()

    # a dropped remote table is reported by the engine, for the server
    run_command(f"DROP TABLE {ENGINE_SCHEMA}.dropme", pgduck_conn)
    pgduck_conn.commit()

    error = run_command(
        "SELECT * FROM ext_engine.dropme_2", superuser_conn, raise_error=False
    )
    assert "dropme does not exist" in error
    assert 'remote query on server "ext_engine_drop"' in error
    superuser_conn.rollback()

    run_command("DROP SERVER ext_engine_drop CASCADE", superuser_conn)
    superuser_conn.commit()

    result = run_query(
        """SELECT count(*) FROM pg_class
           WHERE relname = 'dropme_2' AND relnamespace = 'ext_engine'::regnamespace""",
        superuser_conn,
    )
    assert result == [[0]]
    superuser_conn.commit()


def test_pg_dump_and_restore(installcheck, superuser_conn, engine_server, app_user):
    if installcheck:
        pytest.skip("Requires an isolated test cluster")

    run_command(
        f"""
        CREATE SERVER ext_engine_dump FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo '{engine_conninfo()}');
        CREATE USER MAPPING FOR PUBLIC SERVER ext_engine_dump
            OPTIONS (password_required 'false');
        CREATE USER MAPPING FOR {app_user} SERVER ext_engine_dump
            OPTIONS (user 'o''brien', password 'back\\slash ''quoted''');
        CREATE FOREIGN TABLE ext_engine.dumped (id int, name text)
            SERVER ext_engine_dump OPTIONS (schema_name '{ENGINE_SCHEMA}', table_name 'users');
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        dump = subprocess.check_output(
            ["pg_dump", "--dbname", superuser_conn.dsn, "--schema-only"], text=True
        )
        statements = [
            statement
            for pattern in [
                r"CREATE SERVER ext_engine_dump .*?;\n",
                r"CREATE USER MAPPING FOR \S+ SERVER ext_engine_dump .*?;\n",
                r"CREATE FOREIGN TABLE ext_engine\.dumped .*?;\n",
            ]
            for statement in re.findall(pattern, dump, re.DOTALL)
        ]
        assert len(statements) == 4, dump

        run_command("DROP SERVER ext_engine_dump CASCADE", superuser_conn)
        superuser_conn.commit()

        for statement in statements:
            run_command(statement, superuser_conn)
        superuser_conn.commit()

        assert run_query(
            "SELECT count(*), max(name) FROM ext_engine.dumped", superuser_conn
        ) == [[10, "user 9"]]
        options = run_query(
            f"""SELECT umoptions FROM pg_user_mapping m JOIN pg_roles r ON (r.oid = m.umuser)
                WHERE rolname = '{app_user}'""",
            superuser_conn,
        )[0][0]
        assert sorted(options) == ["password=back\\slash 'quoted'", "user=o'brien"]
        superuser_conn.commit()
    finally:
        rollback(superuser_conn)
        run_command("DROP SERVER IF EXISTS ext_engine_dump CASCADE", superuser_conn)
        superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_credentials(
    superuser_conn, pg_conn, pg_engine, app_user, full_pushdown
):
    set_full_pushdown(full_pushdown, pg_conn)

    # the engine checked the user and password of the user mapping
    assert run_query("SELECT name FROM ext_engine.whoami", pg_conn) == [
        [PG_ENGINE_READER]
    ]
    pg_conn.rollback()

    run_command(
        f"""ALTER USER MAPPING FOR {app_user} SERVER ext_engine_pg
                OPTIONS (SET password 'wrong')""",
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        error = run_command(
            "SELECT name FROM ext_engine.whoami", pg_conn, raise_error=False
        )
        assert 'could not connect to server "ext_engine_pg"' in error
        assert f'password authentication failed for user "{PG_ENGINE_READER}"' in error
        pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            f"""ALTER USER MAPPING FOR {app_user} SERVER ext_engine_pg
                    OPTIONS (SET password {quote_literal(PG_ENGINE_PASSWORD)})""",
            superuser_conn,
        )
        superuser_conn.commit()


def test_view_uses_owner_user_mapping(superuser_conn, pg_conn, pg_engine, app_user):
    password = quote_literal(PG_ENGINE_PASSWORD)
    run_command(
        f"""
        CREATE ROLE ext_engine_pg_view_owner;
        GRANT USAGE ON SCHEMA ext_engine TO ext_engine_pg_view_owner;
        GRANT SELECT ON ext_engine.whoami TO ext_engine_pg_view_owner;
        CREATE USER MAPPING FOR ext_engine_pg_view_owner SERVER ext_engine_pg
            OPTIONS (user '{PG_ENGINE_OWNER}', password {password});

        CREATE VIEW ext_engine.whoami_owner AS SELECT name FROM ext_engine.whoami;
        ALTER VIEW ext_engine.whoami_owner OWNER TO ext_engine_pg_view_owner;
        CREATE VIEW ext_engine.whoami_invoker WITH (security_invoker)
            AS SELECT name FROM ext_engine.whoami;
        GRANT SELECT ON ext_engine.whoami_owner, ext_engine.whoami_invoker TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        for full_pushdown in [True, False]:
            set_full_pushdown(full_pushdown, pg_conn)
            set_full_pushdown(full_pushdown, superuser_conn)

            # like other tables, the engine's tables in a view are read as
            # the owner of the view, with the owner's user mapping
            for query, expected in [
                ("SELECT name FROM ext_engine.whoami", [[PG_ENGINE_READER]]),
                ("SELECT name FROM ext_engine.whoami_owner", [[PG_ENGINE_OWNER]]),
                ("SELECT name FROM ext_engine.whoami_invoker", [[PG_ENGINE_READER]]),
                (
                    """SELECT o.name, r.name FROM ext_engine.whoami_owner o,
                              ext_engine.whoami r""",
                    [[PG_ENGINE_OWNER, PG_ENGINE_READER]],
                ),
            ]:
                assert run_query(query, pg_conn) == expected, query
                pg_conn.rollback()

            # also for a superuser, who could connect without a password
            assert run_query(
                "SELECT name FROM ext_engine.whoami_owner", superuser_conn
            ) == [[PG_ENGINE_OWNER]]
            superuser_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            """
            DROP VIEW ext_engine.whoami_owner, ext_engine.whoami_invoker;
            DROP OWNED BY ext_engine_pg_view_owner;
            DROP ROLE ext_engine_pg_view_owner;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


def test_engine_errors_name_the_server(pg_conn, pg_engine):
    # PostgreSQL lacks the DuckDB functions that pg_lake pushes down
    error = run_command(
        "SELECT initcap(name) FROM ext_engine.whoami", pg_conn, raise_error=False
    )
    assert "function initcap_pg(" in error and "does not exist" in error
    assert 'remote query on server "ext_engine_pg"' in error
    pg_conn.rollback()

    # and returns another query plan than DuckDB
    for full_pushdown in [True, False]:
        set_full_pushdown(full_pushdown, pg_conn)
        error = run_command(
            "EXPLAIN SELECT name FROM ext_engine.whoami", pg_conn, raise_error=False
        )
        assert 'server "ext_engine_pg" did not return a DuckDB query plan' in error
        pg_conn.rollback()


def test_engine_gets_session_timezone(superuser_conn, pg_conn, pg_engine, app_user):
    run_command(
        f"""
        CREATE VIEW {PG_ENGINE_SCHEMA}.zone AS
            SELECT current_setting('TimeZone') AS name;
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.zone TO {PG_ENGINE_READER};
        CREATE FOREIGN TABLE ext_engine.zone (name text)
            SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'zone');
        GRANT SELECT ON ext_engine.zone TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    try:
        for zone in ["America/New_York", "Etc/GMT-3", "UTC"]:
            run_command(f"SET TimeZone TO '{zone}'", pg_conn)
            assert run_query("SELECT name FROM ext_engine.zone", pg_conn) == [[zone]]
            pg_conn.rollback()
    finally:
        rollback(pg_conn, superuser_conn)
        run_command(
            f"""
            DROP FOREIGN TABLE ext_engine.zone;
            DROP VIEW {PG_ENGINE_SCHEMA}.zone;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


def test_engine_timezone_for_remote_users_with_other_defaults(
    superuser_conn, pg_engine, app_user
):
    # the remote users default to different zones, and the view, which belongs
    # to another user, is read as the remote owner
    password = quote_literal(PG_ENGINE_PASSWORD)
    run_command(
        f"""
        ALTER ROLE {PG_ENGINE_READER} SET TimeZone = 'America/Los_Angeles';
        ALTER ROLE {PG_ENGINE_OWNER} SET TimeZone = 'UTC';
        CREATE VIEW {PG_ENGINE_SCHEMA}.zone AS
            SELECT current_setting('TimeZone') AS name;
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.zone TO {PG_ENGINE_READER}, {PG_ENGINE_OWNER};
        CREATE FOREIGN TABLE ext_engine.zone (name text)
            SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'zone');

        CREATE ROLE ext_engine_pg_zone_owner;
        GRANT USAGE ON SCHEMA ext_engine TO ext_engine_pg_zone_owner;
        GRANT SELECT ON ext_engine.zone TO ext_engine_pg_zone_owner, {app_user};
        CREATE USER MAPPING FOR ext_engine_pg_zone_owner SERVER ext_engine_pg
            OPTIONS (user '{PG_ENGINE_OWNER}', password {password});
        CREATE VIEW ext_engine.zone_owner AS SELECT name FROM ext_engine.zone;
        ALTER VIEW ext_engine.zone_owner OWNER TO ext_engine_pg_zone_owner;
        GRANT SELECT ON ext_engine.zone_owner TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    # a new backend, which has learned nothing of the engine yet
    conn = open_pg_conn(app_user)

    try:
        run_command("SET TimeZone TO 'America/Los_Angeles'", conn)

        # the session's zone is the reader's default
        result = run_query("SELECT name FROM ext_engine.zone", conn)
        assert result == [["America/Los_Angeles"]]

        # but not the owner's, who still gets the session's zone
        result = run_query("SELECT name FROM ext_engine.zone_owner", conn)
        assert result == [["America/Los_Angeles"]]
        conn.rollback()
    finally:
        conn.close()
        rollback(superuser_conn)
        run_command(
            f"""
            DROP VIEW ext_engine.zone_owner;
            DROP FOREIGN TABLE ext_engine.zone;
            DROP VIEW {PG_ENGINE_SCHEMA}.zone;
            DROP OWNED BY ext_engine_pg_zone_owner;
            DROP ROLE ext_engine_pg_zone_owner;
            ALTER ROLE {PG_ENGINE_READER} RESET TimeZone;
            ALTER ROLE {PG_ENGINE_OWNER} RESET TimeZone;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_gets_timezone_when_connecting(
    superuser_conn, pg_conn, pg_engine, app_user, full_pushdown
):
    # the source of a zone from the options of a connection is "client", and
    # "session" after a SET; the options of the server's conninfo still apply
    password = quote_literal(PG_ENGINE_PASSWORD)
    run_command(
        f"""
        CREATE VIEW {PG_ENGINE_SCHEMA}.zone_source AS
            SELECT setting AS zone, source, current_setting('work_mem') AS work_mem
            FROM pg_settings WHERE name = 'TimeZone';
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.zone_source TO {PG_ENGINE_READER};

        CREATE SERVER ext_engine_pg_options FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo 'host=127.0.0.1 port={server_params.PG_PORT} dbname={server_params.PG_DATABASE} options=''-c work_mem=12MB''');
        CREATE USER MAPPING FOR {app_user} SERVER ext_engine_pg_options
            OPTIONS (user '{PG_ENGINE_READER}', password {password});

        CREATE FOREIGN TABLE ext_engine.zone_source (zone text, source text, work_mem text)
            SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'zone_source');
        CREATE FOREIGN TABLE ext_engine.zone_source_options (zone text, source text, work_mem text)
            SERVER ext_engine_pg_options OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'zone_source');
        GRANT SELECT ON ext_engine.zone_source, ext_engine.zone_source_options TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    # a new backend, which has not set a zone on these engines yet
    conn = open_pg_conn(app_user)

    try:
        set_full_pushdown(full_pushdown, conn)
        run_command("SET TimeZone TO 'America/New_York'", conn)

        # the first connection sets the zone, and new ones ask for it
        for source in ["session", "client"]:
            result = run_query("SELECT zone, source FROM ext_engine.zone_source", conn)
            assert result == [["America/New_York", source]]

            result = run_query(
                "SELECT zone, source, work_mem FROM ext_engine.zone_source_options",
                conn,
            )
            assert result == [["America/New_York", source, "12MB"]]

            run_command("SELECT pg_lake_remote_disconnect_all()", conn)

        conn.rollback()
    finally:
        conn.close()
        rollback(pg_conn, superuser_conn)
        run_command(
            f"""
            DROP SERVER ext_engine_pg_options CASCADE;
            DROP FOREIGN TABLE ext_engine.zone_source;
            DROP VIEW {PG_ENGINE_SCHEMA}.zone_source;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


def test_engine_without_the_session_zone(superuser_conn, pg_engine, app_user):
    # a proxy in front of the engine renames the session's zone, as if the
    # engine's tzdata lacked it
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    port = listener.getsockname()[1]

    def forward(source, target, rename):
        try:
            while data := source.recv(65536):
                if rename:
                    data = data.replace(b"Asia/Tokyo", b"Asia/Xxxxx")
                target.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (source, target):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def serve():
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return

            engine = socket.create_connection(("127.0.0.1", server_params.PG_PORT))
            for source, target, rename in [
                (client, engine, True),
                (engine, client, False),
            ]:
                threading.Thread(
                    target=forward, args=(source, target, rename), daemon=True
                ).start()

    threading.Thread(target=serve, daemon=True).start()

    password = quote_literal(PG_ENGINE_PASSWORD)
    run_command(
        f"""
        CREATE VIEW {PG_ENGINE_SCHEMA}.zone_source AS
            SELECT setting AS zone, source FROM pg_settings WHERE name = 'TimeZone';
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.zone_source TO {PG_ENGINE_READER};

        CREATE SERVER ext_engine_pg_proxy FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo 'host=127.0.0.1 port={port} dbname={server_params.PG_DATABASE} sslmode=disable');
        CREATE USER MAPPING FOR {app_user} SERVER ext_engine_pg_proxy
            OPTIONS (user '{PG_ENGINE_READER}', password {password});
        CREATE FOREIGN TABLE ext_engine.zone_source_proxy (zone text, source text)
            SERVER ext_engine_pg_proxy OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'zone_source');
        GRANT SELECT ON ext_engine.zone_source_proxy TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    conn = open_pg_conn(app_user)

    try:
        run_command("SET TimeZone TO 'Asia/Tokyo'", conn)

        # the engine rejects the zone, so the query falls back to UTC with a
        # warning, and new connections ask for UTC
        for source in ["session", "client"]:
            result = run_query(
                "SELECT zone, source FROM ext_engine.zone_source_proxy", conn
            )
            assert result == [["UTC", source]]

            run_command("SELECT pg_lake_remote_disconnect_all()", conn)

        warnings = [n for n in conn.notices if 'TimeZone "Asia/Tokyo", using UTC' in n]
        assert len(warnings) == 1
        conn.rollback()
    finally:
        conn.close()
        listener.close()
        rollback(superuser_conn)
        run_command(
            f"""
            DROP SERVER ext_engine_pg_proxy CASCADE;
            DROP VIEW {PG_ENGINE_SCHEMA}.zone_source;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


@pytest.fixture
def engine_backend(superuser_conn, pg_engine, app_user):
    """A table of the PostgreSQL engine with the backend that serves a query."""
    run_command(
        f"""
        CREATE VIEW {PG_ENGINE_SCHEMA}.backend AS
            SELECT pg_backend_pid() AS pid, current_setting('TimeZone') AS zone;
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.backend TO {PG_ENGINE_READER};
        CREATE FOREIGN TABLE ext_engine.backend (pid int, zone text)
            SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'backend');
        GRANT SELECT ON ext_engine.backend TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    yield

    rollback(superuser_conn)
    run_command(
        f"""
        DROP FOREIGN TABLE ext_engine.backend;
        DROP VIEW {PG_ENGINE_SCHEMA}.backend;
    """,
        superuser_conn,
    )
    superuser_conn.commit()


def engine_backend_of(conn):
    return run_query("SELECT pid, zone FROM ext_engine.backend", conn)[0]


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_connections_are_reused(engine_backend, app_user, full_pushdown):
    # a new backend, which keeps no connections yet
    conn = open_pg_conn(app_user)

    try:
        set_full_pushdown(full_pushdown, conn)
        run_command("SET TimeZone TO 'Asia/Tokyo'", conn)
        pid, zone = engine_backend_of(conn)
        assert zone == "Asia/Tokyo"

        # within and across transactions, and in another zone
        assert engine_backend_of(conn) == [pid, "Asia/Tokyo"]
        conn.commit()
        assert engine_backend_of(conn) == [pid, "Asia/Tokyo"]
        run_command("SET TimeZone TO 'America/New_York'", conn)
        assert engine_backend_of(conn) == [pid, "America/New_York"]
        run_command("SET TimeZone TO 'Asia/Tokyo'", conn)
        assert engine_backend_of(conn) == [pid, "Asia/Tokyo"]

        connections = run_query("SELECT * FROM pg_lake_remote_get_connections()", conn)
        assert connections == [["ext_engine_pg", app_user, True, False]]

        # two scans that run at the same time use two connections, and one of
        # them is kept
        if not full_pushdown:
            pids = list(
                run_query(
                    """SELECT a.pid, b.pid FROM ext_engine.backend a,
                           (SELECT pid FROM ext_engine.backend OFFSET 0) b""",
                    conn,
                )[0]
            )
            assert pid in pids and pids[0] != pids[1]

            connections = run_query(
                "SELECT count(*) FROM pg_lake_remote_get_connections() WHERE NOT in_use",
                conn,
            )
            assert connections == [[1]]
            pid = engine_backend_of(conn)[0]
            assert pid in pids

        assert run_query("SELECT pg_lake_remote_disconnect('ext_engine_pg')", conn) == [
            [True]
        ]
        assert run_query("SELECT * FROM pg_lake_remote_get_connections()", conn) == []
        assert run_query("SELECT pg_lake_remote_disconnect_all()", conn) == [[False]]
        assert engine_backend_of(conn)[0] != pid
        conn.rollback()
    finally:
        conn.close()


class BreakingProxy:
    """A proxy in front of the PostgreSQL engine that breaks the next
    connections that send a query: it closes them instead, which is what a
    connection that a firewall dropped while it was idle looks like. Or it
    closes a connection a while after passing its next Parse message on, as
    when the engine's backend died without a word while it ran the query."""

    def __init__(self):
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.lock = threading.Lock()
        self.breaks = 0
        self.drop_after_parse_s = None
        threading.Thread(target=self.serve, daemon=True).start()

    def break_next_queries(self, count):
        with self.lock:
            self.breaks = count

    def drop_after_next_parse(self, delay_s):
        with self.lock:
            self.drop_after_parse_s = delay_s

    def drops_after(self, data):
        if data[:1] != b"P":
            return None

        with self.lock:
            delay_s, self.drop_after_parse_s = self.drop_after_parse_s, None
            return delay_s

    def breaks_on(self, data):
        # a query starts with a simple Query or a Parse message, unlike the
        # messages that start a connection
        if data[:1] not in (b"Q", b"P"):
            return False

        with self.lock:
            if self.breaks == 0:
                return False

            self.breaks -= 1
            return True

    def forward(self, source, target, from_client):
        try:
            while data := source.recv(65536):
                if from_client and self.breaks_on(data):
                    break
                target.sendall(data)

                delay_s = self.drops_after(data) if from_client else None
                if delay_s is not None:
                    threading.Timer(delay_s, self.shut, args=(source, target)).start()
        except OSError:
            pass
        finally:
            self.shut(source, target)

    @staticmethod
    def shut(*socks):
        for sock in socks:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def serve(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return

            engine = socket.create_connection(("127.0.0.1", server_params.PG_PORT))
            for source, target, from_client in [
                (client, engine, True),
                (engine, client, False),
            ]:
                threading.Thread(
                    target=self.forward,
                    args=(source, target, from_client),
                    daemon=True,
                ).start()

    def close(self):
        self.listener.close()


@pytest.fixture
def breaking_proxy(superuser_conn, engine_backend, app_user):
    """The engine's backend table, through a BreakingProxy."""
    proxy = BreakingProxy()
    password = quote_literal(PG_ENGINE_PASSWORD)
    run_command(
        f"""
        CREATE SERVER ext_engine_pg_breaking FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo 'host=127.0.0.1 port={proxy.port} dbname={server_params.PG_DATABASE} sslmode=disable');
        CREATE USER MAPPING FOR {app_user} SERVER ext_engine_pg_breaking
            OPTIONS (user '{PG_ENGINE_READER}', password {password});
        CREATE FOREIGN TABLE ext_engine.backend_breaking (pid int, zone text)
            SERVER ext_engine_pg_breaking OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'backend');
        GRANT SELECT ON ext_engine.backend_breaking TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    yield proxy

    proxy.close()
    rollback(superuser_conn)
    run_command("DROP SERVER ext_engine_pg_breaking CASCADE", superuser_conn)
    superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_kept_connection_that_broke(breaking_proxy, app_user, full_pushdown):
    conn = open_pg_conn(app_user)

    try:
        set_full_pushdown(full_pushdown, conn)
        run_command("SET TimeZone TO 'Asia/Tokyo'", conn)

        # with a parameter of a generic plan
        run_command("SET plan_cache_mode TO force_generic_plan", conn)
        run_command(
            """PREPARE backend(int) AS
                   SELECT pid, zone FROM ext_engine.backend_breaking WHERE pid <> $1""",
            conn,
        )
        pid, zone = run_query("EXECUTE backend(0)", conn)[0]
        assert zone == "Asia/Tokyo"

        # the empty query that a kept connection gets first finds it broken,
        # and a new connection replaces it
        breaking_proxy.break_next_queries(1)
        new_pid, zone = run_query("EXECUTE backend(0)", conn)[0]
        assert new_pid != pid and zone == "Asia/Tokyo"
        assert breaking_proxy.breaks == 0
        pid = new_pid

        # as does the SET of another zone, which it gets instead
        run_command("SET TimeZone TO 'America/New_York'", conn)
        breaking_proxy.break_next_queries(1)
        new_pid, zone = run_query("EXECUTE backend(0)", conn)[0]
        assert new_pid != pid and zone == "America/New_York"
        assert breaking_proxy.breaks == 0

        # but a new connection that breaks fails the query
        breaking_proxy.break_next_queries(2)
        error = run_query("EXECUTE backend(0)", conn, raise_error=False)
        assert "lost connection to query engine" in error
        assert breaking_proxy.breaks == 0
        conn.rollback()
    finally:
        conn.close()


@pytest.fixture
def slow_runs(superuser_conn, breaking_proxy, app_user):
    """A table of the PostgreSQL engine whose query takes 5 seconds, directly
    and through the BreakingProxy, and a sequence that counts its runs, also
    those that were rolled back."""
    run_command(
        f"""
        CREATE SEQUENCE {PG_ENGINE_SCHEMA}.runs;
        CREATE FUNCTION {PG_ENGINE_SCHEMA}.slow_run() RETURNS bigint AS $$
        BEGIN
            PERFORM nextval('{PG_ENGINE_SCHEMA}.runs');
            PERFORM pg_sleep(5);
            RETURN currval('{PG_ENGINE_SCHEMA}.runs');
        END $$ LANGUAGE plpgsql;
        CREATE VIEW {PG_ENGINE_SCHEMA}.slow_runs AS SELECT {PG_ENGINE_SCHEMA}.slow_run() AS n;
        GRANT USAGE, UPDATE ON SEQUENCE {PG_ENGINE_SCHEMA}.runs TO {PG_ENGINE_READER};
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.slow_runs TO {PG_ENGINE_READER};
        CREATE FOREIGN TABLE ext_engine.slow_runs (n bigint)
            SERVER ext_engine_pg OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'slow_runs');
        CREATE FOREIGN TABLE ext_engine.slow_runs_breaking (n bigint)
            SERVER ext_engine_pg_breaking OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'slow_runs');
        GRANT SELECT ON ext_engine.slow_runs, ext_engine.slow_runs_breaking TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    yield breaking_proxy

    rollback(superuser_conn)
    run_query(
        f"""SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE usename = '{PG_ENGINE_READER}' AND query LIKE '%slow_runs%'""",
        superuser_conn,
    )
    run_command(
        f"""
        DROP FOREIGN TABLE ext_engine.slow_runs, ext_engine.slow_runs_breaking;
        DROP VIEW {PG_ENGINE_SCHEMA}.slow_runs;
        DROP FUNCTION {PG_ENGINE_SCHEMA}.slow_run();
        DROP SEQUENCE {PG_ENGINE_SCHEMA}.runs;
    """,
        superuser_conn,
    )
    superuser_conn.commit()


def engine_runs(superuser_conn):
    runs = run_query(f"SELECT last_value FROM {PG_ENGINE_SCHEMA}.runs", superuser_conn)
    superuser_conn.rollback()
    return runs[0][0]


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_query_whose_backend_is_terminated(
    superuser_conn, slow_runs, app_user, full_pushdown
):
    conn = open_pg_conn(app_user)
    error = []

    def slow_query():
        error.append(
            run_query("SELECT n FROM ext_engine.slow_runs", conn, raise_error=False)
        )

    try:
        set_full_pushdown(full_pushdown, conn)

        # the query runs on a kept connection, whose engine backend is then
        # terminated
        engine_backend_of(conn)
        thread = threading.Thread(target=slow_query)
        thread.start()

        pid = None
        for _ in range(100):
            rows = run_query(
                f"""SELECT pid FROM pg_stat_activity
                    WHERE usename = '{PG_ENGINE_READER}' AND state = 'active'
                    AND query LIKE '%slow_runs%'""",
                superuser_conn,
            )
            superuser_conn.rollback()
            if rows:
                pid = rows[0][0]
                break
            time.sleep(0.1)

        assert pid is not None
        run_query(f"SELECT pg_terminate_backend({pid})", superuser_conn)
        superuser_conn.rollback()
        thread.join(timeout=60)

        # the query fails, and doesn't run again
        assert "terminating connection due to administrator command" in error[0]
        assert engine_runs(superuser_conn) == 1

        conn.rollback()
        assert engine_backend_of(conn)[0] != pid
        conn.rollback()
    finally:
        conn.close()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_engine_query_whose_connection_drops_is_not_retried(
    superuser_conn, slow_runs, app_user, full_pushdown
):
    conn = open_pg_conn(app_user)

    try:
        set_full_pushdown(full_pushdown, conn)

        # the query runs on a kept connection, which then drops without a
        # word from the engine, as when its backend died
        run_query("SELECT pid FROM ext_engine.backend_breaking", conn)
        slow_runs.drop_after_next_parse(0.5)
        error = run_query(
            "SELECT n FROM ext_engine.slow_runs_breaking", conn, raise_error=False
        )

        # the query fails, and doesn't run again
        assert "lost connection to query engine" in error
        assert engine_runs(superuser_conn) == 1
        conn.rollback()
    finally:
        conn.close()


def test_engine_connection_in_use_after_a_change(
    superuser_conn, engine_backend, app_user
):
    conn = open_pg_conn(app_user)

    try:
        # an open cursor keeps its scan's connection in use
        run_command("DECLARE c CURSOR FOR SELECT pid FROM ext_engine.backend", conn)
        run_query("FETCH 1 FROM c", conn)

        run_command(
            "ALTER SERVER ext_engine_pg OPTIONS (ADD keep_connections 'true')",
            superuser_conn,
        )
        superuser_conn.commit()

        # another scan reaches the changed server with a new connection, and
        # the one in use is closed once the cursor is
        engine_backend_of(conn)
        connections = run_query(
            "SELECT valid, in_use FROM pg_lake_remote_get_connections() ORDER BY in_use",
            conn,
        )
        assert connections == [[True, False], [False, True]]

        run_command("CLOSE c", conn)
        connections = run_query(
            "SELECT valid, in_use FROM pg_lake_remote_get_connections()", conn
        )
        assert connections == [[True, False]]
        conn.rollback()
    finally:
        conn.close()
        rollback(superuser_conn)
        run_command(
            "ALTER SERVER ext_engine_pg OPTIONS (DROP keep_connections)",
            superuser_conn,
        )
        superuser_conn.commit()


def test_engine_connections_after_changes(superuser_conn, engine_backend, app_user):
    error = run_command(
        "ALTER SERVER ext_engine_pg OPTIONS (ADD keep_connections 'maybe')",
        superuser_conn,
        raise_error=False,
    )
    assert "requires a Boolean value" in error
    superuser_conn.rollback()

    conn = open_pg_conn(app_user)
    password = quote_literal(PG_ENGINE_PASSWORD)

    try:
        pid = engine_backend_of(conn)[0]
        conn.commit()

        # a changed server or user mapping is reached with a new connection
        run_command(
            "ALTER SERVER ext_engine_pg OPTIONS (ADD keep_connections 'true')",
            superuser_conn,
        )
        superuser_conn.commit()
        new_pid = engine_backend_of(conn)[0]
        assert new_pid != pid
        conn.commit()

        run_command(
            f"""ALTER USER MAPPING FOR {app_user} SERVER ext_engine_pg
                    OPTIONS (SET password {password})""",
            superuser_conn,
        )
        superuser_conn.commit()
        assert engine_backend_of(conn)[0] != new_pid
        conn.commit()

        # without keep_connections, every query connects
        run_command(
            "ALTER SERVER ext_engine_pg OPTIONS (SET keep_connections 'false')",
            superuser_conn,
        )
        superuser_conn.commit()
        assert engine_backend_of(conn)[0] != engine_backend_of(conn)[0]
        conn.commit()
        assert run_query("SELECT * FROM pg_lake_remote_get_connections()", conn) == []
        conn.rollback()
    finally:
        conn.close()
        rollback(superuser_conn)
        run_command(
            "ALTER SERVER ext_engine_pg OPTIONS (DROP keep_connections)", superuser_conn
        )
        superuser_conn.commit()


def test_engine_connections_that_failed(superuser_conn, engine_backend, app_user):
    conn = open_pg_conn(app_user)

    try:
        # the engine ends a connection that this backend keeps
        pid = engine_backend_of(conn)[0]
        conn.commit()
        run_query(f"SELECT pg_terminate_backend({pid})", superuser_conn)
        superuser_conn.commit()
        wait_for(
            lambda: current_count(
                f"SELECT count(*) FROM pg_stat_activity WHERE pid = {pid}",
                superuser_conn,
            )
            == 0,
            "the engine to end the connection",
        )

        new_pid = engine_backend_of(conn)[0]
        assert new_pid != pid
        conn.commit()

        # a cancelled query leaves its connection in an unknown state
        run_command("SET statement_timeout TO '200ms'", conn)
        error = run_command("SELECT * FROM ext_engine.pg_slow", conn, raise_error=False)
        assert "statement timeout" in error
        conn.rollback()

        assert engine_backend_of(conn)[0] != new_pid
        conn.rollback()
    finally:
        conn.close()


def test_engine_connection_without_a_password_after_losing_superuser(
    superuser_conn, engine_backend, app_user
):
    # only a superuser may reach a remote user that the engine does not ask
    # for a password, and a kept connection must not let anyone else use it
    run_command(
        f"""
        CREATE ROLE ext_engine_trusted LOGIN;
        GRANT USAGE ON SCHEMA {PG_ENGINE_SCHEMA} TO ext_engine_trusted;
        GRANT SELECT ON {PG_ENGINE_SCHEMA}.backend TO ext_engine_trusted;

        CREATE ROLE ext_engine_superuser SUPERUSER LOGIN;
        GRANT USAGE ON SCHEMA ext_engine TO ext_engine_superuser;
        GRANT SELECT ON ext_engine.backend TO ext_engine_superuser;
        CREATE USER MAPPING FOR ext_engine_superuser SERVER ext_engine_pg
            OPTIONS (user 'ext_engine_trusted', password 'unused');
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    conn = open_pg_conn("ext_engine_superuser")

    try:
        engine_backend_of(conn)
        conn.commit()
        connections = run_query(
            "SELECT user_name FROM pg_lake_remote_get_connections()", conn
        )
        assert connections == [["ext_engine_superuser"]]

        run_command("ALTER ROLE ext_engine_superuser NOSUPERUSER", superuser_conn)
        superuser_conn.commit()

        error = run_command(
            "SELECT pid FROM ext_engine.backend", conn, raise_error=False
        )
        assert "password is required" in error
        conn.rollback()
    finally:
        conn.close()
        rollback(superuser_conn)
        run_command(
            f"""
            DROP USER MAPPING FOR ext_engine_superuser SERVER ext_engine_pg;
            DROP OWNED BY ext_engine_superuser, ext_engine_trusted;
            DROP ROLE ext_engine_superuser, ext_engine_trusted;
        """,
            superuser_conn,
        )
        superuser_conn.commit()


def test_engine_connections_of_a_dropped_server(superuser_conn, pg_engine, app_user):
    password = quote_literal(PG_ENGINE_PASSWORD)
    run_command(
        f"""
        CREATE SERVER ext_engine_pg_dropped FOREIGN DATA WRAPPER pg_lake_remote
            OPTIONS (conninfo 'host=127.0.0.1 port={server_params.PG_PORT} dbname={server_params.PG_DATABASE}');
        CREATE USER MAPPING FOR {app_user} SERVER ext_engine_pg_dropped
            OPTIONS (user '{PG_ENGINE_READER}', password {password});
        CREATE FOREIGN TABLE ext_engine.whoami_dropped (name text)
            SERVER ext_engine_pg_dropped OPTIONS (schema_name '{PG_ENGINE_SCHEMA}', table_name 'whoami');
        GRANT SELECT ON ext_engine.whoami_dropped TO {app_user};
    """,
        superuser_conn,
    )
    superuser_conn.commit()

    conn = open_pg_conn(app_user)

    try:
        result = run_query("SELECT name FROM ext_engine.whoami_dropped", conn)
        assert result == [[PG_ENGINE_READER]]
        conn.commit()

        run_command("DROP SERVER ext_engine_pg_dropped CASCADE", superuser_conn)
        superuser_conn.commit()

        # the connection is no longer valid, and closed when the transaction ends
        connections = run_query("SELECT * FROM pg_lake_remote_get_connections()", conn)
        assert connections == [[None, app_user, False, False]]
        conn.commit()
        assert run_query("SELECT * FROM pg_lake_remote_get_connections()", conn) == []
    finally:
        conn.close()
        rollback(superuser_conn)
        run_command(
            "DROP SERVER IF EXISTS ext_engine_pg_dropped CASCADE", superuser_conn
        )
        superuser_conn.commit()


@pytest.mark.parametrize("full_pushdown", [True, False], ids=["pushdown", "fdw"])
def test_cancellation_reaches_the_engine(
    superuser_conn, pg_conn, pg_engine, full_pushdown
):
    set_full_pushdown(full_pushdown, pg_conn)

    remote_query = f"""
        SELECT count(*) FROM pg_stat_activity
        WHERE usename = '{PG_ENGINE_READER}' AND wait_event = 'PgSleep'
    """
    thread, errors = run_query_in_thread("SELECT x FROM ext_engine.pg_slow", pg_conn)

    try:
        wait_for(
            lambda: current_count(remote_query, superuser_conn) == 1,
            "the query to run on the engine",
        )
        pg_conn.cancel()
        thread.join(timeout=30)
    finally:
        while thread.is_alive():
            pg_conn.cancel()
            thread.join(timeout=5)

    assert len(errors) == 1
    assert isinstance(errors[0], psycopg2.errors.QueryCanceled)
    pg_conn.rollback()

    # the engine stopped running it
    wait_for(
        lambda: current_count(remote_query, superuser_conn) == 0,
        "the engine to cancel the query",
    )
