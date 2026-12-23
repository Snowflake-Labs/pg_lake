"""Enforcement tests for REST-catalog vended credentials.

These run against a storage mock that actually refuses requests (see
``helpers/moto_iam_storage.py``), which is what lets them prove the vended
credential is genuinely *load-bearing* rather than merely present:

  * ``test_vended_credentials_required_for_scan``
        With vending enabled, the catalog vends a data-scoped credential;
        pg_lake pushes it to pgduck_server as a ``pglake_vended_*`` secret
        and the SELECT succeeds.  The pre-existing static secret is scoped
        to *metadata only*, so the scan can only succeed via the vended
        credential.

  * ``test_scan_denied_without_vended_credentials``
        With vending disabled (catalog returns no credentials), the data
        scan falls back to the metadata-only static secret and is denied
        -- proving the static secret alone is insufficient.

  * ``test_vended_credentials_wrong_scope_denied``
        The catalog vends a credential scoped to the *wrong* prefix, so
        DuckDB never applies it to the target table's data path and the
        scan is denied -- proving the scope string must be correct.

  * ``test_columnless_attach_does_not_read_storage``
        ``CREATE TABLE t ()`` learns the columns from the metadata the
        catalog inlines in its loadTable response.  The static secret
        cannot reach the table at all, so an attach that reads
        metadata.json off the store is denied -- which is what happens
        when inference goes to storage before the relation exists.

  * ``test_vended_secret_dropped_when_revoked``
        With vending on, a scan pushes the data-capable secret and
        succeeds.  Vending is then turned off (the catalog stops
        delegating); the next scan on the same backend resolves no
        credentials, *drops* the secret it previously pushed, and the data
        scan is denied.  This proves the resolver's headline behavior: a
        stale credential cannot linger on the shared pgduck_server once the
        catalog stops vending it.

Every test sets its scene while the store is permissive and calls
``server.enforce()`` before the assertion that has to turn on a
credential, because materializing an Iceberg table and creating IAM users
are not themselves what is under test.

Architecture recap (why the static/vended split works):
  - REST loadTable runs in PostgreSQL over HTTP (mock catalog here).
  - Iceberg metadata (metadata.json + manifest Avro) is read on
    pgduck_server using the pre-existing static S3 secret.
  - The parquet data scan runs on pgduck_server using the scoped
    ``pglake_vended_*`` secret (falling back to the static secret when no
    vended credential is cached).
  - The vended secret inherits ENDPOINT/URL_STYLE/USE_SSL from the static
    secret whose scope best-matches the vended scope, so pointing the
    static secret at the mock is what makes vended secrets reach it too.
"""

import base64
import json
import socket
import tempfile
import threading
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg2
from utils_pytest import *

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyiceberg.catalog.sql import SqlCatalog

    _HAVE_PYICEBERG = True
except Exception as _exc:  # pragma: no cover - depends on environment
    _HAVE_PYICEBERG = False


# ---------------------------------------------------------------------------
# Iceberg table materialization (via pyiceberg)
# ---------------------------------------------------------------------------


def _materialize_iceberg_table(server, namespace, table, rows):
    """Create a real Iceberg table with ``rows`` rows on the store.

    Returns ``(metadata_location, table_location, key_prefix)`` where
    ``key_prefix`` is the table's key prefix inside the bucket (e.g.
    ``wh/ns/tbl``).
    """
    warehouse = f"s3://{server.bucket}/wh"
    sqlite_dir = tempfile.mkdtemp(prefix="pgl_vended_cat_")
    catalog = SqlCatalog(
        "vended_materialize",
        **{
            "uri": f"sqlite:///{sqlite_dir}/catalog.db",
            "warehouse": warehouse,
            "s3.endpoint": server.endpoint_url,
            "s3.access-key-id": server.root_user,
            "s3.secret-access-key": server.root_password,
            "s3.region": server.region,
            "s3.path-style-access": "true",
        },
    )
    try:
        catalog.create_namespace(namespace)
    except Exception:
        pass

    schema = pa.schema([("id", pa.int64()), ("val", pa.string())])
    data = pa.table(
        {"id": list(range(rows)), "val": [str(i) for i in range(rows)]},
        schema=schema,
    )
    tbl = catalog.create_table(f"{namespace}.{table}", schema=schema)
    tbl.append(data)

    metadata_location = tbl.metadata_location
    key = metadata_location.split(f"s3://{server.bucket}/", 1)[1]
    key_prefix = key.split("/metadata/", 1)[0]
    table_location = f"s3://{server.bucket}/{key_prefix}"
    return metadata_location, table_location, key_prefix


# ---------------------------------------------------------------------------
# Mock Iceberg REST catalog (data-driven by a table -> response map)
# ---------------------------------------------------------------------------


def _read_metadata_document(server, metadata_location):
    """Read a table's metadata.json with the store's root credentials."""
    key = metadata_location.split(f"s3://{server.bucket}/", 1)[1]
    body = server.client().get_object(Bucket=server.bucket, Key=key)["Body"].read()
    return json.loads(body)


def _make_handler(tables, server):
    """Build a mock REST catalog handler.

    ``tables`` maps table-name -> dict with:
        metadata_location : str
        location          : str
        vended            : optional dict {"prefix": str, "config": dict}
        vended_by_client  : optional dict client_id -> {"prefix", "config"},
                            for catalogs that vend per principal
        commits           : optional list that each transactions/commit
                            for the table is appended to, after which the
                            catalog answers 204 without applying it

    Tokens carry the client_id that asked for them, which is how a
    loadTable knows which principal it is answering.

    loadTable inlines the table's real metadata document, as the Iceberg
    REST spec requires and as Polaris and Horizon both do.  It is what
    lets a columnless CREATE TABLE learn the schema without reaching for
    storage, so a stub here would hide whether that works.  Reading it
    back uses the root credentials, so the catalog keeps answering once a
    test has turned enforcement on.
    """

    class _Handler(BaseHTTPRequestHandler):
        def _handle(self):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length) if length > 0 else b""

            if "/oauth/tokens" in self.path:
                # The client id arrives either as a form field or as HTTP
                # basic auth, depending on how the client was configured.
                form = urllib.parse.parse_qs(body.decode())
                client_id = (form.get("client_id") or [""])[0]
                auth = self.headers.get("Authorization", "")
                if not client_id and auth.lower().startswith("basic "):
                    decoded = base64.b64decode(auth.split(" ", 1)[1]).decode()
                    client_id = decoded.split(":", 1)[0]
                self._json(
                    {
                        "access_token": f"{client_id}.{uuid.uuid4().hex}",
                        "token_type": "bearer",
                        "expires_in": 3600,
                    }
                )
                return

            if self.path.endswith("/transactions/commit") and self.command == "POST":
                request = json.loads(body)
                for change in request["table-changes"]:
                    info = tables.get(change["identifier"]["name"])
                    if info is None or "commits" not in info:
                        self._error()
                        return
                    info["commits"].append(change)
                self.send_response(204)
                self.end_headers()
                return

            if "/namespaces/" in self.path and self.command == "HEAD":
                self.send_response(204)
                self.end_headers()
                return

            # Namespace-exists check (GET .../namespaces/<ns>) done during
            # read-only CREATE TABLE: report the namespace as present.
            if (
                "/namespaces/" in self.path
                and "/tables" not in self.path
                and self.command == "GET"
            ):
                ns = self.path.rstrip("/").split("/namespaces/", 1)[1].split("?")[0]
                self._json({"namespace": [ns], "properties": {}})
                return

            if "/tables/" in self.path and self.command == "GET":
                name = self.path.rstrip("/").split("/tables/", 1)[1].split("?")[0]
                info = tables.get(name)
                if info is None:
                    self._error()
                    return

                delegation = self.headers.get("X-Iceberg-Access-Delegation", "")
                resp = {
                    "metadata-location": info["metadata_location"],
                    "metadata": _read_metadata_document(
                        server, info["metadata_location"]
                    ),
                }

                vended = info.get("vended")
                by_client = info.get("vended_by_client")
                if by_client:
                    token = self.headers.get("Authorization", "").split(" ")[-1]
                    vended = by_client.get(token.split(".", 1)[0])

                if delegation == "vended-credentials" and vended:
                    resp["storage-credentials"] = [
                        {"prefix": vended["prefix"], "config": vended["config"]}
                    ]
                self._json(resp)
                return

            self._error()

        def _json(self, obj):
            body = json.dumps(obj).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def _error(self):
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(
                b'{"error": {"message": "not found", '
                b'"type": "NoSuchTableException", "code": 404}}'
            )

        do_GET = _handle
        do_POST = _handle
        do_PUT = _handle
        do_DELETE = _handle
        do_HEAD = _handle

        def log_message(self, fmt, *args):
            pass

    return _Handler


def _find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _start_mock_catalog(tables, server):
    """Start the mock catalog, leaving it to the caller to point at it."""
    port = _find_free_port()
    httpd = HTTPServer(("127.0.0.1", port), _make_handler(tables, server))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd, thread, port


_CATALOG_GUCS = (
    "pg_lake_iceberg.rest_catalog_host",
    "pg_lake_iceberg.rest_catalog_client_id",
    "pg_lake_iceberg.rest_catalog_client_secret",
    "pg_lake_iceberg.rest_catalog_enable_vended_credentials",
)


def _serve_mock_catalog(tables, server, enable_vended, conn=None):
    """Start the mock catalog and point the REST GUCs at it.

    ``conn`` is the connection about to use the catalog.  ALTER SYSTEM
    alone is not enough for it: the SIGHUP it triggers is processed at an
    unpredictable command boundary, so the very next statement may still
    run against the previous test's (reset) settings.  A session-level
    SET on that connection takes effect immediately.
    """
    httpd, thread, port = _start_mock_catalog(tables, server)

    settings = {
        "pg_lake_iceberg.rest_catalog_host": f"http://127.0.0.1:{port}",
        "pg_lake_iceberg.rest_catalog_client_id": "test_id",
        "pg_lake_iceberg.rest_catalog_client_secret": "test_secret",
        "pg_lake_iceberg.rest_catalog_enable_vended_credentials": (
            "true" if enable_vended else "false"
        ),
    }

    run_command_outside_tx(
        [f"ALTER SYSTEM SET {name} TO '{value}'" for name, value in settings.items()]
        + ["SELECT pg_reload_conf()"]
    )

    if conn is not None:
        for name, value in settings.items():
            run_command(f"SET {name} TO '{value}'", conn)
        conn.commit()

    return httpd, thread


def _stop_mock_catalog(httpd, thread, conn=None):
    httpd.shutdown()
    thread.join(timeout=5)
    run_command_outside_tx(
        [f"ALTER SYSTEM RESET {name}" for name in _CATALOG_GUCS]
        + ["SELECT pg_reload_conf()"]
    )
    if conn is not None:
        for name in _CATALOG_GUCS:
            run_command(f"RESET {name}", conn)
        conn.commit()


def _create_static_secret(pgduck_conn, server, access_key, secret_key):
    """Create the pre-existing static S3 secret that points pgduck at the store.

    Its scope covers the whole test bucket, so vended secrets (which have a
    more specific per-table scope) inherit the store's
    ENDPOINT/URL_STYLE/SSL from it.
    """
    run_command(
        f"""
        CREATE OR REPLACE SECRET s3enforced (
            TYPE S3,
            KEY_ID '{access_key}',
            SECRET '{secret_key}',
            ENDPOINT '{server.endpoint}',
            SCOPE 's3://{server.bucket}',
            URL_STYLE 'path',
            USE_SSL false
        )
        """,
        pgduck_conn,
    )
    pgduck_conn.commit()


def _denied(text):
    if text is None:
        return False
    return "Access Denied" in text or "AccessDenied" in text or "HTTP 403" in text


def _cached_under(pgduck_conn, location):
    """Whether pgduck_server's file cache holds any file under location."""
    rows = run_query(
        "SELECT count(*) FROM pg_lake_list_cache() "
        f"WHERE starts_with(url, '{location}/')",
        pgduck_conn,
    )
    pgduck_conn.commit()
    return rows[0][0] > 0


def _cache_what_was_read(pgduck_conn):
    """Run the cache manager now rather than waiting for its worker."""
    run_query("CALL pg_lake_manage_cache(21474836480)", pgduck_conn)
    pgduck_conn.commit()


@pytest.fixture(scope="module", autouse=True)
def _cache_manager_off(postgres):
    """Keep pgduck_server's file cache out of these tests.

    The cache manager fetches the files scans read from storage, and a
    cached file is read locally with no request to storage, so a scan the
    store must deny would succeed if a cache run fell between the scan that
    read the files and the one that has to be denied.
    """
    run_command_outside_tx(
        [
            "ALTER SYSTEM SET pg_lake_engine.enable_cache_manager TO off",
            "SELECT pg_reload_conf()",
        ]
    )
    yield
    run_command_outside_tx(
        [
            "ALTER SYSTEM RESET pg_lake_engine.enable_cache_manager",
            "SELECT pg_reload_conf()",
        ]
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_vended_credentials_required_for_scan(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_required"
    table = "vc_ok"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    # Static credential can read *metadata* only; vended credential can read
    # the whole table prefix (metadata + data).
    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_ok",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_ok", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10

        # The vended secret must have been pushed to pgduck with the table's
        # storage prefix as its scope.
        secrets = run_query(
            "SELECT name, scope FROM duckdb_secrets() WHERE name LIKE 'pglake_vended_%'",
            pgduck_conn,
        )
        assert any(
            s[1] and location in s[1] for s in secrets
        ), f"expected a pglake_vended_* secret scoped to {location}, got {secrets}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_scan_denied_without_vended_credentials(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_denied"
    table = "vc_novend"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_nv",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )

    # No "vended" entry -> catalog returns no credentials even though the
    # delegation header is sent.
    tables = {
        table: {"metadata_location": meta_loc, "location": location, "vended": None}
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        # Metadata read (static secret) succeeds; the data scan falls back to
        # the metadata-only static secret and the store denies it.
        err = run_query(
            f"SELECT count(*) FROM {schema}.{table}",
            superuser_conn,
            raise_error=False,
        )
        superuser_conn.rollback()
        assert _denied(err), f"expected an access-denied error, got: {err!r}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


_TEST_AUTH_PROVIDER_FNS = """
CREATE OR REPLACE FUNCTION set_test_rest_catalog_auth_provider(BOOL)
RETURNS void LANGUAGE C VOLATILE STRICT
AS 'pg_lake_iceberg', 'set_test_rest_catalog_auth_provider';

CREATE OR REPLACE FUNCTION set_test_rest_catalog_auth_response(TEXT, INT, BOOL)
RETURNS void LANGUAGE C VOLATILE STRICT
AS 'pg_lake_iceberg', 'set_test_rest_catalog_auth_response';
"""


def test_horizon_scan_without_vended_credentials_names_the_table(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """
    A server reaching the built-in catalog with horizon authentication has
    no storage credentials of its own, so when the catalog vends none the
    scan fails before it reads storage, naming the table rather than
    surfacing the store's access denied error.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_horizon"
    table = "vc_horizon_novend"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    tables = {
        table: {"metadata_location": meta_loc, "location": location, "vended": None}
    }

    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    run_command(_TEST_AUTH_PROVIDER_FNS, superuser_conn)
    run_command(
        "SELECT set_test_rest_catalog_auth_response('Bearer horizon-test', 3600, true)",
        superuser_conn,
    )
    run_command("SELECT set_test_rest_catalog_auth_provider(true)", superuser_conn)
    run_command(
        "SET pg_lake_iceberg.rest_catalog_auth_type TO 'horizon'", superuser_conn
    )
    superuser_conn.commit()
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        with pytest.raises(psycopg2.errors.InsufficientPrivilege) as exc_info:
            run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.rollback()

        err = exc_info.value.pgerror
        assert "did not provide storage credentials for table" in err, err
        assert f'.{schema}.{table}"' in err, err
        assert not _denied(err), err

    finally:
        server.relax()
        superuser_conn.rollback()
        run_command("RESET pg_lake_iceberg.rest_catalog_auth_type", superuser_conn)
        run_command("SELECT set_test_rest_catalog_auth_provider(false)", superuser_conn)
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_vended_secret_dropped_when_revoked(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_revoke"
    table = "vc_revoke"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    # metadata-only static credential; data-capable vended credential.
    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_rv",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_rv", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        # Step 1: vending on -> scan succeeds and the secret is pushed.
        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10

        def _vended_secrets_for_this_table():
            rows = run_query(
                "SELECT name, scope FROM duckdb_secrets() "
                "WHERE name LIKE 'pglake_vended_%'",
                pgduck_conn,
            )
            return [r for r in rows if r[1] and location in r[1]]

        assert (
            _vended_secrets_for_this_table()
        ), "expected a vended secret to be pushed while vending is on"

        # Step 2: revoke by turning vending off for this session.  A
        # session-level SET (PGC_SUSET) takes effect on the very next query
        # in this same backend -- deterministically, unlike an ALTER SYSTEM
        # + pg_reload_conf whose SIGHUP is only processed at the *following*
        # command boundary.  The next scan then resolves no credentials and
        # must drop the secret it pushed above, leaving only the
        # metadata-only static secret so the store denies the data scan.
        run_command(
            "SET pg_lake_iceberg.rest_catalog_enable_vended_credentials = false",
            superuser_conn,
        )
        superuser_conn.commit()

        # The scan that succeeded above is now DENIED.  This is the
        # authoritative proof that the resolver dropped the secret it had
        # pushed: if the drop had not taken effect, the still-present
        # data-capable vended secret would have served this identical read.
        # (We deliberately assert on the scan result rather than on a peer
        # connection's duckdb_secrets() view, whose reflection of a drop
        # made on another pgduck connection is not deterministic.)
        err = run_query(
            f"SELECT count(*) FROM {schema}.{table}",
            superuser_conn,
            raise_error=False,
        )
        superuser_conn.rollback()
        assert _denied(err), f"expected access-denied after revocation, got: {err!r}"

    finally:
        server.relax()
        run_command(
            "RESET pg_lake_iceberg.rest_catalog_enable_vended_credentials",
            superuser_conn,
        )
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_vended_secret_dropped_when_catalog_stops_vending(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A catalog that stops vending for a table denies the very next scan.

    A catalog can keep serving a table while it stops delegating access to
    it, for instance once a policy it cannot enforce in the client applies.
    Vending stays on in pg_lake here, and the credentials vended for the
    first scan are still valid and cached in this backend, so the second
    scan is only denied if the catalog's latest answer wins over the cache.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_withdrawn"
    table = "vc_withdrawn"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_wd",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_wd", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10

        tables[table]["vended"] = None

        err = run_query(
            f"SELECT count(*) FROM {schema}.{table}",
            superuser_conn,
            raise_error=False,
        )
        superuser_conn.rollback()
        assert _denied(
            err
        ), f"scan still read with the credentials vended before, got: {err!r}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_vended_secret_dropped_by_another_backend_when_catalog_stops_vending(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A backend that never pushed a table's secret drops it all the same.

    Secrets live in the pgduck_server every backend shares.  Once the
    catalog stops vending, the secret a since-closed backend pushed is
    still there and still valid, so a fresh backend's scan is only denied
    if that backend drops it.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_withdrawn_other"
    table = "vc_withdrawn_other"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_wdo",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_wdo", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        pusher = open_pg_conn()
        try:
            result = run_query(f"SELECT count(*) FROM {schema}.{table}", pusher)
            assert result[0][0] == 10
        finally:
            pusher.close()

        tables[table]["vended"] = None

        reader = open_pg_conn()
        try:
            err = run_query(
                f"SELECT count(*) FROM {schema}.{table}", reader, raise_error=False
            )
        finally:
            reader.close()
        assert _denied(
            err
        ), f"scan read with the secret another backend pushed, got: {err!r}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_vended_secret_of_another_principal_dropped_when_catalog_stops_vending(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A secret another principal pushed for the table is dropped too.

    DuckDB picks a secret by scope, not by principal, so a principal left
    without credentials of its own reads with any other principal's secret
    for the same table.  Once the catalog stops vending, the secret each
    role's since-closed backend pushed is still there and still valid, so a
    fresh backend's scan is only denied if it drops them all.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_withdrawn_princ"
    table = "vc_withdrawn_princ"
    fdw_server = "mv_withdrawn_princ_srv"
    role_a = "mv_wdp_a"
    role_b = "mv_wdp_b"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_wdp",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_wdp", [prefix])
    vended = {
        "prefix": location + "/",
        "config": {
            "s3.access-key-id": data_key,
            "s3.secret-access-key": data_secret,
            "client.region": server.region,
        },
    }

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended_by_client": {
                "wdp_root": vended,
                "wdp_a": vended,
                "wdp_b": vended,
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread, port = _start_mock_catalog(tables, server)

    try:
        run_command(f"DROP SERVER IF EXISTS {fdw_server} CASCADE", superuser_conn)
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        run_command(
            f"""CREATE SERVER {fdw_server} TYPE 'rest'
                    FOREIGN DATA WRAPPER iceberg_catalog
                    OPTIONS (rest_endpoint 'http://127.0.0.1:{port}',
                             enable_vended_credentials 'true',
                             location_prefix 's3://{server.bucket}')""",
            superuser_conn,
        )
        for role, client_id in (
            (None, "wdp_root"),
            (role_a, "wdp_a"),
            (role_b, "wdp_b"),
        ):
            target = "CURRENT_USER" if role is None else role
            if role is not None:
                run_command(f"DROP ROLE IF EXISTS {role}", superuser_conn)
                run_command(f"CREATE ROLE {role}", superuser_conn)
                run_command(f"GRANT lake_read TO {role}", superuser_conn)
            run_command(
                f"""CREATE USER MAPPING FOR {target} SERVER {fdw_server}
                        OPTIONS (client_id '{client_id}',
                                 client_secret '{client_id}_secret')""",
                superuser_conn,
            )
        superuser_conn.commit()

        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='{fdw_server}', read_only=True,
                      catalog_table_name='{table}')""",
            superuser_conn,
        )
        run_command(
            f"GRANT USAGE ON SCHEMA {schema} TO {role_a}, {role_b}", superuser_conn
        )
        run_command(
            f"GRANT SELECT ON {schema}.{table} TO {role_a}, {role_b}", superuser_conn
        )
        superuser_conn.commit()
        server.enforce()

        for role in (role_a, role_b):
            conn = open_pg_conn()
            try:
                run_command(f"SET ROLE {role}", conn)
                result = run_query(f"SELECT count(*) FROM {schema}.{table}", conn)
                assert result[0][0] == 10, f"{role} could not read while vended"
            finally:
                conn.close()

        tables[table]["vended_by_client"] = {}

        reader = open_pg_conn()
        try:
            run_command(f"SET ROLE {role_b}", reader)
            err = run_query(
                f"SELECT count(*) FROM {schema}.{table}", reader, raise_error=False
            )
        finally:
            reader.close()
        assert _denied(
            err
        ), f"scan read with the secret another principal pushed, got: {err!r}"

    finally:
        server.relax()
        superuser_conn.rollback()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        run_command(f"DROP SERVER IF EXISTS {fdw_server} CASCADE", superuser_conn)
        superuser_conn.commit()
        for role in (role_a, role_b):
            run_command(f"DROP OWNED BY {role}", superuser_conn)
            run_command(f"DROP ROLE IF EXISTS {role}", superuser_conn)
        superuser_conn.commit()
        httpd.shutdown()
        thread.join(timeout=5)


def test_vended_secret_below_table_root_dropped_by_another_backend(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A secret scoped below the table root is dropped by any backend.

    The catalog vends here for the data directory alone, so the secret's
    scope is narrower than the table root and only known from the
    credential, which a backend that never received it does not have.  Once
    the catalog stops vending, a fresh backend's scan is only denied if that
    backend finds the secret by its scope.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_withdrawn_data"
    table = "vc_withdrawn_data"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_wbr",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user(
        "mv_data_wbr",
        [f"{prefix}/data"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/data/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        pusher = open_pg_conn()
        try:
            result = run_query(f"SELECT count(*) FROM {schema}.{table}", pusher)
            assert result[0][0] == 10
        finally:
            pusher.close()

        tables[table]["vended"] = None

        reader = open_pg_conn()
        try:
            err = run_query(
                f"SELECT count(*) FROM {schema}.{table}", reader, raise_error=False
            )
        finally:
            reader.close()
        assert _denied(
            err
        ), f"scan read with the data secret another backend pushed, got: {err!r}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_withdrawal_leaves_a_sibling_tables_secret(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Withdrawing one table leaves a sibling table's secret in place.

    What a withdrawal drops is bounded by the table root.  The sibling here
    is named so that its root extends the withdrawn table's root as a
    string, which is where a scope compared without its trailing slash
    would reach too far.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_withdrawn_sib"
    table = "vc_sib"
    sibling = "vc_sib_next"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)
    sib_meta_loc, sib_location, sib_prefix = _materialize_iceberg_table(
        server, schema, sibling, 10
    )

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_wsb",
        [f"{prefix}/metadata", f"{sib_prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user(
        "mv_data_wsb", [prefix, sib_prefix]
    )
    config = {
        "s3.access-key-id": data_key,
        "s3.secret-access-key": data_secret,
        "client.region": server.region,
    }

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {"prefix": location + "/", "config": config},
        },
        sibling: {
            "metadata_location": sib_meta_loc,
            "location": sib_location,
            "vended": {"prefix": sib_location + "/", "config": config},
        },
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        for name in (table, sibling):
            run_command(
                f"""CREATE TABLE {schema}.{name} ()
                    USING iceberg
                    WITH (catalog='rest', read_only=True, catalog_table_name='{name}')""",
                superuser_conn,
            )
        superuser_conn.commit()

        pusher = open_pg_conn()
        try:
            for name in (table, sibling):
                result = run_query(f"SELECT count(*) FROM {schema}.{name}", pusher)
                assert result[0][0] == 10, f"{name} could not read while vended"
        finally:
            pusher.close()

        tables[table]["vended"] = None

        reader = open_pg_conn()
        try:
            err = run_query(
                f"SELECT count(*) FROM {schema}.{table}", reader, raise_error=False
            )
        finally:
            reader.close()
        assert _denied(err), f"withdrawn table still read, got: {err!r}"

        scopes = [
            s[1]
            for s in run_query(
                "SELECT name, scope FROM duckdb_secrets() "
                "WHERE name LIKE 'pglake_vended_%'",
                pgduck_conn,
            )
            if s[1]
        ]
        pgduck_conn.commit()
        assert any(
            sib_location + "/" in s for s in scopes
        ), f"the sibling's secret was dropped with the withdrawn table's: {scopes}"

    finally:
        server.relax()
        for name in (table, sibling):
            run_command(f"DROP TABLE IF EXISTS {schema}.{name}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_withdrawal_applies_from_the_next_repeatable_read_transaction(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A REPEATABLE READ transaction keeps the catalog's first answer.

    It asks the catalog for the table once, along with the table version it
    reads, so a catalog that stops vending in the middle of it changes nothing
    until it ends.  The next transaction's scan is denied.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_withdrawn_rr"
    table = "vc_withdrawn_rr"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_wrr",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_wrr", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        reader = open_pg_conn()
        try:
            # the driver has already opened the transaction, so this is the
            # way to set its isolation level
            run_command("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", reader)
            assert (
                run_query("SHOW transaction_isolation", reader)[0][0]
                == "repeatable read"
            )
            result = run_query(f"SELECT count(*) FROM {schema}.{table}", reader)
            assert result[0][0] == 10

            tables[table]["vended"] = None

            result = run_query(f"SELECT count(*) FROM {schema}.{table}", reader)
            assert result[0][0] == 10, "the transaction lost the catalog's first answer"
            reader.commit()

            err = run_query(
                f"SELECT count(*) FROM {schema}.{table}", reader, raise_error=False
            )
            reader.rollback()
        finally:
            reader.close()
        assert _denied(err), f"the next transaction still read, got: {err!r}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


@pytest.mark.parametrize("resolver", ["same backend", "another backend"])
def test_cached_files_evicted_when_catalog_stops_vending(
    resolver, superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Files cached through a vended secret go with the secret.

    A cached file is opened locally, with no request to storage, so a table
    the catalog stopped vending for would stay readable from the cache.  The
    withdrawal that drops the table's secret evicts its cached files too,
    whether the backend that resolves it pushed the secret or not.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    tag = "same" if resolver == "same backend" else "other"
    schema = f"mv_withdrawn_cache_{tag}"
    table = f"vc_withdrawn_cache_{tag}"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        f"mv_meta_wc_{tag}",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user(f"mv_data_wc_{tag}", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()
    scan = f"SELECT count(*) FROM {schema}.{table}"

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        pusher = open_pg_conn()
        try:
            assert run_query(scan, pusher)[0][0] == 10
            pusher.commit()
            _cache_what_was_read(pgduck_conn)
            assert _cached_under(
                pgduck_conn, location
            ), "the scan's files were not cached"

            tables[table]["vended"] = None

            if resolver == "same backend":
                err = run_query(scan, pusher, raise_error=False)
                pusher.rollback()
        finally:
            pusher.close()

        if resolver == "another backend":
            reader = open_pg_conn()
            try:
                err = run_query(scan, reader, raise_error=False)
            finally:
                reader.close()

        assert _denied(err), f"scan read the table from the cache, got: {err!r}"
        assert not _cached_under(
            pgduck_conn, location
        ), "the table's files are still cached"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_cache_kept_for_a_table_the_catalog_never_vended_for(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A table the catalog vends nothing for keeps its cached files.

    With vending on, every resolution of such a table looks for secrets to
    drop.  Finding none, it must leave the cache alone, or a table read
    through a static secret would lose its cached files on every scan.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_never_vended_cache"
    table = "vc_never_vended_cache"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    # Nothing is vended for the table, so the static secret reads all of it.
    static_key, static_secret = server.create_scoped_user("mv_static_nvc", [prefix])

    tables = {
        table: {"metadata_location": meta_loc, "location": location, "vended": None}
    }

    _create_static_secret(pgduck_conn, server, static_key, static_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()
    scan = f"SELECT count(*) FROM {schema}.{table}"

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        assert run_query(scan, superuser_conn)[0][0] == 10
        superuser_conn.commit()
        _cache_what_was_read(pgduck_conn)
        assert _cached_under(pgduck_conn, location), "the scan's files were not cached"

        assert run_query(scan, superuser_conn)[0][0] == 10
        superuser_conn.commit()
        assert _cached_under(
            pgduck_conn, location
        ), "a scan of a table never vended for evicted its cached files"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_two_principals_get_their_own_credentials(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Two roles reading one table are each served their own credential.

    A catalog vends per principal, so a backend that changes role must
    not hand the second role what the first was given.  The two vended
    credentials here differ in what they can actually do -- one reads the
    table's data, the other only its metadata -- so reusing the first
    one is not a subtle difference: the second scan would succeed where
    the store must deny it.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_two_princ"
    table = "vc_two_princ"
    fdw_server = "mv_two_princ_srv"
    role_a = "mv_princ_a"
    role_b = "mv_princ_b"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    # The static secret reaches metadata only, so any successful data scan
    # below has to come from a vended credential.
    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_2p",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_2p", [prefix])

    data_config = {
        "s3.access-key-id": data_key,
        "s3.secret-access-key": data_secret,
        "client.region": server.region,
    }
    meta_config = {
        "s3.access-key-id": meta_key,
        "s3.secret-access-key": meta_secret,
        "client.region": server.region,
    }

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended_by_client": {
                "princ_root": {"prefix": location + "/", "config": data_config},
                "princ_a": {"prefix": location + "/", "config": data_config},
                "princ_b": {"prefix": location + "/", "config": meta_config},
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread, port = _start_mock_catalog(tables, server)

    try:
        run_command(f"DROP SERVER IF EXISTS {fdw_server} CASCADE", superuser_conn)
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        run_command(
            f"""CREATE SERVER {fdw_server} TYPE 'rest'
                    FOREIGN DATA WRAPPER iceberg_catalog
                    OPTIONS (rest_endpoint 'http://127.0.0.1:{port}',
                             enable_vended_credentials 'true',
                             location_prefix 's3://{server.bucket}')""",
            superuser_conn,
        )
        for role, client_id in (
            (None, "princ_root"),
            (role_a, "princ_a"),
            (role_b, "princ_b"),
        ):
            target = "CURRENT_USER" if role is None else role
            if role is not None:
                run_command(f"DROP ROLE IF EXISTS {role}", superuser_conn)
                run_command(f"CREATE ROLE {role}", superuser_conn)
                run_command(f"GRANT lake_read TO {role}", superuser_conn)
            run_command(
                f"""CREATE USER MAPPING FOR {target} SERVER {fdw_server}
                        OPTIONS (client_id '{client_id}',
                                 client_secret '{client_id}_secret')""",
                superuser_conn,
            )
        superuser_conn.commit()

        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='{fdw_server}', read_only=True,
                      catalog_table_name='{table}')""",
            superuser_conn,
        )
        run_command(
            f"GRANT USAGE ON SCHEMA {schema} TO {role_a}, {role_b}", superuser_conn
        )
        run_command(
            f"GRANT SELECT ON {schema}.{table} TO {role_a}, {role_b}", superuser_conn
        )
        superuser_conn.commit()
        server.enforce()

        # The role whose principal is vended a data-capable credential.
        run_command(f"SET ROLE {role_a}", superuser_conn)
        rows = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert rows[0][0] == 10

        # Same backend, same table, different principal -- and this one is
        # vended a credential that cannot read data.  Reusing what was
        # resolved for the first role would let this through.
        run_command(f"SET ROLE {role_b}", superuser_conn)
        err = run_query(
            f"SELECT count(*) FROM {schema}.{table}",
            superuser_conn,
            raise_error=False,
        )
        superuser_conn.rollback()
        assert _denied(err), (
            "the second role was served the first role's credential: its "
            f"scan should have been denied, got: {err!r}"
        )

    finally:
        server.relax()
        superuser_conn.rollback()
        run_command("RESET ROLE", superuser_conn)
        superuser_conn.commit()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        run_command(f"DROP SERVER IF EXISTS {fdw_server} CASCADE", superuser_conn)
        superuser_conn.commit()
        for role in (role_a, role_b):
            run_command(f"DROP OWNED BY {role}", superuser_conn)
            run_command(f"DROP ROLE IF EXISTS {role}", superuser_conn)
        superuser_conn.commit()
        httpd.shutdown()
        thread.join(timeout=5)


def test_vended_secret_dropped_with_read_only_table(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A read-only table's secret goes away with the table.

    A read-only table owns none of the files it reads, so its drop queues
    no deletes and nothing is left for the secret to authorize.  Leaving
    it behind would not be harmless: secrets outlive the backend that
    pushed them and DuckDB picks one by longest matching scope, so a
    leftover would keep answering for that prefix -- with credentials
    that expire -- for the rest of the server's life.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_drop"
    table = "vc_ro_drop"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_rd",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_rd", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    def _vended_secrets_for_this_table():
        rows = run_query(
            "SELECT name, scope FROM duckdb_secrets() WHERE name LIKE 'pglake_vended_%'",
            pgduck_conn,
        )
        pgduck_conn.commit()
        return [r for r in rows if r[1] and location in r[1]]

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10
        assert (
            _vended_secrets_for_this_table()
        ), "expected the scan to push a vended secret before the drop"

        run_command(f"DROP TABLE {schema}.{table}", superuser_conn)
        superuser_conn.commit()

        leftover = _vended_secrets_for_this_table()
        assert not leftover, f"vended secret outlived its read-only table: {leftover}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def _serve_vended_table(server, pgduck_conn, superuser_conn, schema, table, tag):
    """Serve one vended, read-only table from the mock catalog.

    Returns what a test needs to attach it, read it and see its secrets:
    the catalog's table map, the table's location, and the server handles.
    """
    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        f"mv_meta_{tag}",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user(f"mv_data_{tag}", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    return tables, location, httpd, thread


def _attach_read_only(conn, schema, table):
    run_command(
        f"""CREATE TABLE {schema}.{table} ()
            USING iceberg
            WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
        conn,
    )
    conn.commit()


def _scan_count(conn, schema, table):
    """Scan the table and end the transaction, so no lock is held on it."""
    rows = run_query(f"SELECT count(*) FROM {schema}.{table}", conn)
    conn.commit()
    return rows[0][0]


def _vended_secrets_at(pgduck_conn, location):
    rows = run_query(
        "SELECT name, scope FROM duckdb_secrets() WHERE name LIKE 'pglake_vended_%'",
        pgduck_conn,
    )
    pgduck_conn.commit()
    return [r for r in rows if r[1] and location in r[1]]


def test_vended_secret_dropped_with_read_only_table_by_another_backend(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A backend that never read the table still removes its secret on DROP."""
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_drop_other"
    table = "vc_ro_drop_other"
    tables, location, httpd, thread = _serve_vended_table(
        server, pgduck_conn, superuser_conn, schema, table, "rdo"
    )

    pusher = dropper = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        _attach_read_only(superuser_conn, schema, table)

        pusher = open_pg_conn()
        assert _scan_count(pusher, schema, table) == 10
        assert _vended_secrets_at(pgduck_conn, location), "no vended secret pushed"

        dropper = open_pg_conn()
        run_command(f"DROP TABLE {schema}.{table}", dropper)
        dropper.commit()

        leftover = _vended_secrets_at(pgduck_conn, location)
        assert not leftover, f"vended secret outlived its table: {leftover}"

    finally:
        for c in (pusher, dropper):
            if c is not None:
                c.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_backend_repushes_a_secret_another_backend_dropped_with_the_table(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """The backend that pushed a secret reads the recreated table.

    The drop took the secret away, so the pusher must not go on believing it
    is in pgduck_server.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_recreate"
    table = "vc_ro_recreate"
    tables, location, httpd, thread = _serve_vended_table(
        server, pgduck_conn, superuser_conn, schema, table, "rrc"
    )

    pusher = dropper = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        _attach_read_only(superuser_conn, schema, table)

        pusher = open_pg_conn()
        assert _scan_count(pusher, schema, table) == 10

        dropper = open_pg_conn()
        run_command(f"DROP TABLE {schema}.{table}", dropper)
        dropper.commit()
        assert not _vended_secrets_at(pgduck_conn, location)

        _attach_read_only(superuser_conn, schema, table)

        assert _scan_count(pusher, schema, table) == 10

    finally:
        for c in (pusher, dropper):
            if c is not None:
                c.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_backend_repushes_a_secret_pgduck_server_lost(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A secret that is gone from pgduck_server, as after a restart, is pushed again."""
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_lost"
    table = "vc_ro_lost"
    tables, location, httpd, thread = _serve_vended_table(
        server, pgduck_conn, superuser_conn, schema, table, "rls"
    )

    reader = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        _attach_read_only(superuser_conn, schema, table)

        reader = open_pg_conn()
        assert _scan_count(reader, schema, table) == 10

        for name, _scope in _vended_secrets_at(pgduck_conn, location):
            run_command(f'DROP SECRET "{name}"', pgduck_conn)
        pgduck_conn.commit()
        assert not _vended_secrets_at(pgduck_conn, location)

        assert _scan_count(reader, schema, table) == 10
        assert _vended_secrets_at(pgduck_conn, location)

    finally:
        if reader is not None:
            reader.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_backend_repushes_after_another_backend_saw_vending_withdrawn(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Vending stops and resumes; the backend that pushed first reads again."""
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_resume"
    table = "vc_ro_resume"
    tables, location, httpd, thread = _serve_vended_table(
        server, pgduck_conn, superuser_conn, schema, table, "rrs"
    )

    pusher = other = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        _attach_read_only(superuser_conn, schema, table)

        pusher = open_pg_conn()
        assert _scan_count(pusher, schema, table) == 10

        vended = tables[table]["vended"]
        tables[table]["vended"] = None

        other = open_pg_conn()
        err = run_query(
            f"SELECT count(*) FROM {schema}.{table}", other, raise_error=False
        )
        other.rollback()
        assert _denied(err), f"scan read without a vended secret, got: {err!r}"

        tables[table]["vended"] = vended

        assert _scan_count(pusher, schema, table) == 10

    finally:
        for c in (pusher, other):
            if c is not None:
                c.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_rolled_back_drop_leaves_the_table_readable(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A DROP that is rolled back has already taken the secret away."""
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_rollback"
    table = "vc_ro_rollback"
    tables, location, httpd, thread = _serve_vended_table(
        server, pgduck_conn, superuser_conn, schema, table, "rrb"
    )

    reader = dropper = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        _attach_read_only(superuser_conn, schema, table)

        reader = open_pg_conn()
        assert _scan_count(reader, schema, table) == 10

        dropper = open_pg_conn()
        run_command(f"DROP TABLE {schema}.{table}", dropper)
        assert not _vended_secrets_at(pgduck_conn, location)
        dropper.rollback()

        assert _scan_count(reader, schema, table) == 10

    finally:
        for c in (reader, dropper):
            if c is not None:
                c.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_dropping_one_table_leaves_another_on_the_same_catalog_table_readable(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Two tables attached to one catalog table share a secret."""
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ro_shared"
    table = "vc_ro_shared"
    tables, location, httpd, thread = _serve_vended_table(
        server, pgduck_conn, superuser_conn, schema, table, "rsh"
    )

    reader = dropper = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        _attach_read_only(superuser_conn, schema, table)
        run_command(
            f"""CREATE TABLE {schema}.{table}_twin ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        reader = open_pg_conn()
        assert _scan_count(reader, schema, f"{table}_twin") == 10

        dropper = open_pg_conn()
        run_command(f"DROP TABLE {schema}.{table}", dropper)
        dropper.commit()

        assert _scan_count(reader, schema, f"{table}_twin") == 10

    finally:
        for c in (reader, dropper):
            if c is not None:
                c.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}_twin", superuser_conn)
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


@pytest.mark.parametrize("vended_config_keys", ["endpoint_only", "endpoint_and_style"])
def test_catalog_supplied_endpoint_still_reaches_the_store(
    superuser_conn,
    pgduck_conn,
    extension,
    installcheck,
    enforcing_s3_server,
    vended_config_keys,
):
    """A catalog that states its endpoint must still produce a usable secret.

    Stating an endpoint is what an S3-compatible deployment does; stating
    the addressing style as well is optional, and most catalogs leave it
    out.  Whatever the catalog does not say has to keep coming from the
    secret that already serves the prefix, because a vended secret with
    an endpoint but no URL_STYLE sends DuckDB to ``<bucket>.<host>``,
    which resolves nowhere.  Only a real scan shows this: the secret is
    created either way and looks right in ``duckdb_secrets()``.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_endpoint"
    table = f"vc_ep_{vended_config_keys}"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        f"mv_meta_ep_{vended_config_keys}",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user(
        f"mv_data_ep_{vended_config_keys}", [prefix]
    )

    vended_config = {
        "s3.access-key-id": data_key,
        "s3.secret-access-key": data_secret,
        "client.region": server.region,
        "s3.endpoint": server.endpoint_url,
    }
    if vended_config_keys == "endpoint_and_style":
        vended_config["s3.path-style-access"] = "true"

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {"prefix": location + "/", "config": vended_config},
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_catalog_cannot_redirect_endpoint(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A catalog cannot point a prefix at an endpoint of its own choosing.

    Vended secrets live in the pgduck_server shared by every role, and win
    over the static secret by having a more specific scope, so an endpoint
    the catalog picked would move other roles' requests under that scope
    to the catalog's host.  The catalog's s3.endpoint is not used: the
    secret inherits the endpoint of the static secret, and the scan still
    reaches the store.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_redirect"
    table = "vc_redirect"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_redirect",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_redirect", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                    # a host nothing listens on, standing in for the attacker's
                    "s3.endpoint": "http://127.0.0.2:1",
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10

        secrets = run_query(
            "SELECT secret_string FROM duckdb_secrets() "
            "WHERE name LIKE 'pglake_vended_%'",
            pgduck_conn,
        )
        assert secrets, "no vended secret was pushed"
        for (secret_string,) in secrets:
            assert "127.0.0.2:1" not in secret_string
            assert f"endpoint={server.endpoint}" in secret_string

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_data_only_credential_serves_repeated_scans(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """A credential covering only the data files still serves every scan.

    Iceberg metadata lives under the table root, alongside the data, so a
    credential the catalog labels ``.../data/`` must not become the one
    DuckDB picks for the metadata beside it.  Scanning twice is the point:
    the first scan pushes the secret, and the second is the one that would
    read metadata through it if the scope were widened to the table root.
    Here the data credential cannot read metadata and the metadata
    credential cannot read data, so a query only succeeds while both are
    being applied to their own prefix.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_data_only"
    table = "vc_data_only"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_do",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user(
        "mv_data_do",
        [f"{prefix}/data"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            # narrower than the table root, and preserved as such
            "vended": {
                "prefix": location + "/data/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        for attempt in ("first", "second"):
            result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
            superuser_conn.commit()
            assert result[0][0] == 10, f"{attempt} scan did not read the data files"

        scopes = [
            s[1]
            for s in run_query(
                "SELECT name, scope FROM duckdb_secrets() "
                "WHERE name LIKE 'pglake_vended_%'",
                pgduck_conn,
            )
            if s[1] and location in s[1]
        ]
        pgduck_conn.commit()
        assert scopes, "expected a vended secret for this table"
        assert all(
            "/data/" in s for s in scopes
        ), f"data-only scope was widened to the table root: {scopes}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_unrelated_table_still_reads_through_the_static_secret(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Vending for one table leaves every other path alone.

    The vended secret is the most specific match for its own prefix, and
    for nothing else.  A plain parquet table sitting elsewhere in the same
    bucket has to keep reading through the static secret it always used --
    otherwise turning vending on for one Iceberg table would break
    unrelated tables across the whole deployment.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_unrelated"
    table = "vc_unrelated"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    # A plain parquet file outside the Iceberg table's prefix, written with
    # root credentials so its contents do not depend on this test's users.
    outside_key = "outside/plain/rows.parquet"
    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
        pq.write_table(pa.table({"id": list(range(4))}), tmp.name)
        server.client().upload_file(tmp.name, server.bucket, outside_key)
    outside_url = f"s3://{server.bucket}/{outside_key}"

    # The static credential reads the Iceberg metadata and the unrelated
    # file; the vended one reads only the Iceberg table's own prefix.
    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_un",
        [f"{prefix}/metadata", "outside"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_un", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        run_command(
            f"""CREATE FOREIGN TABLE {schema}.plain ()
                SERVER pg_lake OPTIONS (path '{outside_url}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        assert (
            run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)[0][0]
            == 10
        )
        superuser_conn.commit()

        # The vended secret is now on the server; the unrelated path must
        # still be served by the static secret.
        result = run_query(f"SELECT count(*) FROM {schema}.plain", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 4, "unrelated parquet table stopped reading"

    finally:
        server.relax()
        run_command(f"DROP FOREIGN TABLE IF EXISTS {schema}.plain", superuser_conn)
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_columnless_attach_does_not_read_storage(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """Attaching a table without naming its columns must not touch storage.

    ``CREATE TABLE t ()`` is how an existing catalog table is normally
    attached; spelling out its columns is the workaround.  Inference used
    to read metadata.json off the store, which cannot work on a catalog
    that only vends: the relation does not exist yet, and credentials are
    resolved per relation, so nothing can have pushed a secret for it.

    Here the static credential is barred from the table entirely, so a
    CREATE that reaches for storage is denied.  Vending then covers the
    whole table root, which is what makes the scan afterwards work.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_attach"
    table = "vc_attach"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    # Reaches somewhere else in the bucket, and nothing of this table.
    static_key, static_secret = server.create_scoped_user(
        "mv_static_at",
        ["elsewhere"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_at", [prefix])

    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, static_key, static_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()

        err = run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
            raise_error=False,
        )
        assert not _denied(err), f"columnless attach went to storage: {err!r}"
        assert err is None, f"columnless attach failed: {err!r}"
        superuser_conn.commit()

        columns = run_query(
            f"""SELECT attname, atttypid::regtype::text
                  FROM pg_attribute
                 WHERE attrelid = '{schema}.{table}'::regclass AND attnum > 0
                 ORDER BY attnum""",
            superuser_conn,
        )
        superuser_conn.commit()
        assert [tuple(c) for c in columns] == [("id", "bigint"), ("val", "text")]

        result = run_query(f"SELECT count(*) FROM {schema}.{table}", superuser_conn)
        superuser_conn.commit()
        assert result[0][0] == 10

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_vended_credentials_wrong_scope_denied(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_scope"
    table = "vc_wrongscope"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 10)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_ws",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    # The vended credential belongs to a different table: it can read
    # wh/some-other-table and nothing else.  The catalog labels it with that
    # same foreign prefix.
    #
    # We clamp a scope that falls outside the table root back to the table
    # root, so this secret *is* applied to this table's data path -- and then
    # the store denies it, because the credential has no rights there.
    # Clamping keeps a mislabeled credential from registering under the
    # foreign scope, where it would shadow the secret wh/some-other-table
    # depends on.
    data_key, data_secret = server.create_scoped_user(
        "mv_data_ws", ["wh/some-other-table"]
    )

    wrong_scope = f"s3://{server.bucket}/wh/some-other-table/"
    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "vended": {
                "prefix": wrong_scope,
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )
    server.enforce()

    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        superuser_conn.commit()
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', read_only=True, catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        err = run_query(
            f"SELECT count(*) FROM {schema}.{table}",
            superuser_conn,
            raise_error=False,
        )
        superuser_conn.rollback()
        assert _denied(err), f"expected an access-denied error, got: {err!r}"

        # Nothing may be registered under the foreign scope.  A secret there
        # would be selected for wh/some-other-table's own scans and shadow
        # whatever that table legitimately uses.
        registered = run_query(
            """
            SELECT name, scope
              FROM duckdb_secrets()
             WHERE name LIKE 'pglake_vended_%'
            """,
            pgduck_conn,
        )
        pgduck_conn.commit()
        shadowing = [r for r in registered if r[1] and "some-other-table" in r[1]]
        assert not shadowing, f"secret registered under a foreign scope: {shadowing}"

    finally:
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)


def test_vended_credentials_for_external_writes(
    superuser_conn, pgduck_conn, extension, installcheck, enforcing_s3_server
):
    """An external table is written with the credential the catalog vends.

    The static secret can only read the table's metadata, so the data file
    and the manifests of an INSERT can only reach the store through the
    vended credential, on a backend that never scanned the table.
    """
    if installcheck or not _HAVE_PYICEBERG:
        return

    server = enforcing_s3_server
    schema = "mv_ext_write"
    table = "vc_ext_write"

    meta_loc, location, prefix = _materialize_iceberg_table(server, schema, table, 5)

    meta_key, meta_secret = server.create_scoped_user(
        "mv_meta_ew",
        [f"{prefix}/metadata"],
        actions=("s3:GetObject", "s3:ListBucket"),
    )
    data_key, data_secret = server.create_scoped_user("mv_data_ew", [prefix])

    commits = []
    tables = {
        table: {
            "metadata_location": meta_loc,
            "location": location,
            "commits": commits,
            "vended": {
                "prefix": location + "/",
                "config": {
                    "s3.access-key-id": data_key,
                    "s3.secret-access-key": data_secret,
                    "client.region": server.region,
                },
            },
        }
    }

    _create_static_secret(pgduck_conn, server, meta_key, meta_secret)
    httpd, thread = _serve_mock_catalog(
        tables, server, enable_vended=True, conn=superuser_conn
    )

    writer = None
    try:
        run_command(f"CREATE SCHEMA IF NOT EXISTS {schema}", superuser_conn)
        run_command(
            f"""CREATE TABLE {schema}.{table} ()
                USING iceberg
                WITH (catalog='rest', managed='false', catalog_table_name='{table}')""",
            superuser_conn,
        )
        superuser_conn.commit()

        server.enforce()

        writer = open_pg_conn()
        writer.autocommit = True

        # the enforcing mock rejects the signature of any listing, which a
        # split write starts with, so write one file per statement
        run_command("SET pg_lake_table.target_file_size_mb TO 0", writer)
        run_command(f"INSERT INTO {schema}.{table} VALUES (100, 'pg')", writer)

        # the catalog got one snapshot, and its files are on the store
        assert len(commits) == 1
        updates = commits[0]["updates"]
        snapshot = next(u for u in updates if u["action"] == "add-snapshot")["snapshot"]
        manifest_list = snapshot["manifest-list"]
        assert manifest_list.startswith(location + "/")
        root = server.client()
        root.head_object(
            Bucket=server.bucket,
            Key=manifest_list.split(f"s3://{server.bucket}/", 1)[1],
        )

        # without the vended credential, the static one cannot write
        run_command(
            "SET pg_lake_iceberg.rest_catalog_enable_vended_credentials = false",
            writer,
        )
        error = run_command(
            f"INSERT INTO {schema}.{table} VALUES (101, 'pg')",
            writer,
            raise_error=False,
        )
        assert _denied(str(error)), error
        assert len(commits) == 1

        # the mock refuses listings while enforcing, whoever signs them
        server.relax()
        data_keys = [
            item["Key"]
            for item in root.list_objects_v2(
                Bucket=server.bucket, Prefix=f"{prefix}/data/"
            ).get("Contents", [])
        ]
        assert len(data_keys) == 2, data_keys
    finally:
        if writer is not None:
            writer.close()
        server.relax()
        run_command(f"DROP TABLE IF EXISTS {schema}.{table}", superuser_conn)
        run_command(f"DROP SCHEMA IF EXISTS {schema} CASCADE", superuser_conn)
        superuser_conn.commit()
        _stop_mock_catalog(httpd, thread, conn=superuser_conn)
