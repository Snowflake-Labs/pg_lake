import socket
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer

import pytest
from utils_pytest import *

CACHE_FILE_PREFIX = "pgl-cache."

# 1000 bytes that are not valid UTF-8, so a wrong offset shows up in the hex
BLOB_CONTENT = bytes(range(256)) * 3 + bytes(range(232))


def read_blob_range(url, offset, length, pgduck_conn):
    result = run_query(
        f"SELECT hex(content) AS content, size "
        f"FROM pg_lake_read_blob_range('{url}', {offset}, {length})",
        pgduck_conn,
    )
    assert len(result) == 1
    return bytes.fromhex(result[0]["content"]), int(result[0]["size"])


def test_read_blob_range(s3, pgduck_conn):
    key = "test_read_blob_range/data.bin"
    url = f"s3://{TEST_BUCKET}/{key}"
    s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=BLOB_CONTENT)

    # size describes the whole object, not the range
    assert read_blob_range(url, 100, 50, pgduck_conn) == (BLOB_CONTENT[100:150], 1000)
    assert read_blob_range(url, 0, 1000, pgduck_conn) == (BLOB_CONTENT, 1000)
    assert read_blob_range(url, 999, 1, pgduck_conn) == (BLOB_CONTENT[999:], 1000)
    assert read_blob_range(url, 100, 0, pgduck_conn) == (b"", 1000)

    # a range past the end returns the shorter tail, or nothing
    assert read_blob_range(url, 990, 50, pgduck_conn) == (BLOB_CONTENT[990:], 1000)
    assert read_blob_range(url, 1000, 10, pgduck_conn) == (b"", 1000)
    assert read_blob_range(url, 5000, 10, pgduck_conn) == (b"", 1000)

    result = run_query(
        f"SELECT filename, last_modified IS NOT NULL AS has_time "
        f"FROM pg_lake_read_blob_range('{url}', 0, 1)",
        pgduck_conn,
    )
    assert result[0]["filename"] == url
    assert result[0]["has_time"]

    for offset, length in [(-1, 10), (0, -1), ("NULL", 10), (0, "NULL")]:
        error = run_query(
            f"SELECT * FROM pg_lake_read_blob_range('{url}', {offset}, {length})",
            pgduck_conn,
            raise_error=False,
        )
        assert isinstance(error, str), f"range ({offset}, {length}) did not fail"
        pgduck_conn.rollback()

    error = run_query(
        f"SELECT * FROM pg_lake_read_blob_range('s3://{TEST_BUCKET}/test_read_blob_range/missing.bin', 0, 10)",
        pgduck_conn,
        raise_error=False,
    )
    assert isinstance(error, str), "reading a missing object did not fail"
    pgduck_conn.rollback()


def test_read_text_range(s3, pgduck_conn):
    key = "test_read_text_range/data.txt"
    url = f"s3://{TEST_BUCKET}/{key}"
    text = "header|wörd|footer"
    s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=text.encode("utf-8"))

    result = run_query(
        f"SELECT content, size FROM pg_lake_read_text_range('{url}', 7, 5)",
        pgduck_conn,
    )
    assert result[0]["content"] == "wörd"
    assert int(result[0]["size"]) == len(text.encode("utf-8"))

    # ö is 2 bytes at offset 8, so a range ending at offset 9 splits it
    error = run_query(
        f"SELECT content FROM pg_lake_read_text_range('{url}', 7, 2)",
        pgduck_conn,
        raise_error=False,
    )
    assert isinstance(error, str), "a range that splits a character did not fail"
    assert "UTF-8" in error, error
    pgduck_conn.rollback()


def test_read_range_does_not_cache(s3, pgduck_conn):
    """A ranged read of an uncached object must not queue the whole object for
    caching, since the cache would download all of it to serve a small range."""
    key = "test_read_range_does_not_cache/data.bin"
    url = f"s3://{TEST_BUCKET}/{key}"
    cached_path = Path(
        f"{server_params.PGDUCK_CACHE_DIR}/s3/{TEST_BUCKET}"
        f"/test_read_range_does_not_cache/{CACHE_FILE_PREFIX}data.bin"
    )
    s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=BLOB_CONTENT)

    assert read_blob_range(url, 100, 50, pgduck_conn) == (BLOB_CONTENT[100:150], 1000)

    # A budget far above the cache contents, so this only adds candidates
    results = run_query(
        f"SELECT * FROM pg_lake_manage_cache(21474836480) WHERE url = '{url}'",
        pgduck_conn,
    )
    assert len(results) == 0, f"ranged read made the object a cache candidate"
    assert not cached_path.exists()

    # read_blob does queue it, which shows the check above can fail
    run_query(f"SELECT octet_length(content) FROM read_blob('{url}')", pgduck_conn)
    results = run_query(
        f"SELECT action FROM pg_lake_manage_cache(21474836480) WHERE url = '{url}'",
        pgduck_conn,
    )
    assert len(results) == 1 and results[0]["action"] == "added"
    assert cached_path.exists()

    run_query(f"CALL pg_lake_uncache_file('{url}');", pgduck_conn)
    pgduck_conn.rollback()


def test_read_range_uses_cache(s3, pgduck_conn):
    """A ranged read of a cached object is served from the cached copy."""
    key = "test_read_range_uses_cache/data.bin"
    url = f"s3://{TEST_BUCKET}/{key}"
    cached_path = Path(
        f"{server_params.PGDUCK_CACHE_DIR}/s3/{TEST_BUCKET}"
        f"/test_read_range_uses_cache/{CACHE_FILE_PREFIX}data.bin"
    )
    s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=BLOB_CONTENT)

    run_command(f"CALL pg_lake_cache_file('{url}');", pgduck_conn)
    assert cached_path.is_file(), "file was not cached, nothing to exercise"

    # make the cached copy differ from the object, to tell where a read went
    cached_content = bytes(reversed(BLOB_CONTENT))
    cached_path.write_bytes(cached_content)

    try:
        assert read_blob_range(url, 100, 50, pgduck_conn) == (
            cached_content[100:150],
            1000,
        )

        # the nocache prefix still reads the object itself
        assert read_blob_range(f"nocache{url}", 100, 50, pgduck_conn) == (
            BLOB_CONTENT[100:150],
            1000,
        )
    finally:
        run_query(f"CALL pg_lake_uncache_file('{url}');", pgduck_conn)
        pgduck_conn.rollback()


@pytest.fixture
def range_http_server():
    """Serve BLOB_CONTENT with range support and record each GET's Range."""

    ranges = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(BLOB_CONTENT)))
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            range_header = self.headers.get("Range")
            ranges.append(range_header)

            if range_header is None:
                body = BLOB_CONTENT
                self.send_response(200)
            else:
                first, last = range_header.removeprefix("bytes=").split("-")
                body = BLOB_CONTENT[int(first) : int(last) + 1]
                self.send_response(206)
                self.send_header(
                    "Content-Range",
                    f"bytes {first}-{int(first) + len(body) - 1}/{len(BLOB_CONTENT)}",
                )

            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    server = HTTPServer(("127.0.0.1", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    yield port, ranges

    server.shutdown()
    server.server_close()
    thread.join(timeout=10)


def test_read_range_sends_one_range_get(range_http_server, pgduck_conn):
    port, ranges = range_http_server
    url = f"http://127.0.0.1:{port}/data.bin"

    assert read_blob_range(url, 100, 50, pgduck_conn) == (BLOB_CONTENT[100:150], 1000)
    assert ranges == ["bytes=100-149"]

    # the end of the request is clamped to the end of the object
    ranges.clear()
    assert read_blob_range(url, 990, 50, pgduck_conn) == (BLOB_CONTENT[990:], 1000)
    assert ranges == ["bytes=990-999"]

    # an empty range needs no GET at all
    ranges.clear()
    assert read_blob_range(url, 2000, 50, pgduck_conn) == (b"", 1000)
    assert ranges == []

    pgduck_conn.rollback()


class VersionedObjects:
    """Objects with versions, ETags and version ids, served over HTTP and as a
    path-style S3 endpoint. Every request is recorded as (method, path, query,
    Range), so a test can tell which requests a read sent."""

    def __init__(self):
        self.objects = {}
        self.requests = []
        self.send_version_id = True

    def put(self, path, content):
        versions = self.objects.setdefault(path, [])
        version = {
            "content": content,
            "etag": f'"etag-{len(versions) + 1}-{path.replace("/", "-")}"',
            "version_id": f"v{len(versions) + 1}",
        }
        versions.append(version)
        return version


@pytest.fixture
def versioned_server():
    objects = VersionedObjects()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _find(self):
            path, _, query = self.path.partition("?")
            params = dict(p.partition("=")[::2] for p in query.split("&") if p)
            objects.requests.append(
                (self.command, path, params, self.headers.get("Range"))
            )

            versions = objects.objects.get(path)
            if not versions:
                return None
            if "versionId" in params:
                return next(
                    (v for v in versions if v["version_id"] == params["versionId"]),
                    None,
                )
            return versions[-1]

        def _headers(self, version, length):
            self.send_header("Content-Length", str(length))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", version["etag"])
            self.send_header("Last-Modified", "Mon, 30 Nov 2026 12:00:00 GMT")
            if objects.send_version_id:
                self.send_header("x-amz-version-id", version["version_id"])

        def _not_found(self):
            body = b"<Error><Code>NoSuchKey</Code></Error>"
            self.send_response(404)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_HEAD(self):
            version = self._find()
            if version is None:
                return self._not_found()
            self.send_response(200)
            self._headers(version, len(version["content"]))
            self.end_headers()

        def do_GET(self):
            version = self._find()
            if version is None:
                return self._not_found()

            content = version["content"]
            range_header = self.headers.get("Range")
            if range_header is None:
                self.send_response(200)
                body = content
            else:
                first, last = range_header.removeprefix("bytes=").split("-")
                body = content[int(first) : int(last) + 1]
                self.send_response(206)
                self.send_header(
                    "Content-Range",
                    f"bytes {first}-{int(first) + len(body) - 1}/{len(content)}",
                )
            self._headers(version, len(body))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    yield server.server_port, objects

    server.shutdown()
    server.server_close()
    thread.join(timeout=10)


PINNED_BUCKET = "pinned-range-bucket"


@pytest.fixture
def pinned_s3(versioned_server, pgduck_conn):
    """versioned_server as the S3 endpoint of PINNED_BUCKET."""
    port, objects = versioned_server

    run_command(
        f"""
        CREATE OR REPLACE SECRET pinned_range_endpoint (
            TYPE S3,
            KEY_ID 'AKIAIOSFODNN7EXAMPLE',
            SECRET 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
            SCOPE 's3://{PINNED_BUCKET}',
            ENDPOINT '127.0.0.1:{port}',
            USE_SSL false,
            URL_STYLE 'path'
        )
        """,
        pgduck_conn,
    )
    pgduck_conn.commit()

    yield objects

    run_command("DROP SECRET IF EXISTS pinned_range_endpoint", pgduck_conn)
    pgduck_conn.commit()


def pinned_read(url, offset, length, pgduck_conn, raise_error=True, **pins):
    """pg_lake_read_blob_range with named parameters; returns the row, or the
    error when raise_error is False."""
    named = "".join(
        (
            f", {name} := {value}"
            if name == "size" or value == "NULL"
            else f", {name} := '{value}'"
        )
        for name, value in pins.items()
    )
    result = run_query(
        f"SELECT hex(content) AS content, size, last_modified "
        f"FROM pg_lake_read_blob_range('{url}', {offset}, {length}{named})",
        pgduck_conn,
        raise_error=raise_error,
    )
    if isinstance(result, str):
        pgduck_conn.rollback()
        return result
    assert len(result) == 1
    row = result[0]
    return bytes.fromhex(row["content"]), int(row["size"]), row["last_modified"]


@pytest.mark.parametrize("scheme", ["s3", "http"])
def test_pinned_read_sends_one_get_and_no_head(
    scheme, versioned_server, pinned_s3, pgduck_conn
):
    """Given the size and an ETag or a version id, a read is one ranged GET,
    with no HEAD before it."""
    port, objects = versioned_server
    path = f"/{PINNED_BUCKET}/no_head/{scheme}.bin"
    version = objects.put(path, BLOB_CONTENT)
    url = f"s3:/{path}" if scheme == "s3" else f"http://127.0.0.1:{port}{path}"

    objects.requests.clear()
    content, size, last_modified = pinned_read(
        url, 100, 50, pgduck_conn, size=150, etag=version["etag"]
    )
    assert content == BLOB_CONTENT[100:150]
    # the given size, since no HEAD asked for the real one
    assert size == 150
    assert last_modified is None
    assert objects.requests == [("GET", path, {}, "bytes=100-149")]

    # a version id alone pins the read too
    objects.requests.clear()
    content, _, _ = pinned_read(
        url, 0, 10, pgduck_conn, size=1000, version_id=version["version_id"]
    )
    assert content == BLOB_CONTENT[:10]
    expected_query = {"versionId": "v1"} if scheme == "s3" else {}
    assert objects.requests == [("GET", path, expected_query, "bytes=0-9")]

    # an ETag without quotes matches as well, and both pins can be given
    objects.requests.clear()
    content, _, _ = pinned_read(
        url,
        990,
        10,
        pgduck_conn,
        size=1000,
        etag=version["etag"].strip('"'),
        version_id=version["version_id"],
    )
    assert content == BLOB_CONTENT[990:]
    assert len(objects.requests) == 1 and objects.requests[0][0] == "GET"

    pgduck_conn.rollback()


@pytest.mark.parametrize("scheme", ["s3", "http"])
def test_pinned_read_fails_on_etag_mismatch(
    scheme, versioned_server, pinned_s3, pgduck_conn
):
    port, objects = versioned_server
    path = f"/{PINNED_BUCKET}/etag_mismatch/{scheme}.bin"
    old = objects.put(path, BLOB_CONTENT)
    objects.put(path, bytes(reversed(BLOB_CONTENT)))
    url = f"s3:/{path}" if scheme == "s3" else f"http://127.0.0.1:{port}{path}"

    # httpfs retries a mismatch like any failed request; count one attempt
    run_command("SET http_retries = 0", pgduck_conn)

    try:
        objects.requests.clear()
        error = pinned_read(
            url, 100, 50, pgduck_conn, raise_error=False, size=150, etag=old["etag"]
        )
        assert isinstance(error, str), "a replaced object was read"
        # pg_hydrate looks for this part of httpfs's message
        assert "and now it returned" in error, error
        # one GET, and no fallback to a download of the whole object
        assert objects.requests == [("GET", path, {}, "bytes=100-149")]

        # without the size, the read sends a HEAD and still checks the GET
        objects.requests.clear()
        error = pinned_read(
            url, 100, 50, pgduck_conn, raise_error=False, etag=old["etag"]
        )
        assert isinstance(error, str) and "and now it returned" in error, error
        assert [r[0] for r in objects.requests] == ["HEAD", "GET"]
    finally:
        run_command("RESET http_retries", pgduck_conn)


def test_pinned_read_s3_version(versioned_server, pinned_s3, pgduck_conn):
    """An S3 read sends the version id as versionId, so it reads that version
    after the object was replaced, and fails if the version is gone."""
    _, objects = versioned_server
    path = f"/{PINNED_BUCKET}/s3_version/data.bin"
    old = objects.put(path, BLOB_CONTENT)
    objects.put(path, bytes(reversed(BLOB_CONTENT)))
    url = f"s3:/{path}"

    content, _, _ = pinned_read(
        url, 100, 50, pgduck_conn, size=150, version_id=old["version_id"]
    )
    assert content == BLOB_CONTENT[100:150]

    # without the size, the HEAD sees the current version, whose ETag the
    # GET of the old one must not be checked against
    objects.requests.clear()
    content, _, _ = pinned_read(url, 100, 50, pgduck_conn, version_id=old["version_id"])
    assert content == BLOB_CONTENT[100:150]
    assert [r[0] for r in objects.requests] == ["HEAD", "GET"]
    assert objects.requests[1] == ("GET", path, {"versionId": "v1"}, "bytes=100-149")

    objects.requests.clear()
    error = pinned_read(
        url, 100, 50, pgduck_conn, raise_error=False, size=150, version_id="v9"
    )
    assert isinstance(error, str), "a missing version was read"
    assert "404" in error, error
    assert objects.requests == [("GET", path, {"versionId": "v9"}, "bytes=100-149")]


def test_pinned_read_http_version(versioned_server, pgduck_conn):
    """An http(s) read checks the x-amz-version-id of the response."""
    port, objects = versioned_server
    path = "/http_version/data.bin"
    old = objects.put(path, BLOB_CONTENT)
    url = f"http://127.0.0.1:{port}{path}"

    content, _, _ = pinned_read(
        url, 100, 50, pgduck_conn, size=150, version_id=old["version_id"]
    )
    assert content == BLOB_CONTENT[100:150]

    objects.put(path, bytes(reversed(BLOB_CONTENT)))
    objects.requests.clear()
    error = pinned_read(
        url, 100, 50, pgduck_conn, raise_error=False, size=150, version_id="v1"
    )
    assert isinstance(error, str), "a replaced version was read"
    assert "returned version 'v2', not version 'v1'" in error, error
    assert [r[0] for r in objects.requests] == ["GET"]

    # a response without a version id cannot show it is the pinned one
    objects.send_version_id = False
    error = pinned_read(
        url, 100, 50, pgduck_conn, raise_error=False, size=150, version_id="v2"
    )
    assert isinstance(error, str), "a read without a version id passed"
    assert "returned no x-amz-version-id" in error, error


def test_pinned_read_bypasses_cache(s3, pgduck_conn):
    """A pinned read goes to the object, never to a cached copy, which may hold
    another version. This runs against moto, with its own ETags."""
    key = "test_pinned_read_bypasses_cache/data.bin"
    url = f"s3://{TEST_BUCKET}/{key}"
    cached_path = Path(
        f"{server_params.PGDUCK_CACHE_DIR}/s3/{TEST_BUCKET}"
        f"/test_pinned_read_bypasses_cache/{CACHE_FILE_PREFIX}data.bin"
    )
    etag = s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=BLOB_CONTENT)["ETag"]

    run_command(f"CALL pg_lake_cache_file('{url}');", pgduck_conn)
    assert cached_path.is_file(), "file was not cached, nothing to exercise"
    cached_path.write_bytes(bytes(reversed(BLOB_CONTENT)))

    try:
        content, _, _ = pinned_read(url, 100, 50, pgduck_conn, size=1000, etag=etag)
        assert content == BLOB_CONTENT[100:150]

        # moto's ETag of a replaced object no longer matches
        s3.put_object(Bucket=TEST_BUCKET, Key=key, Body=b"replaced" * 200)
        error = pinned_read(
            url, 100, 50, pgduck_conn, raise_error=False, size=1000, etag=etag
        )
        assert isinstance(error, str) and "and now it returned" in error, error
    finally:
        run_query(f"CALL pg_lake_uncache_file('{url}');", pgduck_conn)
        pgduck_conn.rollback()


def test_pinned_read_text_range(versioned_server, pgduck_conn):
    port, objects = versioned_server
    text = "header|wörd|footer".encode("utf-8")
    version = objects.put("/text/data.txt", text)
    url = f"http://127.0.0.1:{port}/text/data.txt"

    objects.requests.clear()
    result = run_query(
        f"SELECT content FROM pg_lake_read_text_range('{url}', 7, 5, "
        f"size := {len(text)}, etag := '{version['etag']}')",
        pgduck_conn,
    )
    assert result[0]["content"] == "wörd"
    assert [r[0] for r in objects.requests] == ["GET"]


def test_pinned_read_arguments(versioned_server, pgduck_conn):
    port, objects = versioned_server
    objects.put("/arguments/data.bin", BLOB_CONTENT)
    url = f"http://127.0.0.1:{port}/arguments/data.bin"

    for pins, message in [
        ({"size": 1000}, "needs an etag or a version_id"),
        ({"size": 149, "etag": "x"}, "cannot be less than offset + length"),
        ({"size": 50, "etag": "x"}, "cannot be less than offset + length"),
        ({"size": -1, "etag": "x"}, "cannot be negative"),
    ]:
        error = pinned_read(url, 100, 50, pgduck_conn, raise_error=False, **pins)
        assert isinstance(error, str) and message in error, (pins, error)

    error = pinned_read(
        "/tmp/pinned_read_local.bin",
        0,
        10,
        pgduck_conn,
        raise_error=False,
        size=10,
        etag="x",
    )
    assert isinstance(error, str) and "need a remote URL" in error, error

    # NULL is the same as leaving a parameter out
    content, size, _ = pinned_read(url, 100, 50, pgduck_conn, size="NULL", etag="NULL")
    assert (content, size) == (BLOB_CONTENT[100:150], 1000)
