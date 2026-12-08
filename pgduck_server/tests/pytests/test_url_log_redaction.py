"""pgduck_server must not write the query string of a URL to its log.

Presigned URLs carry their signature in the query string, so a log line that
quotes such a URL, or a cache path built from one, would leak it.
"""

import re
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg2
import pytest
from utils_pytest import *


PGDUCK_UNIX_DOMAIN_PATH = "/tmp"
PGDUCK_PORT = 8263  # its own port, so a shared server cannot answer instead
TOKEN = "Signature-7f2c9e41b3"
BODY = b"1\n2\n3\n"


class Handler(BaseHTTPRequestHandler):
    """Serve BODY for every path, with Range support."""

    protocol_version = "HTTP/1.1"

    def _send(self, include_body):
        if self.path.startswith("/denied"):
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        body = BODY
        range_header = self.headers.get("Range")
        if range_header:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", range_header)
            start = int(match.group(1))
            end = int(match.group(2)) if match.group(2) else len(BODY) - 1
            body = BODY[start : end + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(BODY)}")
        else:
            self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
        self.send_header("ETag", '"abc"')
        self.end_headers()
        if include_body:
            self.wfile.write(body)

    def do_HEAD(self):
        self._send(False)

    def do_GET(self):
        self._send(True)

    def log_message(self, *args):
        pass


def test_cache_log_omits_url_query():
    http_server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=http_server.serve_forever, daemon=True)
    thread.start()

    url = f"http://127.0.0.1:{http_server.server_port}/data.csv?token={TOKEN}"

    try:
        with tempfile.TemporaryDirectory(dir="/tmp") as cache_dir:
            server = PgDuckServer(
                port=PGDUCK_PORT,
                cache_dir=cache_dir,
                need_output=True,
            )
            assert is_server_listening(server.socket_path)

            conn = psycopg2.connect(host=PGDUCK_UNIX_DOMAIN_PATH, port=PGDUCK_PORT)
            conn.autocommit = True

            run_command(f"CALL pg_lake_cache_file('{url}')", conn)

            # the cached file is used, and the query string is still part of
            # the cache key
            result = run_query(f"SELECT count(*) AS n FROM read_csv('{url}')", conn)
            assert result[0]["n"] == 3

            # a failing read quotes the URL in the DuckDB error message and
            # the statement
            denied_url = url.replace("/data.csv", "/denied.csv")
            with pytest.raises(psycopg2.Error):
                run_command(f"SELECT count(*) FROM read_csv('{denied_url}')", conn)

            conn.close()
            output = get_server_output(server.output_queue)
            server.cleanup()
    finally:
        http_server.shutdown()
        http_server.server_close()
        thread.join(timeout=10)

    assert "query on duckdb failed" in output, output
    assert "successfully added" in output, output
    assert "?<redacted>" in output, output
    assert TOKEN not in output, output
