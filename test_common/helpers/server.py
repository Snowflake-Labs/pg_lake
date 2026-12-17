"""PgDuck server and PostgreSQL server management utilities."""

import atexit
import glob
import grp
import os
import platform
import queue
import shlex
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import psycopg2
import pytest

from . import server_params
from .cloud_storage import (
    AZURITE_CONNECTION_STRING,
    MANAGED_STORAGE_BUCKET,
    MOTO_PORT,
    MOTO_PORT_GCS,
    MOTO_PORT_R2,
    TEST_AWS_ACCESS_KEY_ID,
    TEST_AWS_SECRET_ACCESS_KEY,
    TEST_BUCKET,
    TEST_BUCKET_GCS,
    TEST_BUCKET_R2,
)
from .db import (
    capture_output,
    default_connection_string,
    get_server_output,
    open_pg_conn,
    run_command,
    run_query,
    terminate_process,
)


PGDUCK_SERVER_PROCESS_NAME = "pgduck_server"

PG_CONFIG = os.environ.get("PG_CONFIG", "pg_config")
PG_BINDIR = subprocess.run(
    [PG_CONFIG, "--bindir"], capture_output=True, text=True
).stdout.rstrip()

log_level = os.getenv("LOG_MIN_MESSAGES", "notice")


# ---------------------------------------------------------------------------
# PgDuck server helpers
# ---------------------------------------------------------------------------


def get_pgduck_server_path():
    pgduck_server = subprocess.run(
        ["which", "pgduck_server"], capture_output=True, text=True
    ).stdout.rstrip()
    # error if not found?
    return Path(pgduck_server)


def setup_pgduck_server():

    # Stop any leftover pgduck_server from a previous interrupted run.
    # This must happen before PgDuckServer.__init__ removes stale artifacts
    # because a leftover server may still be running; removing its socket
    # without killing the process first leaves it silently orphaned.
    cleanup_stale_pidfiles()

    # Use some arbitrary group to test the unix_socket_group logic
    gid = os.getgroups()[0]
    group_name = grp.getgrgid(gid).gr_name

    # Set up test secrets
    temp_dir = tempfile.gettempdir()
    init_file_path = temp_dir + "/init.sql"
    with open(init_file_path, "w") as file:
        file.write(
            f"""
          -- Add a secret for testbucketcdw
          CREATE SECRET s3test (
            TYPE S3,
            KEY_ID '{TEST_AWS_ACCESS_KEY_ID}',
            SECRET '{TEST_AWS_SECRET_ACCESS_KEY}',
            ENDPOINT 'localhost:{MOTO_PORT}',
            SCOPE 's3://{TEST_BUCKET}',
            URL_STYLE 'path', USE_SSL false
          );

          -- Add a secret for testbucketcdw
          CREATE SECRET s3managed (
            TYPE S3,
            KEY_ID '{TEST_AWS_ACCESS_KEY_ID}',
            SECRET '{TEST_AWS_SECRET_ACCESS_KEY}',
            ENDPOINT 'localhost:{MOTO_PORT}',
            SCOPE 's3://{MANAGED_STORAGE_BUCKET}',
            URL_STYLE 'path', USE_SSL false
          );

          -- Add a secret for testbucketgcs
          CREATE SECRET gcstest (
            TYPE GCS,
            KEY_ID '{TEST_AWS_ACCESS_KEY_ID}',
            SECRET '{TEST_AWS_SECRET_ACCESS_KEY}',
            ENDPOINT 'localhost:{MOTO_PORT_GCS}',
            SCOPE 'gs://{TEST_BUCKET_GCS}',
            URL_STYLE 'path', USE_SSL false
          );

          -- Add a secret for testbucketr2
          CREATE SECRET r2test (
            TYPE R2,
            KEY_ID '{TEST_AWS_ACCESS_KEY_ID}',
            SECRET '{TEST_AWS_SECRET_ACCESS_KEY}',
            ENDPOINT 'localhost:{MOTO_PORT_R2}',
            SCOPE 'r2://{TEST_BUCKET_R2}',
            URL_STYLE 'path', USE_SSL false
          );

          -- Add a secret for Azurite
          CREATE SECRET aztest (
            TYPE AZURE,
            CONNECTION_STRING '{AZURITE_CONNECTION_STRING}'
          );

          SET GLOBAL pg_lake_region TO 'ca-west-1';
          SET GLOBAL pg_lake_managed_storage_bucket TO 's3://{MANAGED_STORAGE_BUCKET}';
          SET GLOBAL pg_lake_managed_storage_key_id TO '{server_params.MANAGED_STORAGE_CMK_ID}';
          SET GLOBAL enable_external_file_cache = false;
        """
        )

    server = PgDuckServer(
        unix_socket_directory=server_params.PGDUCK_UNIX_DOMAIN_PATH,
        port=server_params.PGDUCK_PORT,
        duckdb_database_file_path=str(server_params.DUCKDB_DATABASE_FILE_PATH),
        pidfile=server_params.PGDUCK_PID_FILE,
        cache_dir=str(server_params.PGDUCK_CACHE_DIR),
        debug=True,
        need_output=True,
        extra_args=[
            "--unix_socket_permissions",
            server_params.PGDUCK_UNIX_DOMAIN_PERMISSIONS,
            "--unix_socket_group",
            group_name,
            "--init_file_path",
            str(init_file_path),
        ],
    )

    # Wait for the server to create the socket before attempting to stat it.
    # The init file may include INSTALL commands that download DuckDB extensions
    # over the network (e.g. INSTALL spatial), so use a generous timeout.
    if not is_server_listening(server.socket_path, timeout=60):
        exit_code = server.process.poll()
        stderr_output = (
            get_server_output(server.output_queue) if server.output_queue else ""
        )
        terminate_process(server.process)
        raise RuntimeError(
            f"Server failed to start - socket not listening: {server.socket_path}\n"
            f"Process alive: {exit_code is None}, exit code: {exit_code}\n"
            f"Server stderr:\n{stderr_output}"
        )

    socket_stat = os.stat(server.socket_path)

    # check socket permissions
    socket_perms = socket_stat.st_mode & 0o777
    assert socket_perms == int(server_params.PGDUCK_UNIX_DOMAIN_PERMISSIONS, 8)

    # check socket group
    assert socket_stat.st_gid == gid

    # normalize timezone to UTC
    conn = psycopg2.connect(
        host=server_params.PGDUCK_UNIX_DOMAIN_PATH, port=server_params.PGDUCK_PORT
    )
    run_command("SET GLOBAL TimeZone = 'Etc/UTC'", conn)
    conn.close()

    return server


def stop_process_via_pidfile(pid_file, timeout=10):
    """Stop a process identified by a PID file.

    Reads the PID from *pid_file*, sends SIGTERM, waits up to *timeout*
    seconds, and escalates to SIGKILL if the process is still alive.
    The PID file is removed afterwards.  Safe to call when the process
    is already stopped or the PID file does not exist.
    """
    pid_path = Path(pid_file)
    if not pid_path.exists():
        return

    try:
        pid = int(pid_path.read_text().strip())
    except (ValueError, OSError):
        return

    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        # Already gone
        pid_path.unlink(missing_ok=True)
        return

    # Wait for the process to exit
    for _ in range(timeout * 10):
        try:
            os.kill(pid, 0)  # check if alive
        except ProcessLookupError:
            pid_path.unlink(missing_ok=True)
            return
        time.sleep(0.1)

    # Still alive after timeout – escalate to SIGKILL
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass

    pid_path.unlink(missing_ok=True)


def remove_duckdb_cache():
    duckdb_database_file_path_p = Path(server_params.DUCKDB_DATABASE_FILE_PATH)
    if duckdb_database_file_path_p.exists():
        os.remove(duckdb_database_file_path_p)

    cache_dir = Path(server_params.PGDUCK_CACHE_DIR)
    if cache_dir.exists():
        shutil.rmtree(cache_dir, ignore_errors=True)


def start_server_in_background(command, need_output=False):
    pgduck_server_path = get_pgduck_server_path()
    if not pgduck_server_path.exists():
        raise FileNotFoundError(f"Executable not found: {pgduck_server_path}")

    # Set up mock credentials to quickly resolve the default credentials chain
    # when loading DuckDB. We use different values as the test credentials to
    # not confuse the two.
    extra_env = {
        **os.environ,
        "AWS_DEFAULT_REGION": "ca-west-1",
        "AWS_ACCESS_KEY_ID": "notreals3key",
        "AWS_SECRET_ACCESS_KEY": "notrealskey",
    }

    stderr = None

    if need_output:
        stderr = subprocess.PIPE

    full_command = [str(pgduck_server_path)] + command
    print(full_command)
    process = subprocess.Popen(
        full_command,
        stdout=None,
        stderr=stderr,
        text=True,
        bufsize=1,
        universal_newlines=True,
        env=extra_env,
        start_new_session=True,
    )
    return process


class PgDuckServer:
    """A managed pgduck_server instance for testing.

    Builds CLI args from keyword parameters, starts the server via
    ``start_server_in_background()``, and derives ``socket_path``
    automatically.  When *need_output* is ``True``, stderr is captured
    into ``output_queue`` via a background thread.

    Each instance tracks the filesystem artifacts (socket, lock file,
    DuckDB database + WAL, PID file, cache directory) it is expected to
    create.  Calling ``cleanup()`` terminates the process **and** removes
    those artifacts.  The autouse ``cleanup_test_servers`` fixture calls
    ``cleanup()`` automatically, so explicit calls are optional.

    *port* accepts ``int`` or ``str`` so that failure tests can pass
    deliberately invalid values (e.g. ``"invalid_port"``).

    Example::

        server = PgDuckServer(port=8254, debug=True)
        assert is_server_listening(server.socket_path)
    """

    def __init__(
        self,
        *,
        unix_socket_directory="/tmp",
        port,
        duckdb_database_file_path=None,
        pidfile=None,
        cache_dir=None,
        debug=False,
        need_output=False,
        extra_args=None,
    ):
        self.unix_socket_directory = unix_socket_directory
        self.port = port

        # -- Compute artifact paths ------------------------------------------
        db = duckdb_database_file_path or tempfile.mktemp(
            suffix=".db", prefix="pgduck_server_test_", dir="/tmp"
        )
        self._artifact_paths = [db, f"{db}.wal"]
        self._artifact_dirs = []

        if not unix_socket_directory.startswith("@"):
            socket_file = f"{unix_socket_directory}/.s.PGSQL.{port}"
            self._artifact_paths += [socket_file, f"{socket_file}.lock"]

        if pidfile is not None:
            self._artifact_paths.append(pidfile)
        if cache_dir is not None:
            self._artifact_dirs.append(cache_dir)

        # -- Build CLI args and start ----------------------------------------
        args = [
            "--unix_socket_directory",
            unix_socket_directory,
            "--port",
            str(port),
        ]
        if duckdb_database_file_path is not None:
            args += ["--duckdb_database_file_path", duckdb_database_file_path]
        else:
            args += ["--duckdb_database_file_path", db]
        if pidfile is not None:
            args += ["--pidfile", pidfile]
        if cache_dir is not None:
            args += ["--cache_dir", cache_dir]
        if debug:
            args.append("--debug")
        if extra_args:
            args += list(extra_args)

        self.process = start_server_in_background(args, need_output)
        self.socket_path = Path(unix_socket_directory) / f".s.PGSQL.{port}"

        # Set up a background reader thread so the stderr pipe never fills.
        # Tests read from output_queue whenever they need server output.
        self.output_queue = None
        self.stderr_thread = None
        if need_output:
            self.output_queue = queue.Queue()
            self.stderr_thread = threading.Thread(
                target=capture_output,
                args=(self.process.stderr, self.output_queue),
                daemon=True,
            )
            self.stderr_thread.start()

        _pgduck_servers.append(self)

    def cleanup(self):
        """Terminate the server and remove its filesystem artifacts.

        Safe to call multiple times.
        """
        terminate_process(self.process)
        if self.stderr_thread:
            self.stderr_thread.join(timeout=10)
        self._remove_artifacts()

    def _remove_artifacts(self):
        """Delete every filesystem artifact this instance is expected to create."""
        for p in self._artifact_paths:
            Path(p).unlink(missing_ok=True)
        for d in self._artifact_dirs:
            if Path(d).exists():
                shutil.rmtree(d, ignore_errors=True)


# Tracks PgDuckServer instances so the autouse fixture can call cleanup()
# on each one (terminates the process AND removes filesystem artifacts).
_pgduck_servers = []


def _pid_is_gone_or_zombie(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError:
        return True
    rparen = stat.rfind(")")
    if rparen == -1:
        return False
    return stat[rparen + 2 : rparen + 3] == "Z"


def _wait_for_pid_exit(pid, timeout=10):
    """Wait until pid is gone or a zombie. SIGKILL leaves a pytest child as Z
    until its Popen is reaped."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _pid_is_gone_or_zombie(pid):
            return
        time.sleep(0.05)


def kill_pgduck_server():
    """SIGKILL pgduck_server via its PID file and remove stale sockets.

    SIGKILL so the client socket hits EOF. SIGTERM lets DuckDB interrupt
    queries and return INTERRUPT on a connection that still looks healthy.
    Wait until the process has exited (or is a zombie) before returning, so
    a restart does not hit the old DuckDB file lock or port.
    """
    pid_path = Path(server_params.PGDUCK_PID_FILE)
    pid = None
    if pid_path.exists():
        try:
            pid = int(pid_path.read_text().strip())
            os.kill(pid, signal.SIGKILL)
        except (ValueError, OSError, ProcessLookupError):
            pid = None
        pid_path.unlink(missing_ok=True)

    if pid is not None:
        for server in _pgduck_servers:
            process = getattr(server, "process", None)
            if process is None or process.pid != pid:
                continue
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
            break
        _wait_for_pid_exit(pid)

    for suffix in ("", ".lock"):
        Path(
            f"{server_params.PGDUCK_UNIX_DOMAIN_PATH}"
            f"/.s.PGSQL.{server_params.PGDUCK_PORT}{suffix}"
        ).unlink(missing_ok=True)


def restart_pgduck_server():
    """Start pgduck_server and leave it owned by the session.

    setup_pgduck_server() appends. cleanup_test_servers would kill anything
    appended during the current test, so the new instance is moved into the
    session slot (index 0) and the extra append is dropped.
    stop_session_pgduck_server() stops whatever is in that slot.

    installcheck never puts the Makefile-started server on that list, so
    before is 0. Drop the list entry without stopping the process, or the
    autouse fixture SIGTERMs it at test end and later tests find no socket.
    """
    before = len(_pgduck_servers)
    server = setup_pgduck_server()
    if before > 0:
        _pgduck_servers[0] = server
        del _pgduck_servers[before:]
    elif server in _pgduck_servers:
        _pgduck_servers.remove(server)
    return server


def stop_session_pgduck_server():
    """Stop the session pgduck_server, including one started by a restart."""
    if not _pgduck_servers:
        return
    _pgduck_servers[0].cleanup()
    del _pgduck_servers[:]


def cleanup_stale_pidfiles():
    """Remove leftover PID files from a crashed previous test session.

    PID files embed the runner PID which changes across sessions, so a
    glob is needed rather than tracking specific paths.
    """
    for p in glob.glob("/tmp/pgduck_server_test_*.pid"):
        Path(p).unlink(missing_ok=True)


@pytest.fixture(autouse=True)
def cleanup_test_servers():
    """Terminate server processes and remove filesystem artifacts.

    Any PgDuckServer instances created during a test are automatically
    cleaned up (process terminated + artifacts removed) when the test
    finishes — even if an assertion fails before the test's own cleanup
    code runs.  Stale PID files from a crashed previous session are also
    removed during setup.
    """
    cleanup_stale_pidfiles()
    before = len(_pgduck_servers)
    yield
    for server in _pgduck_servers[before:]:
        server.cleanup()
    _pgduck_servers[:] = _pgduck_servers[:before]


def is_server_listening(socket_path, timeout=60, interval=0.01):
    """Check if the server is listening on the specified UNIX socket, looping for a maximum of 'timeout' seconds.

    pgduck_server creates its socket only after DuckDB has started up, which on
    a loaded CI runner has taken over 5 seconds.  Every caller expects the
    server to come up, so a generous timeout costs nothing unless it does not.
    """
    end_time = time.time() + timeout
    socket_path_str = str(socket_path)

    # Treat "@" as an abstract socket name.
    # https://www.postgresql.org/docs/current/runtime-config-connection.html#GUC-UNIX-SOCKET-DIRECTORIES
    if socket_path_str.startswith("@"):
        socket_path_str = "\0" + socket_path_str[1:]

    while time.time() < end_time:
        if socket_path_str.startswith("\0") or Path(socket_path_str).exists():
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                    # Set a short timeout to avoid hanging connections
                    s.settimeout(1.0)
                    s.connect(socket_path_str)
                    # Socket will be automatically closed when exiting the with block
                print("is_server_listening: socket connected")
                return True
            except socket.error as e:
                print(f"is_server_listening: waiting for socket, error: {e}")
                # Continue the loop if the connection is refused
        time.sleep(interval)

    print("is_server_listening: timeout reached, server not listening")
    return False


def has_duckdb_created_file(duckdb_database_file_path):
    pattern = struct.Struct("<8x4sQ")

    with open(duckdb_database_file_path, "rb") as fh:
        return pattern.unpack(fh.read(pattern.size)) == (b"DUCK", 64)

    return False


def run_cli_command(command):

    pgduck_server_path = get_pgduck_server_path()
    if not pgduck_server_path.exists():
        raise FileNotFoundError(f"Executable not found: {pgduck_server_path}")

    # for the purposes of these test, always use check_cli_params_only
    full_command = [str(pgduck_server_path)] + ["--check_cli_params_only"] + command
    process = subprocess.Popen(
        full_command, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    stdout, stderr = process.communicate()
    return process.returncode, stdout.decode(), stderr.decode()


# ---------------------------------------------------------------------------
# PostgreSQL server helpers
# ---------------------------------------------------------------------------


CATALOG_LOG_PREFIX = "pg_lake_catalog: "


def server_log_offset():
    """The size of the test server's log, to read what is logged after it."""
    return os.path.getsize(f"{server_params.PG_DIR}/logfile")


def catalog_log_lines(offset):
    """The pg_lake_catalog sentences logged since offset, without the prefix."""
    with open(f"{server_params.PG_DIR}/logfile") as f:
        f.seek(offset)
        delta = f.read()

    return [
        line.split(CATALOG_LOG_PREFIX, 1)[1]
        for line in delta.splitlines()
        if CATALOG_LOG_PREFIX in line
    ]


def start_postgres(db_path, db_user, db_port):
    # Stop any leftover PostgreSQL from a previous interrupted run.
    stop_postgres(db_path)

    # Ensure the database directory is clean
    if os.path.exists(db_path):
        shutil.rmtree(db_path)

    old_db_path = ""
    log_file_path = f"{db_path}/logfile"

    # Initialize the database directory (current PG version)
    initdb(PG_BINDIR, db_path, db_user)

    # If TEST_PG_UPGRADE_FROM_BINDIR is set, we create another database directory
    # on an old PG version and upgrade it
    upgrade_from_bindir = os.getenv("TEST_PG_UPGRADE_FROM_BINDIR")
    if upgrade_from_bindir:
        # Run initdb using the old PG version in a separate directory
        old_db_path = "/tmp/pgl_tests_pg_before_upgrade"

        # Ensure the database directory is clean
        if os.path.exists(old_db_path):
            shutil.rmtree(old_db_path)

        initdb(upgrade_from_bindir, old_db_path, db_user)

        # Start postgres with the new version in the regular directory
        subprocess.run(
            [
                f"{upgrade_from_bindir}/pg_ctl",
                "-D",
                old_db_path,
                "-o",
                f"-p {db_port} -k /tmp",
                "-l",
                log_file_path,
                "-w",
                "start",
            ]
        )

        file = open(log_file_path, "r")
        content = file.read()
        print(content)
        file.close()

        # Put some stuff in the database with the old PG version
        run_pre_upgrade_script()

        # Stop postgres
        stop_postgres(old_db_path, upgrade_from_bindir)

        # Run pg_upgrade
        run_pg_upgrade(old_db_path, db_path, upgrade_from_bindir)

    # Register cleanup before starting so PostgreSQL is stopped even when
    # the test process is interrupted (e.g. Ctrl+C) and fixture teardown
    # is skipped.  stop_postgres() is safe to call when PostgreSQL is not
    # running.
    atexit.register(stop_postgres, db_path)

    subprocess.run(
        [
            f"{PG_BINDIR}/pg_ctl",
            "-D",
            db_path,
            "-o",
            f"-p {db_port} -k /tmp",
            "-l",
            log_file_path,
            "-w",
            "start",
        ]
    )

    file = open(log_file_path, "r")
    content = file.read()
    print(content)
    file.close()


def initdb(initdb_bindir, db_path, db_user):
    locale_setting = None
    locale_args = []
    if platform.system() == "Darwin":
        # macOS; collate by bytes, as C.UTF-8 does on Linux
        locale_setting = "en_US.UTF-8"
        locale_args = ["--lc-collate", "C"]
    elif platform.system() == "Linux":
        # Linux
        locale_setting = "C.UTF-8"

    # Caller-supplied extra args (e.g. additional --set GUC=VALUE pairs)
    # are appended after the harness defaults, so a duplicate key wins —
    # this lets a downstream test suite override SPL or any GUC without
    # patching the harness.  shlex.split lets the caller pass a single
    # space-separated string with quoted values where needed.
    extra_args = shlex.split(os.environ.get("PGLAKE_EXTRA_INITDB_ARGS", ""))

    subprocess.run(
        [
            f"{initdb_bindir}/initdb",
            "-U",
            db_user,
            "--locale",
            locale_setting,
            *locale_args,
            "--data-checksums",
            "--set",
            "shared_preload_libraries=pgaudit,pg_cron,pg_extension_base,auto_explain,pg_stat_statements",
            "--set",
            "pg_stat_statements.track=all",
            "--set",
            # in make check, use a limited audit
            # in make installcheck use pgaudit.log='all'
            "pgaudit.log=role",
            "--set",
            "wal_level=logical",
            "--set",
            "auto_explain.log_min_duration=10ms",
            "--set",
            "synchronous_commit=local",
            "--set",
            "max_prepared_transactions=100",
            "--set",
            "max_worker_processes=100",
            "--set",
            "max_replication_slots=100",
            # get rid of unused files, as well as stress test file removal
            "--set",
            "pg_lake_engine.orphaned_file_retention_period=0",
            "--set",
            "pg_lake_iceberg.autovacuum_naptime=5",
            "--set",
            "synchronous_standby_names=pg_lake",
            "--set",
            "cluster_name=pg_lake",
            "--set",
            "timezone=UTC",
            "--set",
            f"log_min_messages={log_level}",
            "--set",
            f"pg_lake_engine.host=host={server_params.PGDUCK_UNIX_DOMAIN_PATH} port={server_params.PGDUCK_PORT}",
            "--set",
            "pg_lake_engine.enable_heavy_asserts=on",
            *extra_args,
            db_path,
        ]
    )


def create_read_replica(db_path, db_port):
    if os.path.exists(db_path):
        shutil.rmtree(db_path)

    log_file_path = f"{db_path}/logfile"

    subprocess.run(
        [
            f"{PG_BINDIR}/pg_basebackup",
            "--write-recovery-conf",
            "--create-slot",
            "--wal-method=stream",
            "--slot=pg_lake",
            "-d",
            default_connection_string(),
            "-D",
            db_path,
        ]
    )
    subprocess.run(
        [
            f"{PG_BINDIR}/pg_ctl",
            "-D",
            db_path,
            "-o",
            f"-p {db_port} -k /tmp",
            "-l",
            log_file_path,
            "start",
        ]
    )

    file = open(log_file_path, "r")
    content = file.read()
    print(content)
    file.close()


def run_pre_upgrade_script():
    """Prepare the pre-upgrade database with some artifacts"""

    command = f"""
        CREATE EXTENSION pg_lake_table CASCADE;
        CREATE SCHEMA pre_upgrade;

        -- Create an Iceberg table
        CREATE TABLE pre_upgrade.iceberg (
            id bigserial,
            value text
        )
        USING pg_lake_iceberg
        WITH (location = 's3://{TEST_BUCKET}/pre_upgrade/iceberg');

        INSERT INTO pre_upgrade.iceberg (value) VALUES ('hello'), ('world');

        -- Create a writable table
        CREATE TYPE pre_upgrade.xy AS (x bigint, y bigint);
        SELECT map_type.create('text', 'text');

        CREATE FOREIGN TABLE pre_upgrade.writable (
            key text not null,
            value pre_upgrade.xy,
            properties map_type.key_text_val_text
        )
        SERVER pg_lake
        OPTIONS (location 's3://{TEST_BUCKET}/pre_upgrade/writable/', format 'parquet', writable 'true');

        INSERT INTO pre_upgrade.writable
        SELECT
            'two-times-'||x,
            (x,x*2)::pre_upgrade.xy,
            ARRAY[('origin','pre-upgrade'),('reason','tests')]::map_type.key_text_val_text
        FROM generate_series(1,100) x;

        COPY (SELECT s AS id, 'hello-'||s AS value, 3.14 AS pi FROM generate_series(1,10) s)
        TO 's3://{TEST_BUCKET}/pre_upgrade/csv/data.csv' WITH (header);

        CREATE FOREIGN TABLE pre_upgrade.csv_table ()
        SERVER pg_lake
        OPTIONS (path 's3://{TEST_BUCKET}/pre_upgrade/csv/data.csv');

        -- A saved database GUC must be restored before validating its tables
        ALTER DATABASE postgres SET pg_lake.allowed_azure_host_suffixes =
            '.blob.core.windows.net,.custom.azure.test';
        SET pg_lake.allowed_azure_host_suffixes =
            '.blob.core.windows.net,.custom.azure.test';

        -- The restore re-runs the FDW validator against the saved allowlist
        CREATE FOREIGN TABLE pre_upgrade.azure_named_host (id int)
        SERVER pg_lake
        OPTIONS (path 'azure://someaccount.blob.core.windows.net/c/data.parquet', format 'parquet');

        CREATE FOREIGN TABLE pre_upgrade.azure_custom_host (id int)
        SERVER pg_lake
        OPTIONS (path 'azure://someaccount.custom.azure.test/c/data.parquet', format 'parquet');

        -- The restore replays the role setting with the globals, before the
        -- server it names exists
        CREATE SERVER pre_upgrade_rest TYPE 'rest' FOREIGN DATA WRAPPER iceberg_catalog
        OPTIONS (rest_endpoint 'https://127.0.0.1:1/api/catalog');
        CREATE ROLE pre_upgrade_rest_user;
        ALTER ROLE pre_upgrade_rest_user SET pg_lake_iceberg.default_catalog = 'pre_upgrade_rest';

        -- Throw another extension into the mix
        CREATE EXTENSION postgres_fdw CASCADE;
    """

    pg_conn = open_pg_conn()
    run_command(command, pg_conn)
    pg_conn.commit()
    pg_conn.close()


def run_pg_upgrade(old_data_dir, new_data_dir, old_bin_dir):
    """Run pg_upgrade to upgrade PostgreSQL to the target version."""

    subprocess.run(
        [
            f"{PG_BINDIR}/pg_upgrade",
            f"--old-datadir={old_data_dir}",
            f"--new-datadir={new_data_dir}",
            f"--old-bindir={old_bin_dir}",
            f"--new-bindir={PG_BINDIR}",
            f"--old-port={server_params.PG_PORT}",
            f"--new-port={server_params.PG_PORT}",
            f"--socketdir=/tmp",
            f"--username={server_params.PG_USER}",
        ],
        check=True,
    )


def stop_postgres(db_path, bindir=PG_BINDIR):
    pidfile = os.path.join(db_path, "postmaster.pid")
    if not os.path.exists(pidfile):
        return
    subprocess.run([f"{bindir}/pg_ctl", "-D", db_path, "stop"])
