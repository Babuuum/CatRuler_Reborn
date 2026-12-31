"""Test-only PG socket harness. No production routes or execution entrypoint."""

import os
import re
import selectors
import subprocess as sp
import time
from contextlib import contextmanager

DB = "catruler_queue"
SOURCE_ROLE = BOOT = "catruler_pilot"
LIVE_ROLES = frozenset(
    {
        "catruler_pilot",
        "catruler_queue_admin",
        "catruler_expiry_caption_owner",
        "catruler_expiry_owner",
        "catruler_queue_expiry",
        "catruler_queue_worker",
    }
)
PGSOCK = "/var/run/postgresql"
ODIR = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_DIRECTORY
SHA = re.compile(r"[a-f0-9]{64}")
SNAP = re.compile(r"[0-9A-Fa-f]{8}-[0-9A-Fa-f]{8}-[0-9]{1,8}")
ENV = {}


class HoldError(Exception):
    pass


def need(ok, code):
    if not ok:
        raise HoldError(code)


def sql_failure(code, error, fallback):
    # Only a validated SQLSTATE or a fixed transport class is user-visible.
    # No server text, SQL, file paths, hostnames, identifiers or stderr excerpts.
    match = re.search(
        rb"(?m)^(?:psql: error: )?(?:ERROR|FATAL|PANIC):\s+([0-9A-Z]{5}):", error
    )
    if match is not None:
        return code + "_SQLSTATE_" + match[1].decode("ascii")
    if (
        b"connection to server on socket" in error
        or b"server closed the connection unexpectedly" in error
        or b"connection to server was lost" in error
        or b"could not connect" in error
    ):
        return code + "_CONNECTION"
    return code + "_" + fallback


def bounded(argv, code, timeout=10, cap=65536, inp=None, sink=None, *, sql_diag=False):
    end = time.monotonic() + timeout
    with sp.Popen(
        argv,
        stdin=inp if inp is not None else sp.DEVNULL,
        stdout=sp.PIPE,
        stderr=sp.PIPE,
        env=ENV,
        cwd="/",
        close_fds=True,
    ) as p:
        try:
            pieces = []
            n = 0
            errors = bytearray()
            with selectors.DefaultSelector() as sel:
                sel.register(p.stdout, selectors.EVENT_READ, False)
                sel.register(p.stderr, selectors.EVENT_READ, True)
                while sel.get_map():
                    delta = end - time.monotonic()
                    need(
                        delta > 0,
                        sql_failure(code, errors, "TIMEOUT") if sql_diag else code,
                    )
                    events = sel.select(delta)
                    need(
                        events,
                        sql_failure(code, errors, "TIMEOUT") if sql_diag else code,
                    )
                    for key, _ in events:
                        chunk = os.read(key.fd, 65536)
                        if not chunk:
                            sel.unregister(key.fileobj)
                            continue
                        if key.data and sql_diag:
                            errors.extend(chunk[: max(0, 8192 - len(errors))])
                            need(
                                len(errors) < 8192,
                                sql_failure(code, errors, "STDERR_LIMIT"),
                            )
                            continue
                        need(not key.data, code)  # scrub errors; warnings also stop
                        n += len(chunk)
                        need(n <= cap, code + "_STDOUT_LIMIT" if sql_diag else code)
                        (pieces.append if sink is None else sink.write)(chunk)
            try:
                status = p.wait(timeout=max(0.1, end - time.monotonic()))
            except sp.TimeoutExpired:
                if sql_diag:
                    raise HoldError(sql_failure(code, errors, "TIMEOUT")) from None
                raise
            if sql_diag:
                need(
                    status == 0 and not errors,
                    sql_failure(code, errors, "STDERR" if errors else "EXIT"),
                )
            else:
                need(status == 0, code)
            return b"".join(pieces)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()


def with_stdin(argv, code, directory, data, **kw):
    # Anonymous input in private output directory; SQL and role-shell bytes never printed.
    fd = os.open(".", os.O_RDWR | os.O_TMPFILE | os.O_CLOEXEC, 0o600, dir_fd=directory)
    with os.fdopen(fd, "w+b") as f:
        f.write(data)
        f.seek(0)
        return bounded(argv, code, inp=f, **kw)


def dbargs(exe, cid, tool, db, user, *more):
    need(
        SHA.fullmatch(cid)
        and tool in ("psql", "pg_dump", "pg_restore")
        and db in (DB, "postgres")
        and user in (BOOT, SOURCE_ROLE),
        "DB_ARGUMENT",
    )
    return (
        *exe,
        "exec",
        "-i",
        cid,
        "/usr/bin/env",
        "-i",
        "PATH=/usr/bin:/bin",
        "LANG=C",
        "/usr/local/bin/" + tool,
        "-w",
        "-h",
        PGSOCK,
        "-p",
        "5432",
        "-U",
        user,
        "--dbname=" + db,
        *more,
    )


def psql_args(exe, cid, db, user):
    return dbargs(
        exe,
        cid,
        "psql",
        db,
        user,
        "-X",
        "-qAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        "VERBOSITY=verbose",
    )


class Postgres:
    def __init__(
        self, exe, cid, user, dfd, catalog, oldarm, *, capacity, approved_roles=None
    ):
        self.exe, self.cid, self.user, self.dfd = exe, cid, user, dfd
        self.catalog, self.oldarm, self.approved_roles = catalog, oldarm, approved_roles

    def sql(self, sql, db=DB, cap=65536, *, step, timeout=10):
        side = "FIXTURE" if self.user == BOOT else "SOURCE"
        return with_stdin(
            psql_args(self.exe, self.cid, db, self.user),
            "PG_" + side + "_" + step,
            self.dfd,
            sql,
            cap=cap,
            timeout=timeout,
            sql_diag=True,
        )

    def identity(self, version, db=DB, *, timeout=10):
        raw = self.sql(
            b"SELECT current_setting('server_version_num'),inet_server_addr() IS NULL,"
            b"inet_client_addr() IS NULL,NOT pg_is_in_recovery(),system_identifier,"
            b"current_user,session_user,current_setting('listen_addresses') FROM pg_control_system();",
            db,
            step="IDENTITY",
            timeout=timeout,
        )
        cols = raw.rstrip(b"\n").split(b"|")
        need(
            len(cols) == 8
            and cols[:4] == [version, b"t", b"t", b"t"]
            and re.fullmatch(rb"[0-9]{16,22}", cols[4])
            and cols[5:7] == [self.user.encode()] * 2,
            "PG_IDENTITY",
        )
        return cols[4].decode(), cols[7]

    @contextmanager
    def snapshot(self):
        argv = psql_args(self.exe, self.cid, DB, self.user)
        with sp.Popen(
            argv,
            stdin=sp.PIPE,
            stdout=sp.PIPE,
            stderr=sp.DEVNULL,
            env=ENV,
            cwd="/",
            close_fds=True,
        ) as p:
            try:
                p.stdin.write(
                    b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; "
                    b"SET LOCAL idle_in_transaction_session_timeout='180s'; SELECT pg_export_snapshot(),pg_backend_pid();\n"
                )
                p.stdin.flush()
                ready = selectors.DefaultSelector()
                try:
                    ready.register(p.stdout, selectors.EVENT_READ)
                    end = time.monotonic() + 5
                    out = b""
                    while b"\n" not in out:
                        need(
                            len(out) < 64
                            and ready.select(max(0, end - time.monotonic())),
                            "SNAPSHOT_TIMEOUT",
                        )
                        piece = os.read(p.stdout.fileno(), 64 - len(out))
                        need(piece, "SNAPSHOT_EOF")
                        out += piece
                finally:
                    ready.close()
                parts = out.rstrip(b"\n").decode("ascii").split("|")
                need(
                    out.endswith(b"\n")
                    and len(parts) == 2
                    and SNAP.fullmatch(parts[0])
                    and re.fullmatch(r"[1-9][0-9]{0,9}", parts[1]),
                    "SNAPSHOT_ID",
                )
                yield parts[0], int(parts[1])
                p.stdin.write(b"ROLLBACK;\n\\q\n")
                p.stdin.close()
                need(p.wait(timeout=5) == 0, "SNAPSHOT_CLOSE")
            finally:
                if p.poll() is None:
                    p.kill()
                    p.wait()


def final_postmaster(
    dst, source, *, clock=time.monotonic, delay=time.sleep, wait_seconds=25
):
    """Reject the entrypoint's temporary Unix postmaster during initdb."""
    stop = clock() + wait_seconds
    last = "RESTORE_FINAL_POSTMASTER_NOT_READY"
    while clock() < stop:
        try:

            def check_pid1():
                t = stop - clock()
                need(t > 0, "RESTORE_FINAL_POSTMASTER_TIMEOUT")
                # The official entrypoint remains PID 1 until it execs the final
                # postgres. During the temporary server window it is a shell.
                need(
                    bounded(
                        (*dst.exe, "exec", dst.cid, "/bin/cat", "/proc/1/comm"),
                        "RESTORE_PID1_PROBE",
                        timeout=min(t, 2),
                        cap=64,
                    )
                    == b"postgres\n",
                    "RESTORE_FINAL_POSTMASTER_NOT_READY",
                )

            check_pid1()
            t = stop - clock()
            need(t > 0, "RESTORE_FINAL_POSTMASTER_TIMEOUT")
            first = dst.identity(b"160013", "postgres", timeout=min(t, 2))
            need(first[0] != source and first[1] == b"", "RESTORE_IDENTITY")
            delay(min(0.35, max(0, stop - clock())))
            check_pid1()
            t = stop - clock()
            need(t > 0, "RESTORE_FINAL_POSTMASTER_TIMEOUT")
            second = dst.identity(b"160013", "postgres", timeout=min(t, 2))
            need(second == first, "RESTORE_POSTMASTER_IDENTITY_DRIFT")
            check_pid1()
            return second
        except HoldError as exc:
            last = exc.args[0]
            if last in ("RESTORE_IDENTITY", "RESTORE_POSTMASTER_IDENTITY_DRIFT"):
                raise
            delay(min(0.20, max(0, stop - clock())))
    raise HoldError(last)
