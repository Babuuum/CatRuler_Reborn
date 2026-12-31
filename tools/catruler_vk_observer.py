"""Separately launched, locally provisioned VK diagnostic observer."""

import os
import selectors
import socket
import sqlite3
import stat
from contextlib import closing
from pathlib import Path
from time import time_ns

from app.publication_queue.vk_diagnostic_ipc import (
    _SOCKET_TYPE,
    SOCKET_PATH,
    SPOOL_PATH,
    protected_leaf,
    protected_parent,
    receive,
)
from app.publication_queue.vk_diagnostics import MAX_CAPSULE, decode_capsule

_MAX_PAGES = 4096
_PAGE_SIZE = 4096
_MAX_RECORDS = 4096
_UNIT_CGROUP = b"0::/system.slice/catruler-queue.service\n"
_SUPERVISOR_ARGV = (
    b"/opt/catruler-queue/release/venv/bin/python\x00-s\x00-B\x00"
    b"-m\x00tools.catruler_queue_supervisor\x00"
)


def supervisor_peer(peer):
    """Require the checked-in root supervisor invocation in its exact v2 unit."""
    pid, uid, gid = peer
    if pid <= 1 or uid != 0 or gid != 0:
        return False
    try:
        # Keep both observations bound to one proc directory across PID reuse.
        proc = os.open(f"/proc/{pid}", os.O_DIRECTORY | os.O_NOFOLLOW)
        try:

            def exact(name, expected):
                fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=proc)
                with os.fdopen(fd, "rb") as stream:
                    return stream.read(len(expected) + 1) == expected

            return exact("cgroup", _UNIT_CGROUP) and exact("cmdline", _SUPERVISOR_ARGV)
        finally:
            os.close(proc)
    except OSError:
        return False


def open_spool(path=SPOOL_PATH, *, uid=0, ancestors=True):
    protected_parent(path, uid, ancestors=ancestors)
    protected_leaf(path, uid, stat.S_ISREG)
    journal = Path(str(path) + "-journal")
    try:
        protected_leaf(journal, uid, stat.S_ISREG)
    except FileNotFoundError:
        pass
    for suffix in ("-wal", "-shm"):
        try:
            Path(str(path) + suffix).lstat()
        except FileNotFoundError:
            continue
        raise ValueError("unexpected observer sidecar")
    if path.stat().st_size > _PAGE_SIZE * _MAX_PAGES:
        raise ValueError("observer spool exceeds size bound")
    if journal.exists() and journal.stat().st_size > 2 * _PAGE_SIZE * _MAX_PAGES:
        raise ValueError("observer journal exceeds size bound")

    db = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0)
    try:
        db.execute(f"PRAGMA page_size={_PAGE_SIZE}")
        if db.execute("PRAGMA page_size").fetchone() != (_PAGE_SIZE,):
            raise ValueError("unexpected observer page size")
        if db.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
            raise ValueError("observer requires rollback journaling")
        db.execute("PRAGMA synchronous=FULL")
        if db.execute(f"PRAGMA max_page_count={_MAX_PAGES}").fetchone() != (
            _MAX_PAGES,
        ):
            raise ValueError("observer spool exceeds page bound")
        with db:
            db.execute(
                f"""
                CREATE TABLE IF NOT EXISTS observation (
                    invocation BLOB PRIMARY KEY CHECK(length(invocation) = 16),
                    arrived_ns INTEGER NOT NULL,
                    packet BLOB NOT NULL CHECK(length(packet) BETWEEN 1 AND {MAX_CAPSULE})
                ) WITHOUT ROWID
            """
            )
        return db
    except BaseException:
        db.close()
        raise


def store_one(sock, db, *, peer_allowed=supervisor_peer):
    try:
        received = receive(sock)
        if received is None:
            return False
        raw, peer = received
        if not peer_allowed(peer):
            return False
        packet = decode_capsule(raw)
        if packet.version in (4, 5):
            return False
        with db:
            inserted = db.execute(
                """
                INSERT INTO observation (invocation, arrived_ns, packet)
                SELECT ?, ?, ?
                WHERE (SELECT count(*) FROM observation) < ?
                ON CONFLICT(invocation) DO NOTHING
                """,
                (packet.run.bytes, time_ns(), raw, _MAX_RECORDS),
            ).rowcount
        return inserted == 1
    except (OSError, ValueError, sqlite3.Error):
        return False


def open_listener(path=SOCKET_PATH, *, uid=0, ancestors=True):
    protected_parent(path, uid, ancestors=ancestors)
    listener = socket.socket(socket.AF_UNIX, _SOCKET_TYPE)
    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        # Bind refuses occupied paths, including stale sockets and symlinks.
        listener.bind(str(path))
        path.chmod(0o600)
        protected_leaf(path, uid, stat.S_ISSOCK)
        return listener
    except BaseException:
        listener.close()
        raise


def main():
    if os.geteuid() != 0 or os.getegid() != 0:
        return 1
    os.umask(0o177)
    try:
        with (
            closing(open_spool()) as db,
            open_listener() as listener,
            selectors.DefaultSelector() as selector,
        ):
            selector.register(listener, selectors.EVENT_READ)
            while True:
                selector.select()
                store_one(listener, db)
    except (OSError, ValueError, sqlite3.Error):
        return 1
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
