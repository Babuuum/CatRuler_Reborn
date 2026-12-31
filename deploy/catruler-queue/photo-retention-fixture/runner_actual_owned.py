"""One actual runner pass in the owning synthetic PG fixture, never standalone."""

import asyncio
import os
import socket
import stat
from pathlib import Path

from tools import catruler_photo_retention as runner

MARKER = "synthetic-photo-retention-T01"


def run_owned(
    socket_dir: Path, marker: str, password: str, expected_identity: tuple[int, int]
) -> dict:
    """The owner provides an exact isolated local socket and synthetic role.

    This exercises the real DB client, SQL ABI and HostClock. Systemd credentials
    and NTP readiness are separate deployment gates; the sync input is synthetic.
    Caller independently verifies immutable receipts and remaining rows.
    """
    if (
        not __debug__
        or marker != MARKER
        or not isinstance(socket_dir, Path)
        or not socket_dir.is_absolute()
        or socket_dir.resolve(strict=True) != socket_dir
        or not socket_dir.is_dir()
        or socket_dir.parent.resolve(strict=True) != socket_dir.parent
        or not socket_dir.parent.is_dir()
        or socket_dir.parent.stat().st_uid != os.geteuid()
        or stat.S_IMODE(socket_dir.parent.stat().st_mode) != 0o700
        or not isinstance(expected_identity, tuple)
        or len(expected_identity) != 2
        or not all(
            isinstance(n, int) and not isinstance(n, bool) and n >= 0
            for n in expected_identity
        )
        or not isinstance(password, str)
        or not password
    ):
        raise RuntimeError("synthetic runner fixture scope")
    info = socket_dir.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or stat.S_IMODE(info.st_mode) != 0o3775
        or (info.st_dev, info.st_ino) != expected_identity
    ):
        raise RuntimeError("synthetic runner socket identity mismatch")
    expected_socket = str(socket_dir / ".s.PGSQL.5432")
    if not stat.S_ISSOCK(Path(expected_socket).lstat().st_mode):
        raise RuntimeError("synthetic runner socket missing")
    cfg = {
        "host": str(socket_dir),
        "port": 5432,
        "database": "catruler_queue",
        "marker": MARKER,
        "password": password,
        "target": runner.TARGET,
    }
    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    original_dns = socket.getaddrinfo

    def permitted(sock, address):
        return (
            sock.family == socket.AF_UNIX
            and isinstance(address, str | bytes)
            and os.fsdecode(address) == expected_socket
        )

    def guarded_connect(sock, address):
        if not permitted(sock, address):
            raise AssertionError("fixture denies non-owned connection")
        return original_connect(sock, address)

    def guarded_connect_ex(sock, address):
        if not permitted(sock, address):
            raise AssertionError("fixture denies non-owned connection")
        return original_connect_ex(sock, address)

    def guarded_dns(*args, **kwargs):
        raise AssertionError("fixture denies DNS")

    async def synchronized_fixture():
        return True

    try:
        socket.socket.connect = guarded_connect
        socket.socket.connect_ex = guarded_connect_ex
        socket.getaddrinfo = guarded_dns
        result = asyncio.run(
            runner.run(
                lambda: runner.connect_local(cfg), synchronized=synchronized_fixture
            )
        )
    finally:
        socket.socket.connect = original_connect
        socket.socket.connect_ex = original_connect_ex
        socket.getaddrinfo = original_dns
    summary = result.summary()
    if not (
        result.status == "cap_reached"
        and result.successful == 6
        and result.examined == result.advanced == 7
        and result.logical_bytes == 48 * 1024 * 1024
        and result.outcomes == {"held": 1, "purged": 6}
        and not result.cycle_complete
        and result.receipt == "not_checked"
        and result.backlog_present is True
        and result.more_pages is True
    ):
        raise RuntimeError("synthetic actual runner outcome mismatch")
    return summary
