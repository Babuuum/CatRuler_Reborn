"""Private one-run photo snapshot wire; no path or secret is accepted as input."""

import array
import ctypes
import fcntl
import hmac
import os
import re
import socket
import stat
import struct
from contextlib import contextmanager
from time import time

from .photo_grant_candidate import _read

_CREDS = struct.Struct("3i")
_SCOPE = re.compile(rb"[0-9a-f]{64}:[0-9]+:[0-9]+:[0-9]+:[0-9a-f]{32}")
_ATTEMPT = re.compile(rb"[0-9a-f]{32}")
_TOKEN = re.compile(rb"[A-Za-z0-9._-]{20,1024}")
_SEALS = (
    fcntl.F_SEAL_SEAL | fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK
)


def binding(spec, ticket):
    return (
        f"{spec.plan_hash()}:{spec.epoch}:{spec.group}:{int(spec.deadline.timestamp())}:{ticket}"
    ).encode("ascii")


def _sealed(token):
    fd = os.memfd_create("photo-grant", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        if os.write(fd, token) != len(token):
            raise OSError("incomplete snapshot")
        fcntl.fcntl(fd, fcntl.F_ADD_SEALS, _SEALS)
        return os.open(f"/proc/self/fd/{fd}", os.O_RDONLY | os.O_CLOEXEC)
    finally:
        os.close(fd)


@contextmanager
def _source_owner(uid):
    # Linux setfsuid is local to this broker thread, unlike libc seteuid.
    # No CAP_DAC_* is needed and the runtime child's identity is unchanged.
    change = ctypes.CDLL(None, use_errno=True).setfsuid
    change.argtypes = (ctypes.c_uint,)
    change.restype = ctypes.c_int
    query = ctypes.c_uint(-1).value
    previous = change(query)
    if previous != 0:
        raise PermissionError("not a root broker thread")
    change(uid)
    try:
        if change(query) != uid:
            raise PermissionError("owner read identity unavailable")
        yield
    finally:
        change(previous)
        if change(query) != previous:
            raise PermissionError("broker thread identity not restored")


def _owner_read(directory):
    with _source_owner(directory.uid):
        return _read(directory, live_vk_token=True)


def serve(sock, peer, scope, deadline, directory, *, clock=time, auth_only=False):
    """The root supervisor owns this effective-peer-checked connection."""
    original = attempt = None
    if not _SCOPE.fullmatch(scope):
        return
    try:
        for _ in range(512):
            if clock() >= deadline:
                return
            try:
                request, anc, flags, _ = sock.recvmsg(
                    192, socket.CMSG_SPACE(_CREDS.size), socket.MSG_CMSG_CLOEXEC
                )
            except TimeoutError:
                continue
            for level, kind, value in anc:
                if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                    ints = array.array("i")
                    ints.frombytes(value[: len(value) - len(value) % ints.itemsize])
                    for fd in ints:
                        os.close(fd)
            if (
                not request
                or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
                or anc
                != [(socket.SOL_SOCKET, socket.SCM_CREDENTIALS, _CREDS.pack(*peer))]
            ):
                return
            parts = request.split(b" ")
            if len(parts) != 3 or parts[1] != scope or not _ATTEMPT.fullmatch(parts[2]):
                return
            cmd, _, key = parts
            if cmd == b"snapshot" and original is None and key == b"0" * 32:
                original = _owner_read(directory)
                if original is None or clock() >= deadline:
                    return
                fd = _sealed(original.secret._for_scoped_verification().encode("ascii"))
                try:
                    sock.sendmsg(
                        [b"snapshot"],
                        [
                            (
                                socket.SOL_SOCKET,
                                socket.SCM_RIGHTS,
                                array.array("i", [fd]),
                            )
                        ],
                    )
                finally:
                    os.close(fd)
            elif original is not None and (
                (cmd == b"current" and key == (attempt or b"0" * 32))
                or (
                    cmd == b"bind"
                    and not auth_only
                    and attempt is None
                    and key != b"0" * 32
                )
            ):
                current = _owner_read(directory)
                if (
                    current is None
                    or clock() >= deadline
                    or current.version != original.version
                    or not hmac.compare_digest(
                        current.secret._for_scoped_verification(),
                        original.secret._for_scoped_verification(),
                    )
                ):
                    return
                if cmd == b"bind":
                    attempt = key
                sock.send(cmd)
            else:
                return
    except Exception:
        return
    finally:
        sock.close()


class BrokerPhotoSource:
    """One broker-attested snapshot and an opaque attempt equality check."""

    def __init__(self, fd, scope):
        self.socket = socket.socket(fileno=fd)
        self.socket.set_inheritable(False)
        self.socket.settimeout(1)
        self.scope = scope
        self.attempt = b"0" * 32
        self.requested = False

    def snapshot(self):
        if self.requested:
            return None
        self.requested = True
        self.socket.send(b"snapshot " + self.scope + b" " + self.attempt)
        data, anc, flags, _ = self.socket.recvmsg(
            16, socket.CMSG_SPACE(array.array("i").itemsize), socket.MSG_CMSG_CLOEXEC
        )
        fds = []
        try:
            for level, kind, value in anc:
                if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                    ints = array.array("i")
                    ints.frombytes(value[: len(value) - len(value) % ints.itemsize])
                    fds.extend(ints)
            if (
                data != b"snapshot"
                or len(anc) != 1
                or len(fds) != 1
                or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
            ):
                return None
            fd = fds[0]
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or not 20 <= info.st_size <= 1024
                or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY
                or fcntl.fcntl(fd, fcntl.F_GET_SEALS) & _SEALS != _SEALS
            ):
                return None
            value = os.read(fd, 1025)
            if len(value) != info.st_size or not _TOKEN.fullmatch(value):
                return None
            return value.decode("ascii")
        finally:
            for fd in fds:
                os.close(fd)

    def current(self):
        try:
            if not self.requested:
                return False
            self.socket.send(b"current " + self.scope + b" " + self.attempt)
            return self.socket.recv(16) == b"current"
        except OSError:
            return False

    def bind(self, attempt):
        try:
            if (
                not self.requested
                or self.attempt != b"0" * 32
                or not _ATTEMPT.fullmatch(attempt)
            ):
                return False
            self.socket.send(b"bind " + self.scope + b" " + attempt)
            if self.socket.recv(16) != b"bind":
                return False
            self.attempt = attempt
            return True
        except OSError:
            return False

    def close(self):
        self.socket.close()
