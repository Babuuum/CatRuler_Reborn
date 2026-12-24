"""Linux local-only transport for advisory VK observations."""

import array
import os
import resource
import socket
import stat
import struct
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

from .vk_diagnostics import MAX_CAPSULE, decode_capsule

SOCKET_PATH = Path("/run/catruler-vk-observer/observer.sock")
SPOOL_PATH = Path("/var/lib/catruler-vk-observer/observations.sqlite3")
_CREDENTIALS = struct.Struct("=iII")
# Allow a credential and at least one rights message, then reject all rights.
# Linux closes rights that do not fit. Close every FD the kernel did return.
ANCILLARY_SIZE = socket.CMSG_SPACE(_CREDENTIALS.size) + socket.CMSG_SPACE(16)
SEND_FLAGS = socket.MSG_DONTWAIT | socket.MSG_NOSIGNAL
_STOCK_FD_RESERVE = 24
_SOCKET_TYPE = socket.SOCK_DGRAM | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC


def receive(sock):
    try:
        raw, ancillary, flags, address = sock.recvmsg(
            MAX_CAPSULE, ANCILLARY_SIZE, socket.MSG_DONTWAIT | socket.MSG_CMSG_CLOEXEC
        )
    except OSError:
        return None
    credential = None
    invalid = bool(flags & ~socket.MSG_CMSG_CLOEXEC or address)
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            rights = array.array("i")
            rights.frombytes(data[: len(data) - len(data) % rights.itemsize])
            for fd in rights:
                os.close(fd)
            invalid = True
        elif (
            level == socket.SOL_SOCKET
            and kind == socket.SCM_CREDENTIALS
            and len(data) == _CREDENTIALS.size
            and credential is None
        ):
            credential = _CREDENTIALS.unpack(data)
        else:
            invalid = True
    if not invalid and credential is not None:
        return raw, credential
    return None


def protected_parent(path, uid, *, ancestors=True):
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("invalid observer path")
    parents = path.parents if ancestors else (path.parent,)
    for parent in parents:
        info = parent.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != uid
            or info.st_mode & (0o077 if parent == path.parent else 0o022)
        ):
            raise ValueError("unprotected observer directory")


def protected_leaf(path, uid, kind):
    info = path.lstat()
    if (
        not kind(info.st_mode)
        or info.st_uid != uid
        or info.st_mode & 0o077
        or info.st_nlink != 1
    ):
        raise ValueError("unprotected observer leaf")


@dataclass(frozen=True)
class Handoff:
    receiver: socket.socket
    sender: socket.socket
    invocation: UUID

    def forward(self, spec, peer, destination=SOCKET_PATH):
        received = receive(self.receiver)
        if received is None or received[1] != peer:
            return
        raw = received[0]
        decode_capsule(
            raw, occurrence=spec.occurrence, due=spec.due, invocation=self.invocation
        )
        with socket.socket(socket.AF_UNIX, _SOCKET_TYPE) as relay:
            relay.sendto(raw, SEND_FLAGS, str(destination))


def open_handoff(stack, *, private_invocation=None):
    """Check the fixed recipient at handoff startup, with no external calls."""
    try:
        if private_invocation is None:
            protected_parent(SOCKET_PATH, 0)
            protected_leaf(SOCKET_PATH, 0, stat.S_ISSOCK)
        soft_limit, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        # Include the directory scan FD in the count and skip unknown budgets.
        if soft_limit == resource.RLIM_INFINITY:
            return None
        if soft_limit - len(os.listdir("/proc/self/fd")) < _STOCK_FD_RESERVE + 2:
            return None
        invocation = uuid4() if private_invocation is None else private_invocation
        with ExitStack() as pending:
            receiver, sender = socket.socketpair(socket.AF_UNIX, _SOCKET_TYPE)
            pending.enter_context(receiver)
            pending.enter_context(sender)
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            handoff = Handoff(receiver, sender, invocation)
            stack.enter_context(pending.pop_all())
            return handoff
    except (OSError, ValueError):
        return None
