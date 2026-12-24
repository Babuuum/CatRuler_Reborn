"""One-shot private diagnostic capability. The stock scheduler owns all effects."""

import array
import os
import platform
import resource
import select
import socket
import stat
import struct
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from time import monotonic_ns
from uuid import UUID, uuid4

from .vk_diagnostic_ipc import (
    _STOCK_FD_RESERVE,
    SEND_FLAGS,
    protected_leaf,
    protected_parent,
    receive,
)
from .vk_diagnostics import MAX_CAPSULE, decode_capsule, due_key

CONTROL = Path("/run/catruler-vk-peer/peer.sock")
SPOOL = Path("/var/lib/catruler-vk-peer/observations.sqlite3")
SEQ = socket.SOCK_SEQPACKET | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC
_CREDENTIALS = struct.Struct("=iII")
_SCOPE = struct.Struct("!16sqI32s")
_REQUEST = b"VKP\x01R"
_GRANT = b"VKP\x01G"
_DATA = b"VKP\x01D"
_NONCE = 16
_BODY = _SCOPE.size + 2 * _NONCE + 8
_MAX_TX = 20 * 60 * 10**9
RX_GRACE = 3 * 60 * 10**9
ENROLLMENT = ContextVar("vk_peer_enrollment", default=None)
DISABLED = object()


@dataclass(frozen=True)
class PeerIdentity:
    uid: int
    gid: int
    cgroup: bytes
    argv: bytes
    executable: str


def _unit_identity(unit, module, *args):
    python = "/opt/catruler-queue/release/venv/bin/python"
    return PeerIdentity(
        0,
        0,
        f"0::/system.slice/{unit}.service\n".encode(),
        b"\0".join(
            arg.encode() for arg in (python, "-s", "-B", "-m", module, *args, "")
        ),
        "/usr/bin/python3.12",
    )


SUPERVISOR = _unit_identity(
    "catruler-queue", "tools.catruler_queue_supervisor", "--vk-peer-b"
)
BROKER = _unit_identity("catruler-vk-peer", "tools.catruler_vk_peer")


def _supported():
    return (
        platform.system() == "Linux"
        and platform.machine() == "x86_64"
        and struct.calcsize("P") == 8
    )


def peer_credentials(sock):
    return _CREDENTIALS.unpack(
        sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _CREDENTIALS.size)
    )


def live_peer(sock, expected):
    if not _supported():
        raise ValueError("unsupported peer pidfd ABI")
    pid, uid, gid = peer_credentials(sock)
    if pid <= 1 or (uid, gid) != (expected.uid, expected.gid):
        raise ValueError("unexpected control credentials")
    # Linux x86_64 SO_PEERPIDFD. The kernel supplies a CLOEXEC descriptor.
    fd = struct.unpack("=i", sock.getsockopt(socket.SOL_SOCKET, 77, 4))[0]
    try:
        if os.get_inheritable(fd):
            raise ValueError("inheritable peer pidfd")
        poll = select.poll()
        poll.register(fd, select.POLLIN)
        if poll.poll(0):
            raise ValueError("dead control peer")
        proc = os.open(f"/proc/{pid}", os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if os.fstat(proc).st_uid != uid:
                raise ValueError("unexpected proc owner")
            for name, value in (
                ("cgroup", expected.cgroup),
                ("cmdline", expected.argv),
            ):
                with os.fdopen(
                    os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=proc), "rb"
                ) as stream:
                    if stream.read(len(value) + 1) != value:
                        raise ValueError("unexpected control process")
            if os.readlink("exe", dir_fd=proc) != expected.executable:
                raise ValueError("unexpected control executable")
            actual = os.stat("exe", dir_fd=proc)
            pinned = os.stat(expected.executable)
            if (actual.st_dev, actual.st_ino) != (pinned.st_dev, pinned.st_ino):
                raise ValueError("unexpected control executable inode")
        finally:
            os.close(proc)
        if poll.poll(0) or peer_credentials(sock) != (pid, uid, gid):
            raise ValueError("control peer exited")
        return pid, uid, gid
    finally:
        os.close(fd)


def read_frame(sock, maximum, *, rights=False, named=None):
    """Return a nonempty packet and optional owned descriptor, or reject it."""
    raw, ancillary, flags, address = sock.recvmsg(
        maximum, socket.CMSG_SPACE(16), socket.MSG_DONTWAIT | socket.MSG_CMSG_CLOEXEC
    )
    descriptors = array.array("i")
    valid = not (flags & ~socket.MSG_CMSG_CLOEXEC) and (
        address in (None, "", b"") or (named is not None and address == named)
    )
    try:
        for level, kind, data in ancillary:
            if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                tail = len(data) % descriptors.itemsize
                descriptors.frombytes(data[: len(data) - tail])
                valid &= not tail
            else:
                valid = False
        if not valid or len(descriptors) != int(rights) or not raw:
            raise ValueError("invalid peer frame")
        return raw, descriptors.pop() if rights else None
    finally:
        for fd in descriptors:
            os.close(fd)


def scope_key(spec, admin):
    # The canonical admin envelope pins the role configuration and approval.
    if not admin.matches(spec):
        raise ValueError("invalid admin scope")
    generation = sha256(
        b"".join(
            (
                admin.approval.bytes,
                bytes.fromhex(admin.plan),
                bytes.fromhex(admin.configuration),
                admin.expires.isoformat().encode("ascii"),
            )
        )
    ).digest()
    return _SCOPE.pack(spec.occurrence.bytes, *due_key(spec.due), generation)


def validate_request(raw, now):
    if len(raw) != len(_REQUEST) + _BODY - _NONCE or not raw.startswith(_REQUEST):
        raise ValueError("invalid enrollment")
    body = raw[len(_REQUEST) :]
    occurrence, seconds, micros, generation = _SCOPE.unpack_from(body)
    expiry = int.from_bytes(body[-8:])
    challenge = body[_SCOPE.size : -8]
    if (
        not any(occurrence)
        or not any(generation)
        or not any(challenge)
        or not -62135596800 <= seconds <= 253402300799
        or micros >= 1_000_000
        or not now < expiry <= now + _MAX_TX
    ):
        raise ValueError("invalid enrollment scope or expiry")
    return body, expiry


def check_headroom(extra=0):
    try:
        limit, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        return (
            limit != resource.RLIM_INFINITY
            and limit - len(os.listdir("/proc/self/fd")) >= _STOCK_FD_RESERVE + extra
        )
    except OSError:
        return False


def send_frame(sock, raw, fd=None):
    ancillary = (
        []
        if fd is None
        else [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))]
    )
    if sock.sendmsg([raw], ancillary, SEND_FLAGS) != len(raw):
        raise ValueError("partial peer send")


def grant(control, body):
    invocation = uuid4()
    receiver, sender = socket.socketpair(socket.AF_UNIX, SEQ)
    try:
        with sender:
            send_frame(control, _GRANT + body + invocation.bytes, sender.fileno())
        return receiver, invocation
    except BaseException:
        receiver.close()
        raise


def decode_data(raw, body, invocation):
    prefix = _DATA + body + invocation.bytes
    if not raw.startswith(prefix):
        raise ValueError("invalid data binding")
    capsule = raw[len(prefix) :]
    occurrence, seconds, micros, _ = _SCOPE.unpack_from(body)
    packet = decode_capsule(
        capsule, occurrence=UUID(bytes=occurrence), invocation=invocation
    )
    if packet.version != 3 or packet.due != (seconds, micros):
        raise ValueError("invalid data capsule version or due")
    return capsule, packet


REQUEST_SIZE = len(_REQUEST) + _BODY - _NONCE
GRANT_SIZE = len(_GRANT) + _BODY
DATA_SIZE = len(_DATA) + _BODY + MAX_CAPSULE


def seal_enrollment(enrollment):
    # Optional cleanup cannot change the stock decision, even when one close fails.
    sockets = []
    for name in ("control", "tx"):
        with suppress(Exception):
            sock = getattr(enrollment, name)
            if sock is not None:
                sockets.append(sock)
    with suppress(Exception):
        enrollment.state = "closed"
    for name in ("control", "tx"):
        with suppress(Exception):
            setattr(enrollment, name, None)
    for sock in sockets:
        with suppress(Exception):
            sock.close()


class Enrollment:
    """One scheduling-loop owner. No retry after any enrollment or data attempt."""

    def __init__(self, *, fixture=None):
        # Explicit socket path, expected live broker and monotonic clock for offline tests.
        self.path, self.broker, self.clock = fixture or (CONTROL, BROKER, monotonic_ns)
        self.fixture = fixture is not None
        self.state = "initial"
        self.control = self.tx = None

    def close(self):
        seal_enrollment(self)

    def spawn_budget(self, extra=0):
        try:
            if self.control is not None or self.tx is not None:
                if self.clock() >= self.expiry or not check_headroom(extra):
                    seal_enrollment(self)
        except Exception:
            seal_enrollment(self)

    def tick(self, spec, admin, at):
        try:
            if self.state == "ready" and self.clock() >= self.expiry:
                seal_enrollment(self)
            if self.state not in ("initial", "requested"):
                return
            if admin is None or at >= spec.prepare_at:
                self.close()
                return
            remaining = min(spec.deadline, admin.expires) - at
            if self.state == "initial" and remaining > timedelta(minutes=20):
                return
            if remaining <= timedelta(0) or not check_headroom(5):
                self.close()
            elif self.state == "initial":
                self._request(spec, admin, at)
            else:
                prepare_cutoff = (
                    self.clock()
                    + (spec.prepare_at - at) // timedelta(microseconds=1) * 1000
                )
                self._checkout(min(prepare_cutoff, self.prepare_cutoff))
        except Exception:
            seal_enrollment(self)

    def _request(self, spec, admin, at):
        remaining = min(spec.deadline, admin.expires) - at
        if not timedelta(0) < remaining <= timedelta(minutes=20):
            raise ValueError("enrollment outside bounded window")
        now = self.clock()
        self.expiry = now + remaining // timedelta(microseconds=1) * 1000
        self.prepare_cutoff = (
            now + (spec.prepare_at - at) // timedelta(microseconds=1) * 1000
        )
        self.scope = scope_key(spec, admin)
        self.body = self.scope + uuid4().bytes + self.expiry.to_bytes(8)
        protected_parent(self.path, self.broker.uid, ancestors=not self.fixture)
        protected_leaf(self.path, self.broker.uid, stat.S_ISSOCK)
        self.control = socket.socket(socket.AF_UNIX, SEQ)
        self.control.connect(str(self.path))
        if self.control.getpeername() != str(self.path):
            raise ValueError("unexpected control path")
        self.peer = live_peer(self.control, self.broker)
        if self.clock() >= self.prepare_cutoff:
            raise ValueError("missed enrollment window")
        send_frame(self.control, _REQUEST + self.body)
        self.state = "requested"

    def _checkout(self, prepare_cutoff):
        if self.clock() >= min(
            prepare_cutoff, self.expiry
        ) or self.control.getpeername() != str(self.path):
            raise ValueError("expired or foreign grant")
        if live_peer(self.control, self.broker) != self.peer:
            raise ValueError("control peer changed")
        raw, fd = read_frame(
            self.control, GRANT_SIZE, rights=True, named=str(self.path)
        )
        try:
            self.tx = socket.socket(fileno=fd)
        except BaseException:
            os.close(fd)
            raise
        if (
            len(raw) != GRANT_SIZE
            or raw[:-_NONCE] != _GRANT + self.body
            or self.tx.family != socket.AF_UNIX
            or self.tx.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE)
            != socket.SOCK_SEQPACKET
            or self.tx.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN)
            or self.tx.getsockname() not in ("", b"")
            or self.tx.getpeername() not in ("", b"")
            or peer_credentials(self.tx) != self.peer
            or os.get_inheritable(fd)
            or os.get_blocking(fd)
            or self.clock() >= min(prepare_cutoff, self.expiry)
        ):
            raise ValueError("invalid grant")
        self.invocation = UUID(bytes=raw[-_NONCE:])
        if not self.invocation.int:
            raise ValueError("invalid invocation")
        # A queued second grant is a protocol failure. Never retain its rights.
        try:
            duplicate = self.control.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT)
        except BlockingIOError:
            duplicate = b""
        if duplicate:
            raise ValueError("duplicate grant")
        self.control.close()
        self.control = None
        self.state = "ready"

    def eligible(self, spec, admin):
        try:
            if (
                self.state == "ready"
                and admin is not None
                and self.clock() < self.expiry
                and scope_key(spec, admin) == self.scope
                and check_headroom(3)
            ):
                return True
        except Exception:
            pass
        seal_enrollment(self)
        return False

    def forward(self, receiver, peer):
        try:
            if self.state != "ready" or self.clock() >= self.expiry:
                return
            received = receive(receiver)
            if received is None or received[1] != peer:
                return
            raw = _DATA + self.body + self.invocation.bytes + received[0]
            decode_data(raw, self.body, self.invocation)
            if self.clock() < self.expiry:
                send_frame(self.tx, raw)
        except Exception:
            pass
        finally:
            seal_enrollment(self)
