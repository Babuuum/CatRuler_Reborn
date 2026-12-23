"""Offline diagnostic fixtures using synthetic scopes and real Linux IPC."""

import array
import asyncio
import os
import socket
import sqlite3
import subprocess
import sys
from contextlib import ExitStack, closing, nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from app.publication_queue import vk_diagnostic_ipc as ipc
from app.publication_queue import vk_diagnostics as diag
from app.publication_queue.child_protocol import decode_status
from tools import catruler_queue_run as child
from tools import catruler_queue_supervisor as supervisor
from tools import catruler_vk_observer as observer

DUE = datetime(2026, 1, 1, microsecond=7, tzinfo=UTC)
SLOT = UUID(int=1)
ATTEMPT = UUID(int=2)
OWNER = UUID(int=3)
SPEC = SimpleNamespace(occurrence=SLOT, due=DUE, target="synthetic")
LEASE = SimpleNamespace(
    attempt=SimpleNamespace(key=ATTEMPT),
    owner=OWNER,
    epoch=4,
    due=DUE,
    target=SPEC.target,
)
PEER = (os.getpid(), os.getuid(), os.getgid())


def packet(run, op=diag.Op.GRANT):
    collector = diag.Collector(SPEC.target, DUE, SLOT, run)
    with diag.collect(collector):
        if op is diag.Op.VERIFY:
            with diag.operation(LEASE, op, known_post=42):
                diag.mark(diag.Mark.INNER)
                diag.headers(200)
        else:
            with diag.operation(LEASE, op, 1):
                diag.mark(diag.Mark.INNER)
                diag.headers(502)
    return diag.capsule(collector)


def pair(stack):
    receiver, sender = socket.socketpair(socket.AF_UNIX, ipc._SOCKET_TYPE)
    stack.enter_context(receiver)
    stack.enter_context(sender)
    receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
    return ipc.Handoff(receiver, sender, uuid4())


def listener(path, stack):
    return stack.enter_context(
        observer.open_listener(path, uid=PEER[1], ancestors=False)
    )


def test_exact_wire_and_stock_scope():
    run = uuid4()
    raw = packet(run, diag.Op.VERIFY)
    decoded = diag.decode_capsule(raw, occurrence=SLOT, due=DUE, invocation=run)
    stock = diag.StockScope(SLOT, DUE, ATTEMPT, OWNER, 4, "wall", 0, 1, 42)
    assert diag.correlate(decoded, stock) == decoded.records
    for changes in (
        {"known_post": 43},
        {"attempt": uuid4()},
        {"owner": uuid4()},
        {"epoch": 5},
        {"occurrence": uuid4()},
        {"due": DUE + timedelta(microseconds=1)},
        {"stage": "temp"},
        {"ordinal": 1},
        {"seq": 2},
    ):
        assert (
            diag.correlate(decoded, replace(stock, **changes))
            == diag.ABSENT_NOT_OBSERVED
        )
    for expected in (
        {"occurrence": uuid4()},
        {"invocation": uuid4()},
        {"due": DUE.replace(microsecond=0)},
    ):
        with pytest.raises(ValueError):
            diag.decode_capsule(raw, **expected)
    legacy = bytes([1]) + raw[1:-10]
    assert decoded.version == 3
    assert diag.decode_capsule(legacy).version == 1
    assert diag.decode_capsule(bytes([2]) + raw[1:-2]).version == 2
    assert (
        diag.correlate(diag.decode_capsule(legacy), stock) == diag.ABSENT_NOT_OBSERVED
    )


@pytest.mark.parametrize(
    "index,value",
    [
        (0, bytes(16)),
        (1, bytes(16)),
        (2, 0),
        (3, 0),
        (4, 4),
        (5, 6),
        (7, int(diag.Mark.GRANT_ARMED)),
        (7, int(diag.Mark.BOUND_OK)),
        (7, 0),
        (8, 600),
        (9, 255),
        (10, 1),
        (11, 42),
        (12, 5),
        (13, 30),
    ],
)
def test_bad_records(index, value):
    raw = packet(uuid4())
    fields = list(diag._RECORD_V3.unpack_from(raw, diag._CAPSULE.size))
    fields[index] = value
    with pytest.raises(ValueError):
        diag.decode_capsule(raw[: diag._CAPSULE.size] + diag._RECORD_V3.pack(*fields))


def test_bad_frames_duplicates_and_cross_attempts():
    raw = packet(uuid4())
    header = raw[: diag._CAPSULE.size]
    record = raw[diag._CAPSULE.size :]
    pair_header = header[:-1] + bytes([2])
    different_attempt = uuid4().bytes + record[16:40] + bytes([2]) + record[41:]
    for invalid in (
        raw[:-1],
        raw + b"x",
        bytes([4]) + raw[1:],
        header[:-1] + bytes([0]),
        pair_header + record + record,
        pair_header + record + different_attempt,
    ):
        with pytest.raises(ValueError):
            diag.decode_capsule(invalid)


def test_pipe_credential_truncation_and_rights_disposal():
    with ExitStack() as stack:
        channel = pair(stack)
        raw = packet(channel.invocation)
        channel.sender.send(raw)
        assert ipc.receive(channel.receiver) == (raw, PEER)
        read_fd, write_fd = os.pipe()
        stack.callback(os.close, read_fd)
        stack.callback(os.close, write_fd)
        before = set(os.listdir("/proc/self/fd"))
        for count, payload in ((1, raw), (32, raw), (1, b"x" * (diag.MAX_CAPSULE + 1))):
            rights = array.array("i", [read_fd] * count)
            channel.sender.sendmsg(
                [payload], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)]
            )
            assert ipc.receive(channel.receiver) is None
            assert set(os.listdir("/proc/self/fd")) == before
        channel.sender.send(raw)
        assert ipc.receive(channel.receiver) == (raw, PEER)


def test_child_receipt_uses_real_subprocess_pid_and_pass_fd():
    with ExitStack() as stack:
        channel = pair(stack)
        raw = packet(channel.invocation)
        fd = channel.sender.fileno()
        program = """
import os, socket, sys
fd = int(sys.argv[1])
os.set_inheritable(fd, False)
with socket.socket(fileno=fd) as sock:
    sock.send(bytes.fromhex(sys.argv[2]), socket.MSG_DONTWAIT | socket.MSG_NOSIGNAL)
print("confirmed")
"""
        with subprocess.Popen(
            [sys.executable, "-I", "-S", "-B", "-c", program, str(fd), raw.hex()],
            pass_fds=(fd,),
            stdout=subprocess.PIPE,
        ) as proc:
            token, _ = proc.communicate(timeout=5)
        assert decode_status("run-once", token, proc.returncode) == "confirmed"
        assert ipc.receive(channel.receiver) == (raw, (proc.pid, *PEER[1:]))
        assert ipc.receive(channel.receiver) is None


@pytest.mark.parametrize("cleanup_ok", [True, False])
def test_child_advice_only_after_close(monkeypatch, cleanup_ok):
    with ExitStack() as stack:
        channel = pair(stack)

        class Spec:
            entry_source = child.RESOLVER
            occurrence, due, target = SLOT, DUE, SPEC.target

            def valid(self):
                return True

        class Runtime:
            spec = Spec()

            async def publish_once(self):
                with diag.operation(LEASE, diag.Op.GRANT, 1):
                    diag.mark(diag.Mark.CLIENT)
                return "confirmed"

            async def aclose(self):
                assert ipc.receive(channel.receiver) is None
                if not cleanup_ok:
                    raise RuntimeError

        async def resolve(*args, **kwargs):
            return Runtime()

        monkeypatch.setattr(child, "RuntimeSpec", Spec)
        monkeypatch.setattr(child, "Runtime", Runtime)
        monkeypatch.setattr(child, "read_spec", lambda _: Runtime.spec)
        monkeypatch.setattr(child, "resolve_runtime", resolve)
        fd = channel.sender.fileno()
        os.set_inheritable(fd, True)
        args = child.parse(
            [
                "run-once",
                "--spec-fd",
                "1",
                "--provision-fd",
                "2",
                "--vk-diagnostic-fd",
                str(fd),
                "--vk-diagnostic-invocation",
                str(channel.invocation),
            ]
        )
        assert asyncio.run(child.execute(args)) == "confirmed"
        assert not os.get_inheritable(fd)
        received = ipc.receive(channel.receiver)
        if cleanup_ok:
            assert received[1] == PEER
            assert diag.decode_capsule(received[0], invocation=channel.invocation)
        else:
            assert received is None
        assert ipc.receive(channel.receiver) is None
        args.vk_diagnostic_fd = "badfd"
        args.vk_diagnostic_invocation = "badinvocation"
        assert asyncio.run(child.execute(args)) == "confirmed"
        assert ipc.receive(channel.receiver) is None


@pytest.fixture
def spool(tmp_path):
    tmp_path.chmod(0o700)
    path = tmp_path / "observer.sqlite"
    path.touch(mode=0o600)
    return path


def test_persistence_replay_and_busy_sink(spool, monkeypatch):
    destination = spool.with_name("observer.sock")
    with ExitStack() as stack:
        sock = listener(destination, stack)
        channel = pair(stack)
        raw = packet(channel.invocation)
        with closing(observer.open_spool(spool, uid=PEER[1], ancestors=False)) as db:
            assert db.execute("PRAGMA synchronous").fetchone() == (2,)
            for peer, payload in (((-1, *PEER[1:]), raw), (PEER, packet(uuid4()))):
                channel.sender.send(payload)
                with pytest.raises(ValueError) if peer == PEER else nullcontext():
                    channel.forward(SPEC, peer, destination)
                assert not observer.store_one(
                    sock, db, peer_allowed=lambda p: p == PEER
                )
            channel.sender.send(raw)
            channel.forward(SPEC, PEER, destination)
            assert not observer.store_one(sock, db)
            channel.sender.send(raw)
            channel.forward(SPEC, PEER, destination)
            assert observer.store_one(sock, db, peer_allowed=lambda p: p == PEER)
            first = db.execute("SELECT arrived_ns, packet FROM observation").fetchone()
            assert first[0] > 0 and first[1] == raw
            decoded = diag.decode_capsule(
                first[1],
                occurrence=SPEC.occurrence,
                due=SPEC.due,
                invocation=channel.invocation,
            )
            stock = diag.StockScope(SLOT, DUE, ATTEMPT, OWNER, 4, "temp", 1, 1)
            assert diag.correlate(decoded, stock) == decoded.records
        with closing(observer.open_spool(spool, uid=PEER[1], ancestors=False)) as db:
            assert (
                db.execute("SELECT arrived_ns, packet FROM observation").fetchone()
                == first
            )
            channel.sender.send(packet(channel.invocation, diag.Op.VERIFY))
            channel.forward(SPEC, PEER, destination)
            assert not observer.store_one(sock, db, peer_allowed=lambda p: p == PEER)
            with closing(sqlite3.connect(spool)) as lock:
                lock.execute("BEGIN EXCLUSIVE")
                with socket.socket(socket.AF_UNIX, ipc._SOCKET_TYPE) as relay:
                    relay.sendto(packet(uuid4()), ipc.SEND_FLAGS, str(destination))
                assert not observer.store_one(
                    sock, db, peer_allowed=lambda p: p == PEER
                )
            monkeypatch.setattr(observer, "_MAX_RECORDS", 1)
            with socket.socket(socket.AF_UNIX, ipc._SOCKET_TYPE) as relay:
                relay.sendto(packet(uuid4()), ipc.SEND_FLAGS, str(destination))
            assert not observer.store_one(sock, db, peer_allowed=lambda p: p == PEER)
            assert db.execute(
                "SELECT arrived_ns, packet FROM observation"
            ).fetchall() == [first]


def test_listener_credential_and_malformed_drops(spool):
    with (
        observer.open_listener(
            spool.with_suffix(".sock"), uid=PEER[1], ancestors=False
        ) as sock,
        closing(observer.open_spool(spool, uid=PEER[1], ancestors=False)) as db,
        socket.socket(socket.AF_UNIX, ipc._SOCKET_TYPE) as relay,
    ):
        path = sock.getsockname()
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED) == 1

        def allowed(peer):
            return peer == PEER

        subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-B",
                "-c",
                "import socket, sys; "
                "s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM); "
                "s.sendto(bytes.fromhex(sys.argv[2]), sys.argv[1])",
                path,
                packet(uuid4()).hex(),
            ],
            check=True,
        )
        assert not observer.store_one(sock, db, peer_allowed=allowed)
        relay.sendto(b"malformed", path)
        assert not observer.store_one(sock, db, peer_allowed=allowed)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 0)
        relay.sendto(packet(uuid4()), path)
        assert not observer.store_one(sock, db, peer_allowed=allowed)
        assert db.execute("SELECT count(*) FROM observation").fetchone() == (0,)


def test_protected_spool_rejects_bad_metadata(spool):
    alias = spool.with_name("alias.sqlite")
    alias.symlink_to(spool)
    with pytest.raises(ValueError):
        observer.open_spool(alias, uid=PEER[1], ancestors=False)
    alias.unlink()
    alias.hardlink_to(spool)
    with pytest.raises(ValueError):
        observer.open_spool(spool, uid=PEER[1], ancestors=False)


@pytest.mark.parametrize("sink", ["absent", "slow", "full", "bad_fence", "bad_token"])
def test_supervisor_stock_lifecycle_with_real_datagrams(tmp_path, monkeypatch, sink):
    tmp_path.chmod(0o700)
    destination = tmp_path / "observer.sock"
    with ExitStack() as stack:
        channel = pair(stack)
        raw = packet(channel.invocation)
        if sink != "absent":
            sock = listener(destination, stack)
        if sink == "full":
            with socket.socket(socket.AF_UNIX, ipc._SOCKET_TYPE) as filler:
                with pytest.raises(BlockingIOError):
                    for _ in range(1024):
                        filler.sendto(b"dummy", ipc.SEND_FLAGS, str(destination))
        events = []

        def spawn(argv, **kwargs):
            fd, payload = argv
            token = b"wrong\n" if sink == "bad_token" else b"confirmed\n"
            program = (
                "import os,socket,sys;"
                "s=socket.socket(fileno=int(sys.argv[1]));"
                "s.send(bytes.fromhex(sys.argv[2]));"
                f"os.write(1, {token!r})"
            )
            return original_spawn(
                [sys.executable, "-I", "-S", "-B", "-c", program, fd, payload],
                pass_fds=kwargs["pass_fds"],
                stdout=subprocess.PIPE,
            )

        cleanup = supervisor._owned_cleanup

        def cleaned(proc, photo, server):
            result = cleanup(proc, photo, server)
            assert result and proc.stdout.closed and proc.returncode == 0
            events.append("reaped")
            return result

        def clear(*_):
            assert events == ["reaped"]
            events.append("fence")
            if sink == "bad_fence":
                raise OSError

        def forward(spec, peer):
            assert events == ["reaped", "fence"]
            events.append("forward")
            channel.forward(spec, peer, destination)

        # Keep the actual stock pipe parser and cleanup. The process fixture
        # only replaces the production executable and UID switch.
        original_spawn = subprocess.Popen
        monkeypatch.setattr(supervisor.subprocess, "Popen", spawn)
        monkeypatch.setattr(supervisor, "_owned_cleanup", cleaned)
        fd = channel.sender.fileno()
        status = supervisor._launch_owned(
            SPEC,
            None,
            None,
            None,
            None,
            None,
            None,
            SimpleNamespace(pw_uid=PEER[1], pw_gid=PEER[2]),
            "run-once",
            None,
            [str(fd), raw.hex()],
            (fd,),
            SimpleNamespace(clear=clear),
            1,
            b"fixture",
            diagnostics=SimpleNamespace(sender=channel.sender, forward=forward),
        )
        assert status == {
            "bad_fence": "cleanup_unresolved",
            "bad_token": "child_unresolved",
        }.get(sink, "confirmed")
        assert ("forward" in events) == (sink not in ("bad_fence", "bad_token"))
        if sink == "slow":
            assert ipc.receive(sock) == (raw, PEER)


def test_handoff_setup_is_optional_and_private(tmp_path, monkeypatch):
    destination = tmp_path / "observer.sock"
    tmp_path.chmod(0o700)
    monkeypatch.setattr(ipc, "SOCKET_PATH", destination)
    check_parent, check_leaf = ipc.protected_parent, ipc.protected_leaf
    monkeypatch.setattr(
        ipc,
        "protected_parent",
        lambda path, _: check_parent(path, PEER[1], ancestors=False),
    )
    monkeypatch.setattr(
        ipc, "protected_leaf", lambda path, _, kind: check_leaf(path, PEER[1], kind)
    )
    with ExitStack() as stack:
        assert ipc.open_handoff(stack) is None
        listener(destination, stack)
        destination.chmod(0o666)
        assert ipc.open_handoff(stack) is None
        destination.chmod(0o600)
        handoff = ipc.open_handoff(stack)
        another = ipc.open_handoff(stack)
        assert another.invocation != handoff.invocation
        receiver, sender = handoff.receiver, handoff.sender
        for sock in (receiver, sender):
            assert not os.get_inheritable(sock.fileno())
            assert not os.get_blocking(sock.fileno())
            assert sock.getsockname() == sock.getpeername() == ""
        assert receiver.getsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED) == 1
        sender.send(packet(handoff.invocation))
        assert ipc.receive(another.receiver) is None
    assert receiver.fileno() == sender.fileno() == -1


def test_full_first_slice_wire_and_temp_intent_mapping():
    collector = diag.Collector(SPEC.target, DUE, SLOT)
    with diag.collect(collector):
        for ordinal in range(1, 5):
            for seq in range(1, 4):
                with diag.operation(LEASE, diag.Op.GRANT, ordinal, seq):
                    diag.mark(
                        diag.Mark.INNER
                        | diag.Mark.JSON_OK
                        | diag.Mark.SHAPE_OK
                        | diag.Mark.OK
                    )
                    diag.headers(200)
                with diag.operation(LEASE, diag.Op.UPLOAD, ordinal, seq):
                    diag.mark(diag.Mark.INNER | diag.Mark.RETRY)
                    diag.headers(503)
            with diag.operation(LEASE, diag.Op.SAVE, ordinal):
                diag.mark(diag.Mark.GATE)
        with diag.operation(LEASE, diag.Op.WALL):
            diag.mark(diag.Mark.CLIENT)
        with diag.operation(LEASE, diag.Op.VERIFY, known_post=42):
            diag.mark(diag.Mark.TIMING_OK | diag.Mark.CAPTION_OK | diag.Mark.PHOTOS_OK)
            diag.mark(diag.Mark.MATCH | diag.Mark.CONFIRMED)
    raw = diag.capsule(collector)
    assert len(raw) == diag.MAX_CAPSULE
    decoded = diag.decode_capsule(raw)
    assert len(decoded.records) == 30
    stock = diag.StockScope(SLOT, DUE, ATTEMPT, OWNER, 4, "temp", 2, 3)
    records = diag.correlate(decoded, stock)
    assert [record.association.op for record in records] == [
        diag.Op.GRANT,
        diag.Op.UPLOAD,
    ]
    assert all(
        record.association.ordinal == 2 and record.association.seq == 3
        for record in records
    )


def test_handoff_releases_pair_on_passcred_failure(tmp_path, monkeypatch):
    destination = tmp_path / "observer.sock"
    tmp_path.chmod(0o700)
    monkeypatch.setattr(ipc, "SOCKET_PATH", destination)
    check_parent, check_leaf = ipc.protected_parent, ipc.protected_leaf
    monkeypatch.setattr(
        ipc,
        "protected_parent",
        lambda path, _: check_parent(path, PEER[1], ancestors=False),
    )
    monkeypatch.setattr(
        ipc, "protected_leaf", lambda path, _, kind: check_leaf(path, PEER[1], kind)
    )

    attempts = []

    def fail_passcred(sock, level, option, value):
        attempts.append((sock, level, option, value))
        raise OSError("synthetic setsockopt failure")

    with ExitStack() as stack:
        listener(destination, stack)
        monkeypatch.setattr(socket.socket, "setsockopt", fail_passcred)
        before = set(os.listdir("/proc/self/fd"))
        assert ipc.open_handoff(stack) is None
        ((receiver, level, option, value),) = attempts
        assert (level, option, value) == (socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        assert receiver.fileno() == -1
        assert set(os.listdir("/proc/self/fd")) == before


def test_handoff_preserves_stock_popen_under_real_fd_limit(tmp_path):
    tmp_path.chmod(0o700)
    # This child owns the only RLIMIT change. Use the real pair factory and
    # filesystem checks, scoped to a synthetic AF_UNIX recipient.
    program = """
import os
import resource
import socket
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

from app.publication_queue import vk_diagnostic_ipc as ipc

path = Path(sys.argv[1])
parent, leaf = ipc.protected_parent, ipc.protected_leaf
with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as listener:
    listener.bind(str(path))
    path.chmod(0o600)
    before = set(os.listdir("/proc/self/fd"))
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    # Five slots for DEVNULL, stdout pipe and Popen's errpipe.
    constrained = max(map(int, before)) + 5
    assert soft == resource.RLIM_INFINITY or soft >= constrained
    resource.setrlimit(resource.RLIMIT_NOFILE, (constrained, hard))

    def launch(fds=()):
        with subprocess.Popen(
            [sys.executable, "-I", "-S", "-B", "-c",
             "import os; os.write(1, b'confirmed\\\\n')"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, pass_fds=fds, start_new_session=True,
        ) as proc:
            assert proc.communicate(timeout=10)[0] == b"confirmed\\n"
            assert proc.returncode == 0

    launch()
    with ExitStack() as stack, patch.object(ipc, "SOCKET_PATH", path), patch.object(
        ipc, "protected_parent", lambda p, _: parent(p, os.getuid(), ancestors=False)
    ), patch.object(ipc, "protected_leaf", lambda p, _, kind: leaf(p, os.getuid(), kind)):
        handoff = ipc.open_handoff(stack)
        assert handoff is None
        assert set(os.listdir("/proc/self/fd")) == before
        launch()
    assert set(os.listdir("/proc/self/fd")) == before
"""
    subprocess.run(
        [sys.executable, "-B", "-c", program, str(tmp_path / "observer.sock")],
        check=True,
        timeout=30,
    )
