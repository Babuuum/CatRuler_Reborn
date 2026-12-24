"""Offline B-only tests. All sockets and the spool are disposable."""

import array
import errno
import os
import select
import socket
import subprocess
import sys
import threading
from contextlib import ExitStack, closing, nullcontext
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from time import monotonic_ns
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from app.publication_queue import vk_diagnostic_ipc as ipc
from app.publication_queue import vk_diagnostic_peer as peer
from app.publication_queue.admin_prep import AdminEnvelope
from f6_tests.test_vk_diagnostic_observer import DUE, SPEC, packet
from tools import catruler_queue_supervisor as supervisor
from tools import catruler_vk_observer as observer
from tools import catruler_vk_peer as broker

UID, GID = os.getuid(), os.getgid()
SCOPE = SimpleNamespace(
    **vars(SPEC),
    prepare_at=DUE.replace(microsecond=0),
    deadline=DUE + timedelta(minutes=5),
    plan_hash=lambda: "ab" * 32,
)
ADMIN = AdminEnvelope(UUID(int=4), SCOPE.plan_hash(), "cd" * 32, SCOPE.deadline)
EARLY = SCOPE.prepare_at - timedelta(seconds=2)


def identity(pid):
    proc = Path(f"/proc/{pid}")
    return peer.PeerIdentity(
        UID,
        GID,
        (proc / "cgroup").read_bytes(),
        (proc / "cmdline").read_bytes(),
        os.readlink(proc / "exe"),
    )


def ready_read(stream):
    assert select.select([stream], [], [], 5)[0]
    return stream.readline()


def require_pidfd():
    if not peer._supported():
        pytest.skip("B requires the Linux x86_64 peer pidfd ABI")
    left, right = socket.socketpair(socket.AF_UNIX, peer.SEQ)
    with left, right:
        try:
            fd = int.from_bytes(
                left.getsockopt(socket.SOL_SOCKET, 77, 4), sys.byteorder
            )
        except OSError as exc:
            if exc.errno not in (errno.EPERM, errno.ENOPROTOOPT):
                raise
            pytest.skip(f"local kernel policy or ABI blocks SO_PEERPIDFD: {exc.errno}")
        os.close(fd)


def open_local(stack, tmp_path):
    require_pidfd()
    path = tmp_path / "peer.sock"
    try:
        listener = broker.open_listener(fixture=(path, UID))
    except PermissionError as exc:
        if exc.errno != errno.EPERM:
            raise
        pytest.skip("local sandbox blocks Unix bind")
    return path, stack.enter_context(listener)


@pytest.fixture
def local(tmp_path):
    tmp_path.chmod(0o700)
    spool = tmp_path / "spool.sqlite"
    spool.touch(mode=0o600)
    with ExitStack() as stack:
        path, listener = open_local(stack, tmp_path)
        yield path, listener, spool


def open_spool(spool):
    return observer.open_spool(spool, uid=UID, ancestors=False)


def issue(listener, stack, expected):
    control, _ = listener.accept()
    with control:
        assert peer.live_peer(control, expected)
        raw, _ = peer.read_frame(control, peer.REQUEST_SIZE)
        body, expiry = peer.validate_request(raw, monotonic_ns())
        receiver, invocation = peer.grant(control, body)
    return stack.enter_context(receiver), body, invocation, expiry


def test_private_grants_persist_after_actual_sender_reap(local):
    require_pidfd()
    path, listener, spool = local
    # Pipes only coordinate the fixture. They make it impossible for the
    # receiver to drain DATA before the enrolled supervisor stand-in exits.
    program = """
import os, sys
from pathlib import Path
from time import monotonic_ns
from datetime import datetime
from types import SimpleNamespace
from uuid import UUID
from app.publication_queue import vk_diagnostic_peer as peer
from app.publication_queue.admin_prep import AdminEnvelope

path, slot, due, prepare, deadline, raw = sys.argv[1:]
proc = Path(f'/proc/{os.getppid()}')
broker = peer.PeerIdentity(os.getuid(), os.getgid(), (proc/'cgroup').read_bytes(),
                           (proc/'cmdline').read_bytes(), os.readlink(proc/'exe'))
spec = SimpleNamespace(occurrence=UUID(slot), due=datetime.fromisoformat(due),
                       prepare_at=datetime.fromisoformat(prepare),
                       deadline=datetime.fromisoformat(deadline),
                       plan_hash=lambda: 'ab'*32)
admin = AdminEnvelope(UUID(int=4), spec.plan_hash(), 'cd'*32, spec.deadline)
enrollment = peer.Enrollment(fixture=(Path(path), broker, monotonic_ns))
from datetime import timedelta
at = spec.prepare_at - timedelta(seconds=2)
enrollment.tick(spec, admin, at)
assert enrollment.state == 'requested'
print('requested', flush=True)
assert sys.stdin.readline() == 'checkout\\n'
enrollment.tick(spec, admin, at + timedelta(seconds=1))
assert enrollment.state == 'ready'
raw = bytes.fromhex(raw)
capsule = raw[:1] + enrollment.invocation.bytes + raw[17:]
peer.send_frame(enrollment.tx, peer._DATA + enrollment.body
                + enrollment.invocation.bytes + capsule)
enrollment.close()
"""
    expected = []
    with closing(open_spool(spool)) as db:
        for _ in range(24):
            seed = packet(uuid4())
            with ExitStack() as stack:
                proc = stack.enter_context(
                    subprocess.Popen(
                        [
                            sys.executable,
                            "-B",
                            "-c",
                            program,
                            str(path),
                            str(SPEC.occurrence),
                            DUE.isoformat(),
                            SCOPE.prepare_at.isoformat(),
                            SCOPE.deadline.isoformat(),
                            seed.hex(),
                        ],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                    )
                )
                stack.callback(lambda: proc.poll() is None and proc.kill())
                assert ready_read(proc.stdout) == b"requested\n"
                receiver, body, invocation, expiry = issue(
                    listener, stack, identity(proc.pid)
                )
                proc.stdin.write(b"checkout\n")
                proc.stdin.flush()
                assert proc.wait(timeout=5) == 0
                with pytest.raises(ChildProcessError):
                    os.waitpid(proc.pid, os.WNOHANG)
                assert broker.store_data(
                    receiver, db, body, invocation, expiry + peer.RX_GRACE
                )
                assert not broker.store_data(
                    receiver, db, body, invocation, expiry + peer.RX_GRACE
                )
                expected.append(
                    (invocation.bytes, seed[:1] + invocation.bytes + seed[17:])
                )
    with closing(open_spool(spool)) as reopened:
        assert reopened.execute(
            "SELECT invocation, packet FROM observation ORDER BY invocation"
        ).fetchall() == sorted(expected)


@pytest.mark.parametrize("count", [1, 2, 20])
def test_unexpected_and_truncated_rights_close_fds(count):
    with ExitStack() as stack:
        left, right = socket.socketpair(socket.AF_UNIX, peer.SEQ)
        stack.enter_context(left)
        stack.enter_context(right)
        before = set(os.listdir("/proc/self/fd"))
        right.sendmsg(
            [b"data"],
            [
                (
                    socket.SOL_SOCKET,
                    socket.SCM_RIGHTS,
                    array.array("i", [right.fileno()] * count),
                )
            ],
        )
        with pytest.raises(ValueError):
            peer.read_frame(left, 4, rights=count != 1)
        assert set(os.listdir("/proc/self/fd")) == before


def test_foreign_identity_and_scope(local):
    require_pidfd()
    path, listener, _ = local
    expected = identity(os.getpid())
    enrollment = peer.Enrollment(fixture=(path, expected, monotonic_ns))
    with ExitStack() as stack:
        stack.callback(enrollment.close)
        enrollment.tick(SCOPE, ADMIN, EARLY)
        control, _ = listener.accept()
        with control:
            for field, value in (
                ("uid", UID + 1),
                ("cgroup", b"wrong"),
                ("argv", b"wrong"),
                ("executable", "/wrong"),
            ):
                with pytest.raises(ValueError):
                    peer.live_peer(control, replace(expected, **{field: value}))
            raw, _ = peer.read_frame(control, peer.REQUEST_SIZE)
            body, _ = peer.validate_request(raw, monotonic_ns())
            receiver, invocation = peer.grant(control, body)
            stack.enter_context(receiver)
        enrollment.tick(SCOPE, ADMIN, EARLY + timedelta(seconds=1))
        assert enrollment.eligible(SCOPE, ADMIN)
        correct = peer._DATA + body + invocation.bytes + packet(invocation)
        assert peer.decode_data(correct, body, invocation)[1].run == invocation
        with pytest.raises(ValueError):
            peer.decode_data(correct, body, uuid4())
        with pytest.raises(ValueError):
            peer.decode_data(
                correct[: -len(packet(invocation))] + packet(uuid4()), body, invocation
            )
        assert not enrollment.eligible(SCOPE, replace(ADMIN, approval=uuid4()))
        enrollment.tick(SCOPE, ADMIN, EARLY)
        assert enrollment.state == "closed"


@pytest.mark.parametrize(
    "case",
    [
        "default",
        "cold",
        "absent",
        "unready",
        "held",
        "pressure",
        "stalled",
        "full",
        "healthy",
        "bad_fence",
    ],
)
def test_stock_popen_status_and_no_private_fd_in_exec(tmp_path, monkeypatch, case):
    tmp_path.chmod(0o700)
    spool = tmp_path / "spool.sqlite"
    spool.touch(mode=0o600)
    events = []
    with ExitStack() as stack:
        path = tmp_path / "absent.sock"
        if case not in ("default", "cold", "absent", "held", "pressure"):
            path, listener = open_local(stack, tmp_path)
        enroll = (
            None
            if case == "default"
            else peer.Enrollment(
                fixture=(
                    path,
                    identity(os.getpid()),
                    monotonic_ns,
                )
            )
        )
        token = peer.ENROLLMENT.set(enroll)
        stack.callback(peer.ENROLLMENT.reset, token)
        if enroll is not None:
            stack.callback(enroll.close)
            enroll.tick(SCOPE, ADMIN, SCOPE.prepare_at if case == "cold" else EARLY)
        channel = None
        handoff_stack = None
        inode = ""
        if case in ("held", "pressure"):
            rx, tx = socket.socketpair(socket.AF_UNIX, peer.SEQ)
            stack.enter_context(rx)
            stack.enter_context(tx)
            enroll.tx = tx
            enroll.state = "ready"
            enroll.expiry = monotonic_ns() + 10**9
            inode = os.readlink(f"/proc/self/fd/{tx.fileno()}")
            if case == "pressure":
                child_rx, child_tx = socket.socketpair(socket.AF_UNIX, ipc._SOCKET_TYPE)
                handoff_stack = stack.enter_context(ExitStack())
                handoff_stack.enter_context(child_rx)
                handoff_stack.enter_context(child_tx)
                invocation = uuid4()
                channel = ipc.Handoff(child_rx, child_tx, invocation)
                monkeypatch.setattr(peer, "check_headroom", lambda *_: False)
        elif case in ("stalled", "full", "healthy", "bad_fence"):
            receiver, body, invocation, expiry = issue(
                listener, stack, identity(os.getpid())
            )
            enroll.tick(SCOPE, ADMIN, EARLY + timedelta(seconds=1))
            assert enroll.eligible(SCOPE, ADMIN)
            inode = os.readlink(f"/proc/self/fd/{enroll.tx.fileno()}")
            handoff_stack = stack.enter_context(ExitStack())
            channel = ipc.open_handoff(handoff_stack, private_invocation=invocation)
            assert channel is not None
            if case == "full":
                with pytest.raises(BlockingIOError):
                    for _ in range(1024):
                        peer.send_frame(enroll.tx, b"x" * peer.DATA_SIZE)
        elif enroll is not None:
            enroll.tick(SCOPE, ADMIN, EARLY + timedelta(seconds=1))
            assert enroll.state == "closed"

        probe = (
            "import os,sys; p='/proc/self/fd'; "
            "assert not any(os.readlink(f'{p}/{f}') == sys.argv[1] "
            "for f in os.listdir(p) if os.path.islink(f'{p}/{f}')); "
        )
        if case != "pressure":
            assert (
                supervisor.check_output(
                    [sys.executable, "-I", "-S", "-c", probe, inode]
                )
                == ""
            )

        if channel is None:
            options, fds = [], ()
        else:
            fd = channel.sender.fileno()
            options = [
                "--vk-diagnostic-fd",
                str(fd),
                "--vk-diagnostic-invocation",
                str(invocation),
            ]
            fds = (fd,)

        popen = subprocess.Popen

        def spawn(argv, **kwargs):
            expected_fds = fds if case != "pressure" else ()
            assert kwargs["pass_fds"] == expected_fds
            assert argv == (options if expected_fds else [])
            program = probe
            if expected_fds:
                program += (
                    "import socket; "
                    "s=socket.socket(fileno=int(sys.argv[2])); "
                    "s.send(bytes.fromhex(sys.argv[3])); "
                )
            program += "os.write(1, b'confirmed\\n')"
            args = [sys.executable, "-I", "-S", "-c", program, inode]
            if expected_fds:
                args += [str(fd), packet(invocation).hex()]
            proc = popen(args, pass_fds=expected_fds, stdout=subprocess.PIPE)
            events.append(proc)
            return proc

        def clear(*_):
            (proc,) = events
            assert proc.returncode == 0 and proc.stdout.closed
            with pytest.raises(ChildProcessError):
                os.waitpid(proc.pid, os.WNOHANG)
            events.append("fence")
            if case == "bad_fence":
                raise OSError

        monkeypatch.setattr(supervisor.subprocess, "Popen", spawn)
        status = supervisor._launch_owned(
            SCOPE,
            None,
            None,
            None,
            None,
            None,
            None,
            SimpleNamespace(pw_uid=UID, pw_gid=GID),
            "run-once",
            ADMIN,
            options,
            fds,
            SimpleNamespace(clear=clear),
            1,
            b"synthetic",
            diagnostics=channel,
            stock_launch=((), ()),
            handoff_stack=handoff_stack,
        )
        assert status == ("cleanup_unresolved" if case == "bad_fence" else "confirmed")
        assert events[-1] == "fence"
        if case == "held":
            assert enroll.state == "ready" and tx.fileno() >= 0
        if case == "pressure":
            assert enroll.state == "closed" and rx.recv(1) == b""
            assert channel.sender.fileno() == channel.receiver.fileno() == -1
        if case in ("healthy", "stalled", "full", "bad_fence"):
            with closing(open_spool(spool)) as db:
                if case == "stalled":
                    assert not broker.store_data(
                        receiver, db, body, invocation, expiry, clock=lambda: expiry
                    )
                assert broker.store_data(
                    receiver, db, body, invocation, expiry + peer.RX_GRACE
                ) == (case in ("healthy", "stalled"))
                if case == "healthy":
                    enroll.forward(channel.receiver, (events[0].pid, UID, GID))
                    assert not broker.store_data(
                        receiver, db, body, invocation, expiry + peer.RX_GRACE
                    )


def test_real_unnamed_grant_and_post_reap_persistence(tmp_path):
    tmp_path.chmod(0o700)
    spool = tmp_path / "spool.sqlite"
    spool.touch(mode=0o600)
    expiry = monotonic_ns() + 10**9
    body = peer.scope_key(SCOPE, ADMIN) + uuid4().bytes + expiry.to_bytes(8)
    left, right = socket.socketpair(socket.AF_UNIX, peer.SEQ)
    with left, right, ExitStack() as stack:
        receiver, invocation = peer.grant(left, body)
        stack.enter_context(receiver)
        capsule = packet(invocation)
        program = """
import os, socket, sys
from app.publication_queue import vk_diagnostic_peer as peer
with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET, 0, fileno=int(sys.argv[1])) as ctl:
    raw, fd = peer.read_frame(ctl, peer.GRANT_SIZE, rights=True)
    assert raw.startswith(peer._GRANT) and not os.get_inheritable(fd)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET, 0, fileno=fd) as tx:
        peer.send_frame(tx, peer._DATA + raw[len(peer._GRANT):] + bytes.fromhex(sys.argv[2]))
"""
        fd = right.fileno()
        with subprocess.Popen(
            [sys.executable, "-B", "-c", program, str(fd), capsule.hex()],
            pass_fds=(fd,),
        ) as proc:
            right.close()
            assert proc.wait(timeout=5) == 0
            with pytest.raises(ChildProcessError):
                os.waitpid(proc.pid, os.WNOHANG)
        with closing(open_spool(spool)) as db:
            assert broker.store_data(
                receiver, db, body, invocation, expiry + peer.RX_GRACE
            )
            assert not broker.store_data(
                receiver, db, body, invocation, expiry + peer.RX_GRACE
            )
    with closing(open_spool(spool)) as db:
        assert db.execute("SELECT packet FROM observation").fetchall() == [(capsule,)]


@pytest.mark.parametrize(
    "address,allowed,accept",
    [
        (None, "/control", True),
        ("/control", "/control", True),
        ("/foreign", "/control", False),
        ("/control", None, False),
    ],
)
def test_named_frame_policy(address, allowed, accept):
    def recvmsg(*_):
        return b"data", [], 0, address

    sock = SimpleNamespace(recvmsg=recvmsg)
    if accept:
        assert peer.read_frame(sock, 4, named=allowed) == (b"data", None)
    else:
        with pytest.raises(ValueError):
            peer.read_frame(sock, 4, named=allowed)


def test_stock_check_output_closes_capability_under_pressure(monkeypatch):
    rx, tx = socket.socketpair(socket.AF_UNIX, peer.SEQ)
    with rx, tx, ExitStack() as stack:
        enrollment = peer.Enrollment()
        enrollment.tx = tx
        enrollment.expiry = monotonic_ns() + 10**9
        stack.callback(peer.ENROLLMENT.reset, peer.ENROLLMENT.set(enrollment))
        monkeypatch.setattr(peer, "check_headroom", lambda *_: False)
        assert (
            supervisor.check_output(
                [sys.executable, "-I", "-S", "-c", "print('stock')"]
            )
            == "stock\n"
        )
        assert enrollment.state == "closed"
        assert rx.recv(1) == b""


def test_checkout_keeps_first_monotonic_cutoff_on_wall_clock_rollback(monkeypatch):
    enrollment = peer.Enrollment(fixture=(Path("/unused"), None, lambda: 10**9))
    enrollment.state = "requested"
    enrollment.prepare_cutoff = 2 * 10**9
    samples = []
    monkeypatch.setattr(peer, "check_headroom", lambda *_: True)
    monkeypatch.setattr(enrollment, "_checkout", samples.append)
    enrollment.tick(SCOPE, ADMIN, EARLY - timedelta(seconds=1))
    assert samples == [enrollment.prepare_cutoff]


def test_data_requires_exact_scope_and_capsule_version():
    invocation = uuid4()
    now = monotonic_ns()
    body = peer.scope_key(SCOPE, ADMIN) + uuid4().bytes + (now + 1).to_bytes(8)
    capsule = packet(invocation)
    frame = peer._DATA + body + invocation.bytes
    assert peer.decode_data(frame + capsule, body, invocation)[0] == capsule

    # Flip a byte in the occurrence, due seconds, or challenge.
    for offset in (0, 16, peer._SCOPE.size):
        changed = bytearray(body)
        changed[offset] ^= 1
        changed = bytes(changed)
        with pytest.raises(ValueError):
            peer.decode_data(frame + capsule, changed, invocation)
        # Bound occurrence and due still need to agree with the capsule
        # even when the frame prefix is internally consistent.
        if offset < peer._SCOPE.size:
            with pytest.raises(ValueError):
                peer.decode_data(
                    peer._DATA + changed + invocation.bytes + capsule,
                    changed,
                    invocation,
                )

    with pytest.raises(ValueError):
        peer.decode_data(frame + b"\x02" + capsule[1:-2], body, invocation)
    with pytest.raises(ValueError):
        peer.validate_request(peer._REQUEST + body, now + 1)


def _fault(*_args, **_kwargs):
    raise RuntimeError("synthetic optional error")


@pytest.mark.parametrize(
    "method", ["request", "checkout", "budget", "forward", "eligible", "clock"]
)
def test_optional_enrollment_methods_fail_closed_without_throwing(monkeypatch, method):
    e = peer.Enrollment(fixture=(None, None, lambda: 0))
    left, right = socket.socketpair(socket.AF_UNIX, peer.SEQ)
    with left, right:
        e.tx = left
        e.expiry = 10**9
        monkeypatch.setattr(peer, "check_headroom", lambda *_: True)
        if method == "request":
            monkeypatch.setattr(e, "_request", _fault)
            e.tick(SCOPE, ADMIN, EARLY)
        elif method == "checkout":
            e.state = "requested"
            e.prepare_cutoff = 10**9
            monkeypatch.setattr(e, "_checkout", _fault)
            e.tick(SCOPE, ADMIN, EARLY)
        elif method == "budget":
            monkeypatch.setattr(peer, "check_headroom", _fault)
            e.spawn_budget()
        elif method == "forward":
            e.state = "ready"
            monkeypatch.setattr(peer, "receive", _fault)
            e.forward(right, (1, UID, GID))
        elif method == "eligible":
            e.state = "ready"
            monkeypatch.setattr(peer, "scope_key", _fault)
            assert not e.eligible(SCOPE, ADMIN)
        else:
            e.state = "ready"
            monkeypatch.setattr(e, "clock", _fault)
            e.tick(SCOPE, ADMIN, EARLY)
        assert e.state == "closed" and e.control is e.tx is None
        assert left.fileno() == -1 and right.recv(1) == b""


def test_early_scheduler_waits_then_samples_one_grant(monkeypatch):
    e = peer.Enrollment(fixture=(None, None, lambda: 0))
    calls = []
    monkeypatch.setattr(peer, "check_headroom", lambda *_: True)

    def request(*_):
        calls.append("request")
        e.state = "requested"
        e.prepare_cutoff = 10**9

    def checkout(*_):
        calls.append("checkout")
        e.state = "ready"
        e.expiry = 10**10

    monkeypatch.setattr(e, "_request", request)
    monkeypatch.setattr(e, "_checkout", checkout)
    e.tick(SCOPE, ADMIN, SCOPE.prepare_at - timedelta(minutes=45))
    assert e.state == "initial" and not calls
    e.tick(SCOPE, ADMIN, EARLY)
    e.tick(SCOPE, ADMIN, EARLY + timedelta(seconds=1))
    e.tick(SCOPE, ADMIN, SCOPE.prepare_at)
    assert e.state == "ready" and calls == ["request", "checkout"]


@pytest.mark.parametrize(
    "case", ["default", "ordinary", "invalid", "init", "tick", "preflight"]
)
def test_serve_optional_b_scope_and_failures_leave_stock_tick(
    tmp_path, monkeypatch, case
):
    config = tmp_path / "c"
    config.mkdir()
    if case not in ("ordinary", "preflight"):
        (config / "admin-prep.json").touch()
    state = tmp_path / "s"
    state.mkdir()
    monkeypatch.setattr(supervisor, "CONFIG", config)
    monkeypatch.setattr(supervisor, "STATE", state)
    monkeypatch.setattr(supervisor, "protected_path", lambda p: p)
    monkeypatch.setattr(supervisor, "open_fd", lambda *_: None)
    monkeypatch.setattr(supervisor, "read_json", lambda *_: None)
    monkeypatch.setattr(
        supervisor, "load_plan", lambda *_: SimpleNamespace(control=SCOPE, run=())
    )
    monkeypatch.setattr(
        supervisor, "_admin_scope", lambda *_: None if case == "invalid" else ADMIN
    )
    monkeypatch.setattr(supervisor, "_STOP", threading.Event())
    monkeypatch.setattr(supervisor, "_effect_fence", lambda: nullcontext(object()))
    made = []

    class FaultEnrollment(peer.Enrollment):
        def __init__(self):
            made.append(self)
            if case == "init":
                _fault()
            super().__init__()

        def tick(self, *_):
            _fault()

    monkeypatch.setattr(supervisor, "Enrollment", FaultEnrollment)
    seen = []

    def tick(*_, **kwargs):
        seen.append((peer.ENROLLMENT.get(), kwargs))
        supervisor._STOP.set()
        return "preflight_ok" if case == "preflight" else "confirmed"

    monkeypatch.setattr(supervisor, "run_tick", tick)
    result = supervisor.serve(
        clock=lambda: SCOPE.due,
        preflight=case == "preflight",
        vk_peer_b=case != "default",
    )
    assert result in (0, None) and len(seen) == 1 and peer.ENROLLMENT.get() is None
    if case in ("invalid", "init", "tick"):
        assert seen[0][0] is peer.DISABLED
    else:
        assert seen[0][0] is None
    assert bool(made) == (case in ("init", "tick"))
    if case == "preflight":
        assert seen[0][1] == {"preflight": True}


@pytest.mark.parametrize(
    "case", ["eligible", "append", "pressure", "budget", "close", "forward"]
)
def test_composed_prepared_child_optional_faults_preserve_stock(
    tmp_path, monkeypatch, case
):
    # Exercise the real _launch_prepared_child -> _launch_owned call boundary.
    # Only the protected leaf setup and child executable/UID are synthetic.
    e = peer.Enrollment()
    broker_rx, broker_tx = socket.socketpair(socket.AF_UNIX, peer.SEQ)
    events, descriptors, diagnostic_pairs = [], [], []
    with broker_rx, broker_tx, ExitStack() as stack:
        e.tx = broker_tx
        e.state = "ready"
        e.expiry = monotonic_ns() + 10**10
        e.scope = peer.scope_key(SCOPE, ADMIN)
        e.invocation = uuid4()
        inode = os.readlink(f"/proc/self/fd/{broker_tx.fileno()}")
        token = peer.ENROLLMENT.set(e)
        stack.callback(peer.ENROLLMENT.reset, token)
        stack.callback(e.close)
        monkeypatch.setattr(
            supervisor.pwd,
            "getpwnam",
            lambda name: SimpleNamespace(
                pw_uid=2001 if name == "babuuum" else 2002, pw_gid=2002
            ),
        )
        monkeypatch.setattr(supervisor, "_photo_directory", lambda *_: object())
        monkeypatch.setattr(supervisor, "photo_binding", lambda *_: object())
        monkeypatch.setattr(supervisor, "serve_photo", lambda *_: None)
        monkeypatch.setattr(supervisor, "_inflight_record", lambda *_: b"synthetic")

        def descriptor(*_):
            fd = os.open(os.devnull, os.O_RDONLY | os.O_CLOEXEC)
            descriptors.append(fd)
            stack.callback(os.close, fd)
            return fd

        monkeypatch.setattr(supervisor, "_descriptor", descriptor)
        real_open = supervisor.open_handoff

        class CloseFault:
            def __init__(self, sock):
                self.sock = sock

            def fileno(self):
                return self.sock.fileno()

            def close(self):
                self.sock.close()
                _fault()

        class AppendFault(CloseFault):
            def fileno(self):
                _fault()

        def open_diagnostic(owned, **kwargs):
            channel = real_open(owned, **kwargs)
            assert channel is not None
            diagnostic_pairs.append(channel)
            if case == "append":
                return SimpleNamespace(
                    sender=AppendFault(channel.sender),
                    receiver=channel.receiver,
                    invocation=channel.invocation,
                )
            if case == "close":
                return SimpleNamespace(
                    sender=CloseFault(channel.sender),
                    receiver=channel.receiver,
                    invocation=channel.invocation,
                )
            return channel

        monkeypatch.setattr(supervisor, "open_handoff", open_diagnostic)
        monkeypatch.setattr(
            peer, "check_headroom", lambda extra=0: case != "pressure" or extra == 3
        )
        if case == "eligible":
            monkeypatch.setattr(e, "eligible", _fault)
        if case == "budget":
            monkeypatch.setattr(e, "spawn_budget", _fault)
        if case == "forward":
            monkeypatch.setattr(e, "forward", _fault)
        reserved = os.open(os.devnull, os.O_RDONLY | os.O_CLOEXEC)
        proc = []
        popen = subprocess.Popen

        def spawn(argv, **kwargs):
            fds = kwargs["pass_fds"]
            want_diag = case in ("close", "forward")
            assert len(fds) == 4 + want_diag
            assert tuple(fds[:2]) == tuple(descriptors[:2]) and fds[3] == descriptors[2]
            assert fds[2] not in descriptors
            assert tuple(argv[:6]) == (
                str(supervisor.PYTHON),
                "-s",
                "-B",
                "-m",
                "tools.catruler_queue_run",
                "run-once",
            )
            assert argv[6:12] == [
                "--spec-fd",
                str(descriptors[0]),
                "--provision-fd",
                str(descriptors[1]),
                "--admin-fd",
                str(descriptors[2]),
            ]
            if want_diag:
                assert fds[-1] == diagnostic_pairs[0].sender.fileno()
                assert argv[12:] == [
                    "--vk-diagnostic-fd",
                    str(fds[-1]),
                    "--vk-diagnostic-invocation",
                    str(e.invocation),
                ]
            else:
                assert len(argv) == 12
            program = "import os,sys; p='/proc/self/fd'; assert not any(os.readlink(f'{p}/{f}') == sys.argv[1] for f in os.listdir(p) if os.path.islink(f'{p}/{f}')); print('confirmed')"
            child = popen(
                [sys.executable, "-I", "-S", "-c", program, inode],
                pass_fds=fds,
                stdout=subprocess.PIPE,
            )
            proc.append(child)
            return child

        def clear(fd, raw):
            assert fd == reserved and raw == b"synthetic"
            assert len(proc) == 1 and proc[0].returncode == 0 and proc[0].stdout.closed
            events.append("fence")

        monkeypatch.setattr(supervisor.subprocess, "Popen", spawn)
        fence = SimpleNamespace(
            reserve=lambda _: reserved, _record_matches=lambda *_: None, clear=clear
        )
        try:
            status = supervisor._launch_prepared_child(
                SCOPE,
                stack,
                {
                    "photo": {
                        "path": "/home/babuuum/.config/catruler-private",
                        "uid": 2001,
                        "dev": 1,
                        "ino": 1,
                        "initial": True,
                    }
                },
                (),
                "run-once",
                None,
                ADMIN,
                fence,
            )
            assert status == "confirmed" and events == ["fence"]
            with pytest.raises(OSError):
                os.fstat(reserved)
            assert e.state == "closed" and broker_tx.fileno() == -1
            for channel in diagnostic_pairs:
                assert channel.sender.fileno() == channel.receiver.fileno() == -1
        finally:
            for child in proc:
                if child.poll() is None:
                    child.kill()
                    child.wait()
