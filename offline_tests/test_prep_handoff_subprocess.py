"""Privileged only in an explicitly disposable, isolated network namespace."""

import os
import shutil
import stat
import tempfile
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.publication_queue.admin_prep import AdminEnvelope
from app.publication_queue.admin_prep_ticket import AdminPrepTicket
from app.publication_queue.child_protocol import PrepTicket
from f6_tests.test_queue_supervisor import plans
from tools import catruler_queue_supervisor as supervisor

WORKER = 65534
SOURCE = 65533
ROOT = Path(__file__).resolve().parents[1]
SCRIPT = r"""#!/usr/bin/python3
import argparse, json, os, re, socket
from datetime import datetime
from time import monotonic_ns
from app.publication_queue.admin_prep_ticket import read_admin_prep_ticket
from app.publication_queue.child_protocol import read_prep_ticket
from app.publication_queue.photo_broker import BrokerPhotoSource

p = argparse.ArgumentParser()
p.add_argument('-s', action='store_true')
p.add_argument('-B', action='store_true')
p.add_argument('-m')
p.add_argument('mode')
for field in ('spec-fd', 'provision-fd', 'claim-fd', 'admin-fd'):
    p.add_argument('--' + field, type=int)
p.add_argument('--vk-diagnostic-parent-deadline-ns', action='append')
a = p.parse_args()
assert a.m == 'tools.catruler_queue_run'
if a.mode == 'run-once':
    hints = a.vk_diagnostic_parent_deadline_ns
    assert hints is not None and len(hints) == 1
    hint = hints[0]
    assert 1 <= len(hint) <= 20 and hint.isascii() and hint.isdecimal()
    assert 0 < int(hint) - monotonic_ns() <= 135_000_000_000
else:
    assert a.mode == 'prepare-run' and a.vk_diagnostic_parent_deadline_ns is None
assert os.geteuid() == os.getegid() == 65534 and not os.getgroups()
def read(fd):
    with open(fd, 'rb', closefd=True) as f:
        return json.load(f)
spec, provision = read(a.spec_fd), read(a.provision_fd)
photo = provision['photo']
nonce = photo['ticket']
assert isinstance(nonce, str) and re.fullmatch('[a-f0-9]{32}', nonce)
assert photo['broker_fd'] != a.claim_fd
if a.mode == 'prepare-run':
    with socket.socket(fileno=a.claim_fd) as peer:
        ticket = (read_prep_ticket if a.admin_fd is None else read_admin_prep_ticket)(peer)
    assert ticket.owner is not None and str(ticket.owner) == provision['owner']
    assert ticket.plan == provision['plan']
    if a.admin_fd is not None:
        admin = read(a.admin_fd)
        assert str(ticket.approval) == admin['approval']
else:
    assert a.mode == 'run-once' and a.claim_fd is None
deadline = int(datetime.fromisoformat(spec['deadline']).timestamp())
scope = f"{provision['plan']}:{spec['epoch']}:{spec['group']}:{deadline}:{nonce}".encode()
fault = provision.get('fault')
if fault == 'wrong-nonce':
    scope = scope[:-1] + (b'a' if scope[-1:] != b'a' else b'b')
broker = BrokerPhotoSource(photo['broker_fd'], scope)
def denied_snapshot():
    try:
        assert broker.snapshot() is None
    except (BrokenPipeError, ConnectionResetError):
        pass
try:
    if fault == 'wrong-pid':
        pid = os.fork()
        if pid == 0:
            try:
                denied_snapshot()
            except BaseException:
                os._exit(1)
            os._exit(0)
        assert os.waitpid(pid, 0) == (pid, 0)
    elif fault == 'wrong-nonce':
        denied_snapshot()
    else:
        assert broker.snapshot() == 'synthetic-only-photo-grant'
        if fault == 'replay':
            broker.socket.send(b'snapshot ' + scope + b' ' + b'0' * 32)
            data, anc, _, _ = broker.socket.recvmsg(16, 64)
            assert not data and not anc
        else:
            assert broker.current()
            assert broker.bind(b'a' * 32)
            assert broker.current()
finally:
    broker.close()
if 'hold-fd' in provision:
    import signal
    signal.alarm(12)
    os.write(provision['hold-fd'], str(os.getpid()).encode() + b'\n')
    assert os.read(provision['keepalive-fd'], 1) == b''
print('ready', flush=True)
"""


@pytest.fixture
def subprocess_boundary(monkeypatch):
    assert os.geteuid() == 0, "mandatory distinct-UID subprocess gate"
    assert os.environ["FR6_PREP_PARENT_NET"] != os.readlink("/proc/self/ns/net")
    with tempfile.TemporaryDirectory(
        prefix="catruler-test-handoff-", dir="/run"
    ) as temp:
        fixture = Path(temp)
        fixture.chmod(0o755)
        package = fixture / "app/publication_queue"
        package.mkdir(parents=True, mode=0o755)
        for name in (
            "admin_prep_ticket.py",
            "child_protocol.py",
            "photo_broker.py",
            "photo_grant_candidate.py",
        ):
            shutil.copyfile(ROOT / "app/publication_queue" / name, package / name)
            (package / name).chmod(0o644)
        child = fixture / "fixture-child"
        child.write_text(SCRIPT)
        child.chmod(0o755)
        private = fixture / "private"
        private.mkdir(mode=0o700)
        key = private / "token.txt"
        key.write_text("synthetic-only-photo-grant\n")
        key.chmod(0o600)
        os.chown(key, SOURCE, SOURCE)
        os.chown(private, SOURCE, SOURCE)
        info = private.stat()
        assert stat.S_IMODE(info.st_mode) == 0o700
        real_directory = supervisor._photo_directory
        monkeypatch.setattr(
            supervisor,
            "_photo_directory",
            lambda cfg: real_directory(cfg | {"path": str(private)}),
        )
        if Path("/").stat().st_uid != 0:
            # Rootless host "/" is outside the UID map. The tmpfs /run
            # is the fixture's anchored root; check every parent below it.
            def mounted_fixture_path(path):
                assert path.is_relative_to(fixture)
                for parent in path.parents:
                    if parent == Path("/"):
                        break
                    info = parent.lstat()
                    assert stat.S_ISDIR(info.st_mode) and info.st_uid == 0
                    assert not info.st_mode & 0o022
                return path

            monkeypatch.setattr(supervisor, "protected_path", mounted_fixture_path)
        state = fixture / "state"
        state.mkdir(mode=0o700)
        (state / supervisor._EFFECT_LOCK).touch(mode=0o600, exist_ok=False)
        monkeypatch.setattr(supervisor, "BILLING_STATE", state)
        monkeypatch.setattr(supervisor, "STATE", fixture)
        monkeypatch.setattr(supervisor, "BUNDLE", fixture)
        monkeypatch.setattr(supervisor, "PYTHON", child)
        monkeypatch.setattr(
            supervisor.pwd,
            "getpwnam",
            lambda name: SimpleNamespace(
                pw_uid=SOURCE if name == "babuuum" else WORKER,
                pw_gid=SOURCE if name == "babuuum" else WORKER,
            ),
        )
        yield {
            "path": "/home/babuuum/.config/catruler-private",
            "uid": SOURCE,
            "dev": info.st_dev,
            "ino": info.st_ino,
            "initial": True,
        }


@pytest.mark.parametrize("kind", ["ordinary", "admin", "publish"])
def test_real_private_ticket_and_sealed_photo_fd(subprocess_boundary, kind):
    now = datetime.now(UTC)
    spec = plans(now)[0].control
    # Stay on one UTC day for the distinct admin claim contract.
    if spec.prepare_at.date() != spec.deadline.date():
        from dataclasses import replace

        due = now.replace(hour=12, minute=0, second=0, microsecond=0)
        if due < now:
            due += timedelta(days=1)
        spec = replace(spec, due=due, deadline=due + timedelta(minutes=2))
    owner = uuid4()
    admin = None
    if kind == "admin":
        admin = AdminEnvelope(uuid4(), spec.plan_hash(), "e" * 64, spec.deadline)
        ticket = AdminPrepTicket(
            admin.approval,
            spec.occurrence,
            owner,
            spec.target,
            spec.epoch,
            spec.group,
            spec.generation_account,
            "cf_flux_klein",
            spec.source,
            spec.image,
            spec.plan_hash(),
            admin.configuration,
            spec.due.date(),
            spec.prepare_at,
            spec.due,
            spec.deadline,
            admin.expires,
            spec.due,
        )
    else:
        ticket = PrepTicket(spec.plan_hash(), spec.due.date(), owner, spec.due)
    payload = {
        "photo": subprocess_boundary,
        "plan": spec.plan_hash(),
        "owner": str(owner),
    }
    mode = "run-once" if kind == "publish" else "prepare-run"
    with supervisor._effect_fence() as fence, ExitStack() as stack:
        assert (
            supervisor._run_child(
                spec,
                stack,
                payload,
                (),
                mode,
                ticket=None if kind == "publish" else ticket,
                admin=admin,
                fence=fence,
            )
            == "ready"
        )
        fence.vacant()
        assert (supervisor.BILLING_STATE / supervisor._EFFECT_LOCK).is_file()


def test_real_global_fence_rejects_competing_and_fork_inherited_authority(
    subprocess_boundary, monkeypatch
):
    spec = plans(datetime.now(UTC))[0].control
    monkeypatch.setattr(
        supervisor,
        "_descriptor",
        lambda *a: pytest.fail("unowned child started"),
    )
    with supervisor._effect_fence() as fence:
        marker = fence.reserve(supervisor._inflight_record(spec, "prepare-run"))
        os.close(marker)
        lock = supervisor.BILLING_STATE / supervisor._EFFECT_LOCK
        first = lock.stat().st_ino
        pid = os.fork()
        if pid == 0:
            try:
                # The inherited descriptor is not authority in another process.
                with ExitStack() as stack:
                    assert (
                        supervisor._run_child(
                            spec, stack, {}, (), "run-once", fence=fence
                        )
                        == "cleanup_unresolved"
                    )
                with pytest.raises(Exception):
                    with supervisor._effect_fence():
                        pytest.fail("competing process acquired lock")
            except BaseException:
                os._exit(1)
            os._exit(0)
        assert os.waitpid(pid, 0) == (pid, 0)
    with pytest.raises(Exception):
        with supervisor._effect_fence():
            pytest.fail("persistent latch was cleared without evidence")
    assert lock.stat().st_ino == first


def test_stale_capability_rejected_before_descriptor(subprocess_boundary, monkeypatch):
    spec = plans(datetime.now(UTC))[0].control
    with supervisor._effect_fence() as released:
        pass
    monkeypatch.setattr(
        supervisor,
        "_descriptor",
        lambda *a: pytest.fail("unowned child started"),
    )
    for fence in (None, object(), released):
        with ExitStack() as stack:
            assert (
                supervisor._run_child(spec, stack, {}, (), "run-once", fence=fence)
                == "cleanup_unresolved"
            )


def test_real_os_exec_failure_preserves_fence(subprocess_boundary, monkeypatch):
    spec = plans(datetime.now(UTC))[0].control
    monkeypatch.setattr(supervisor, "PYTHON", supervisor.BUNDLE / "missing-fixture")
    with supervisor._effect_fence() as fence, ExitStack() as stack:
        assert (
            supervisor._run_child(
                spec, stack, {"photo": subprocess_boundary}, (), "run-once", fence=fence
            )
            == "cleanup_unresolved"
        )
    assert (supervisor.BILLING_STATE / supervisor._INFLIGHT).is_file()
    with pytest.raises(Exception):
        with supervisor._effect_fence():
            pytest.fail("ambiguous Popen admitted another child")


@pytest.mark.parametrize("kind", ["symlink", "fifo", "mode", "hardlink"])
def test_malformed_pending_fence_is_not_removed(subprocess_boundary, kind):
    state = supervisor.BILLING_STATE
    leaf = state / supervisor._INFLIGHT
    unrelated = state / "unrelated"
    unrelated.write_bytes(b"synthetic-only")
    if kind == "symlink":
        leaf.symlink_to(unrelated)
    elif kind == "fifo":
        os.mkfifo(leaf, 0o600)
    elif kind == "mode":
        leaf.touch(mode=0o644)
    else:
        os.link(unrelated, leaf)
    before = leaf.lstat()
    with pytest.raises(Exception):
        with supervisor._effect_fence():
            pytest.fail("existing pending entry was ignored")
    assert leaf.lstat() == before
    assert unrelated.read_bytes() == b"synthetic-only"


@pytest.mark.parametrize("fault", ["receipt_close", "broker_binding", "thread_start"])
def test_failed_after_real_spawn_is_bounded_and_reaped(
    subprocess_boundary, monkeypatch, fault
):
    import socket
    import threading
    from time import monotonic

    spec = plans(datetime.now(UTC))[0].control
    ticket = PrepTicket(spec.plan_hash(), spec.due.date(), uuid4(), spec.due)
    payload = {
        "photo": subprocess_boundary,
        "plan": spec.plan_hash(),
        "owner": str(ticket.owner),
    }
    cleaned = []
    real_cleanup = supervisor._owned_cleanup
    real_socketpair = socket.socketpair
    real_close = socket.socket.close
    pairs = []

    def spy_cleanup(proc, photo, server):
        start = monotonic()
        result = real_cleanup(proc, photo, server)
        cleaned.append((proc.pid, proc.poll(), result, monotonic() - start))
        return result

    def fail(*args):
        raise OSError("synthetic-private-exception")

    if fault == "receipt_close":

        def tracked_socketpair(*args):
            pair = real_socketpair(*args)
            pairs.append(pair)
            return pair

        def close_once(sock):
            if len(pairs) == 2 and sock is pairs[1][1]:
                pair = pairs.pop()
                assert pair[1] is sock
                fail()
            return real_close(sock)

        monkeypatch.setattr(socket, "socketpair", tracked_socketpair)
        monkeypatch.setattr(socket.socket, "close", close_once)
    elif fault == "broker_binding":
        monkeypatch.setattr(supervisor, "photo_binding", fail)
    else:
        monkeypatch.setattr(threading.Thread, "start", fail)
    monkeypatch.setattr(supervisor, "_owned_cleanup", spy_cleanup)
    with supervisor._effect_fence() as fence, ExitStack() as stack:
        assert supervisor._run_child(
            spec, stack, payload, (), "prepare-run", ticket=ticket, fence=fence
        ) == (
            "child_protocol_failed"
            if fault == "receipt_close"
            else "photo_broker_failed"
        )
        fence.vacant()
    assert len(cleaned) == 1
    pid, rc, proven, elapsed = cleaned[0]
    assert rc is not None and proven and elapsed < 9
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


@pytest.mark.parametrize("fault", ["creation_fsync", "clear_fsync"])
def test_owned_directory_sync_failure_remains_fail_closed(
    subprocess_boundary, monkeypatch, fault
):
    spec = plans(datetime.now(UTC))[0].control
    real = os.fsync
    triggered = []

    def once(fd):
        pending = supervisor.BILLING_STATE / supervisor._INFLIGHT
        if not triggered:
            if (
                fault == "creation_fsync"
                and pending.exists()
                and not stat.S_ISDIR(os.fstat(fd).st_mode)
            ):
                triggered.append("creation")
                raise OSError("synthetic-private")
            if (
                fault == "clear_fsync"
                and stat.S_ISDIR(os.fstat(fd).st_mode)
                and not pending.exists()
            ):
                triggered.append("clear")
                raise OSError("synthetic-private")
        return real(fd)

    monkeypatch.setattr(os, "fsync", once)
    with supervisor._effect_fence() as fence, ExitStack() as stack:
        assert (
            supervisor._run_child(
                spec,
                stack,
                {"photo": subprocess_boundary, "plan": spec.plan_hash()},
                (),
                "run-once",
                fence=fence,
            )
            == "cleanup_unresolved"
        )
    assert len(triggered) == 1
    with pytest.raises(Exception):
        with supervisor._effect_fence():
            pytest.fail("unresolved filesystem transition admitted another child")


def test_real_guarded_tick_runs_exact_child_without_billing_before_or_after(
    subprocess_boundary, monkeypatch
):
    from dataclasses import replace

    now = datetime.now(UTC)
    spec = replace(
        plans(now)[0].control,
        due=now - timedelta(seconds=1),
        deadline=now + timedelta(minutes=2),
    )
    steps = []
    monkeypatch.setattr(supervisor, "read_json", lambda *a: {})
    monkeypatch.setattr(supervisor, "_admin_scope", lambda *a: None)

    def provision(*args, **kwargs):
        steps.append("operational" if not kwargs["preflight"] else "read-only")
        return {"photo": subprocess_boundary, "plan": spec.plan_hash()}, ()

    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(
        supervisor,
        "_billing_marker_absent",
        lambda *a: pytest.fail("unexpected Billing"),
    )
    assert supervisor.run_tick(spec) == "cleanup_unresolved"
    assert not steps
    with supervisor._effect_fence() as fence:
        assert supervisor.run_tick(spec, fence=fence) == "ready"
        fence.vacant()
    assert steps == ["operational"]


def test_killed_after_durable_reserve_blocks_fresh_supervisor(subprocess_boundary):
    import signal
    from select import select

    spec = plans(datetime.now(UTC))[0].control
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        try:
            with supervisor._effect_fence() as fence:
                os.close(
                    fence.reserve(supervisor._inflight_record(spec, "prepare-run"))
                )
                os.write(write_fd, b"1")
                signal.pause()
        finally:
            os._exit(1)
    os.close(write_fd)
    reaped = False
    try:
        assert select([read_fd], [], [], 5)[0]
        assert os.read(read_fd, 1) == b"1"
        os.kill(pid, signal.SIGKILL)
        observed = os.waitpid(pid, 0)
        reaped = True
        assert observed == (pid, signal.SIGKILL)
    finally:
        os.close(read_fd)
        if not reaped:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
    with pytest.raises(Exception):
        with supervisor._effect_fence():
            pytest.fail("fresh supervisor ignored durable unresolved fence")


def test_marker_repeat_is_distinct_from_actual_child_billing_denial(
    subprocess_boundary, monkeypatch
):
    from dataclasses import replace

    now = datetime.now(UTC)
    spec = replace(plans(now)[0].control, due=now + timedelta(minutes=1))
    marker_absent = [False]
    calls = []
    claim = PrepTicket(spec.plan_hash(), spec.due.date(), uuid4(), spec.due)
    monkeypatch.setattr(
        supervisor, "_billing_marker_absent", lambda s: marker_absent[0]
    )
    monkeypatch.setattr(supervisor, "read_json", lambda *a: {"billing_evidence": {}})
    monkeypatch.setattr(supervisor, "_admin_scope", lambda *a: None)
    monkeypatch.setattr(supervisor, "_provision", lambda *a, **k: ({}, ()))

    def launch(*args, **kwargs):
        mode = args[-1]
        calls.append(mode)
        return {
            "prepare-preflight": "not_admitted",
            "prepare-claim": claim,
            "prepare-verify": "prep_claim_current",
            "prepare-run": "billing_blocked",
        }[mode]

    monkeypatch.setattr(supervisor, "_run_child", launch)
    monkeypatch.setattr(supervisor, "_claim_billing", lambda s: True)
    with supervisor._effect_fence() as fence:
        assert supervisor.run_tick(spec, fence=fence) == "prep_marker_present"
        assert calls == ["prepare-preflight"]
        marker_absent[0] = True
        assert supervisor.run_tick(spec, fence=fence) == "billing_blocked"
        assert calls == [
            "prepare-preflight",
            "prepare-claim",
            "prepare-verify",
            "prepare-run",
        ]


def test_scoped_marker_keeps_original_provenance_after_plan_replacement(
    subprocess_boundary,
):
    from dataclasses import replace

    spec = plans(datetime.now(UTC))[0].control
    original = supervisor._inflight_record(spec, "prepare-run")
    newer = replace(
        spec, occurrence=uuid4(), source="f" * 40, image="sha256:" + "d" * 64
    )
    marker = supervisor.BILLING_STATE / supervisor._INFLIGHT
    with supervisor._effect_fence() as fence:
        fd = fence.reserve(original)
        try:
            assert marker.read_bytes() == original
            assert supervisor._parse_inflight(original) == {
                "version": 1,
                "mode": "prepare-run",
                "occurrence": str(spec.occurrence),
                "plan_hash": spec.plan_hash(),
                "due_utc": spec.due.isoformat(timespec="microseconds").replace(
                    "+00:00", "Z"
                ),
                "release": spec.source,
                "oci": spec.image,
            }
            with pytest.raises(Exception):
                fence.clear(fd, supervisor._inflight_record(newer, "run-once"))
        finally:
            os.close(fd)
    assert marker.read_bytes() == original
    assert supervisor.run_tick(newer, preflight=True) == "cleanup_unresolved"


@pytest.mark.parametrize(
    "kind",
    [
        "oversize",
        "duplicate-escaped",
        "version-bool",
        "unknown-mode",
        "unfixed-utc",
        "wrong-oci",
        "trailing",
    ],
)
def test_crash_record_codec_rejects_noncanonical_values(subprocess_boundary, kind):
    import json

    spec = plans(datetime.now(UTC))[0].control
    raw = supervisor._inflight_record(spec, "prepare-run")
    value = json.loads(raw)
    if kind == "oversize":
        raw += b" " * supervisor._INFLIGHT_MAX
    elif kind == "duplicate-escaped":
        raw = raw[:-2] + b',"versi\\u006fn":1}\n'
    elif kind == "trailing":
        raw += b"\n"
    else:
        key, val = {
            "version-bool": ("version", True),
            "unknown-mode": ("mode", "expiry-reconcile"),
            "unfixed-utc": ("due_utc", "2030-01-02T03:04:05Z"),
            "wrong-oci": ("oci", "e" * 64),
        }[kind]
        value[key] = val
        raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    with pytest.raises(Exception):
        supervisor._parse_inflight(raw)


@pytest.mark.parametrize(
    "fault",
    [
        "absent-lock",
        "wrong-mode",
        "symlink-lock",
        "hardlink-lock",
        "valid-marker",
        "malformed-marker",
        "exclusive-held",
    ],
)
def test_read_only_preflight_denies_before_any_configuration_or_child(
    subprocess_boundary, monkeypatch, fault
):
    from contextlib import nullcontext

    spec = plans(datetime.now(UTC))[0].control
    state = supervisor.BILLING_STATE
    lock, marker, outside = (
        state / supervisor._EFFECT_LOCK,
        state / supervisor._INFLIGHT,
        state / "unrelated",
    )
    outside.write_bytes(b"synthetic-only")
    if fault == "absent-lock":
        lock.unlink()
    elif fault == "wrong-mode":
        lock.chmod(0o644)
    elif fault == "symlink-lock":
        lock.unlink()
        lock.symlink_to(outside)
    elif fault == "hardlink-lock":
        lock.unlink()
        outside.chmod(0o600)
        os.link(outside, lock)
    elif fault in ("valid-marker", "malformed-marker"):
        marker.write_bytes(
            supervisor._inflight_record(spec, "prepare-run")
            if fault == "valid-marker"
            else b"partial"
        )
    snapshot = {
        p.name: (p.lstat().st_ino, p.lstat().st_size, p.lstat().st_mtime_ns)
        for p in state.iterdir()
    }

    def denied(*a, **k):
        pytest.fail("unadmitted preflight accessed config, provisioning or child")

    for name in (
        "read_json",
        "_provision",
        "_role",
        "_known_provider_env",
        "_run_child",
        "_claim_billing",
    ):
        monkeypatch.setattr(supervisor, name, denied)
    with supervisor._effect_fence() if fault == "exclusive-held" else nullcontext():
        assert supervisor.run_tick(spec, preflight=True) == "cleanup_unresolved"
    assert snapshot == {
        p.name: (p.lstat().st_ino, p.lstat().st_size, p.lstat().st_mtime_ns)
        for p in state.iterdir()
    }
    assert outside.read_bytes() == b"synthetic-only"


@pytest.mark.parametrize("fault", ["none", "replace-lock", "replace-state"])
def test_read_only_preflight_holds_shared_lock_and_rechecks_after_child(
    subprocess_boundary, monkeypatch, fault
):
    spec = plans(datetime.now(UTC))[0].control
    state = supervisor.BILLING_STATE
    lock = state / supervisor._EFFECT_LOCK
    calls = []
    monkeypatch.setattr(supervisor, "read_json", lambda *a: {})
    monkeypatch.setattr(
        supervisor, "_role", lambda *a: pytest.fail("opened extra role")
    )

    def provision(*args, **kwargs):
        assert kwargs["preflight"] is True
        calls.append("queue-only-provision")
        return {}, ()

    def child(*args):
        assert args[-1] == "preflight"
        calls.append("bounded-db-only-child")
        with pytest.raises(BlockingIOError):
            with supervisor._effect_fence():
                pytest.fail("exclusive admission overlapped read-only preflight")
        if fault == "replace-lock":
            lock.rename(lock.with_suffix(".old"))
            lock.touch(mode=0o600, exist_ok=False)
        elif fault == "replace-state":
            state.rename(state.with_suffix(".old"))
            state.mkdir(mode=0o700)
            lock.touch(mode=0o600, exist_ok=False)
        return "preflight_ok"

    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(supervisor, "_run_child", child)
    assert supervisor.run_tick(spec, preflight=True) == (
        "preflight_ok" if fault == "none" else "cleanup_unresolved"
    )
    assert calls == ["queue-only-provision", "bounded-db-only-child"]


@pytest.mark.parametrize("fault", ["wrong-pid", "wrong-nonce", "replay"])
def test_real_broker_denies_wrong_peer_nonce_and_snapshot_replay(
    subprocess_boundary, fault
):
    spec = plans(datetime.now(UTC))[0].control
    payload = {"photo": subprocess_boundary, "plan": spec.plan_hash(), "fault": fault}
    with supervisor._effect_fence() as fence, ExitStack() as stack:
        # The public fixture prints ready only if the expected denial actually occurred.
        assert (
            supervisor._run_child(spec, stack, payload, (), "run-once", fence=fence)
            == "ready"
        )
        fence.vacant()


@pytest.mark.parametrize("when", ["after-spawn", "after-exit"])
def test_crash_after_real_child_spawn_and_after_exit_keeps_original_latch(
    subprocess_boundary, monkeypatch, when
):
    import ctypes
    import signal
    from select import select

    spec = plans(datetime.now(UTC))[0].control
    original = supervisor._inflight_record(spec, "run-once")
    marker = supervisor.BILLING_STATE / supervisor._INFLIGHT
    ready_r, ready_w = os.pipe()
    keepalive_r, keepalive_w = os.pipe()
    libc = ctypes.CDLL(None, use_errno=True)
    prior = ctypes.c_int()
    assert libc.prctl(37, ctypes.byref(prior), 0, 0, 0) == 0  # PR_GET_CHILD_SUBREAPER
    assert libc.prctl(36, 1, 0, 0, 0) == 0  # PR_SET_CHILD_SUBREAPER
    if when == "after-exit":

        def paused_cleanup(proc, *_):
            assert proc.returncode == 0
            os.write(ready_w, b"exited\n")
            signal.pause()
            pytest.fail("fixture unexpectedly resumed")

        monkeypatch.setattr(supervisor, "_owned_cleanup", paused_cleanup)
    process = os.fork()
    if process == 0:
        os.close(ready_r)
        try:
            with supervisor._effect_fence() as fence, ExitStack() as stack:
                payload = {"photo": subprocess_boundary, "plan": spec.plan_hash()}
                fds = ()
                if when == "after-spawn":
                    payload["hold-fd"] = ready_w
                    payload["keepalive-fd"] = keepalive_r
                    fds = (ready_w, keepalive_r)
                supervisor._run_child(
                    spec, stack, payload, fds, "run-once", fence=fence
                )
        finally:
            os._exit(1)
    os.close(ready_w)
    os.close(keepalive_r)
    os.close(keepalive_w)
    reaped, child, handle = False, None, None
    try:
        assert select([ready_r], [], [], 10)[0]
        record = os.read(ready_r, 32).strip()
        if when == "after-spawn":
            child = int(record)
            handle = os.pidfd_open(child)
            status = Path(f"/proc/{child}/status").read_text()
            actual_parent = next(
                line for line in status.splitlines() if line.startswith("PPid:")
            )
            assert int(actual_parent.split()[-1]) == process
        else:
            assert record == b"exited"
        assert marker.read_bytes() == original
        os.kill(process, signal.SIGKILL)
        observed = os.waitpid(process, 0)
        reaped = True
        assert observed == (process, signal.SIGKILL)
        assert supervisor.run_tick(spec, preflight=True) == "cleanup_unresolved"
        assert marker.read_bytes() == original
    finally:
        os.close(ready_r)
        if not reaped:
            os.kill(process, signal.SIGKILL)
            os.waitpid(process, 0)
        if handle is not None:
            try:
                try:
                    signal.pidfd_send_signal(handle, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                os.waitpid(child, 0)
            finally:
                os.close(handle)
        assert libc.prctl(36, prior.value, 0, 0, 0) == 0


def test_changed_marker_after_reserve_never_launches_child(
    subprocess_boundary, monkeypatch
):
    from dataclasses import replace

    spec = plans(datetime.now(UTC))[0].control
    foreign = replace(spec, occurrence=uuid4(), image="sha256:" + "d" * 64)
    wrong = supervisor._inflight_record(foreign, "run-once")
    marker = supervisor.BILLING_STATE / supervisor._INFLIGHT
    real_reserve = supervisor._EffectFence.reserve

    def replace_before_popen(fence, raw):
        fd = real_reserve(fence, raw)
        assert raw != wrong
        offset = os.pwrite(fd, wrong, 0)
        assert offset == len(wrong)
        os.fsync(fd)
        return fd

    monkeypatch.setattr(supervisor._EffectFence, "reserve", replace_before_popen)
    monkeypatch.setattr(
        supervisor.subprocess, "Popen", lambda *a, **k: pytest.fail("unexpected launch")
    )
    with supervisor._effect_fence() as fence, ExitStack() as stack:
        assert (
            supervisor._run_child(
                spec, stack, {"photo": subprocess_boundary}, (), "run-once", fence=fence
            )
            == "cleanup_unresolved"
        )
    assert marker.read_bytes() == wrong


def test_reaped_real_child_with_unjoined_broker_keeps_marker(
    subprocess_boundary, monkeypatch
):
    import threading

    spec = plans(datetime.now(UTC))[0].control
    marker = supervisor.BILLING_STATE / supervisor._INFLIGHT
    release, stopped = threading.Event(), threading.Event()

    def stuck(*_):
        try:
            release.wait(timeout=8)
        finally:
            stopped.set()

    monkeypatch.setattr(supervisor, "serve_photo", stuck)
    # This fixture child does not request the photo grant. Real exec/reap and
    # the actual stubborn host thread are independent failure dimensions.
    supervisor.PYTHON.write_text("#!/usr/bin/python3\nprint('ready', flush=True)\n")
    try:
        with supervisor._effect_fence() as fence, ExitStack() as stack:
            assert (
                supervisor._run_child(
                    spec,
                    stack,
                    {"photo": subprocess_boundary},
                    (),
                    "run-once",
                    fence=fence,
                )
                == "cleanup_unresolved"
            )
            assert not stopped.is_set()
        assert marker.read_bytes() == supervisor._inflight_record(spec, "run-once")
    finally:
        release.set()
        assert stopped.wait(timeout=3)


@pytest.mark.parametrize(
    "fault",
    ["wrong_mode", "missing_intent", "worker_busy", "db_fail", "readback_fail", "none"],
)
def test_expired_auth_recovery_preserves_marker_until_exact_commit(
    subprocess_boundary, monkeypatch, fault
):
    """Actual protected marker/lock/rename; DB seam tested separately on PG."""
    import asyncio
    from dataclasses import replace
    import hashlib

    from app.publication_queue.runtime import RuntimeDeniedError
    from app.publication_queue.stock_ticket import MARKER
    from tools import catruler_queue_recover_auth as recover

    now = datetime.now(UTC)
    old = replace(
        plans(now - timedelta(hours=2), worker="catruler_queue_worker")[0].control,
        group=209710041,
        deadline=now - timedelta(minutes=55),
        stock_version=MARKER,
        identity_policy_version=1,
        identity_source_tree="a" * 40,
        photo_album_id=23,
    )
    assert old.valid() and old.deadline < now
    new = replace(
        old,
        occurrence=uuid4(),
        due=now + timedelta(minutes=30),
        deadline=now + timedelta(minutes=35),
        source="f" * 40,
        identity_source_tree="e" * 40,
        image="sha256:" + "d" * 64,
    )
    old_grant = {"fixture": True}
    raw = supervisor._inflight_record(
        old, "run-once" if fault == "wrong_mode" else "auth-preflight"
    )
    with supervisor._effect_fence() as fence:
        fd = fence.reserve(raw)
        os.close(fd)
    state = supervisor.BILLING_STATE
    intent = state / ("auth-intent-" + old.plan_hash() + ".json")
    if fault != "missing_intent":
        intent.write_bytes(recover._intent_bytes(old))
        intent.chmod(0o600)
    monkeypatch.setattr(
        recover.installer,
        "continuation",
        lambda *args: ({"receipt": True}, {"grant": True}),
    )
    monkeypatch.setattr(recover.installer, "_stopped", lambda *args: "c" * 64)

    def no_workers():
        if fault == "worker_busy":
            raise RuntimeDeniedError("fixture")

    monkeypatch.setattr(recover, "_no_worker_processes", no_workers)
    monkeypatch.setattr(
        recover.installer, "load_plan", lambda *args: recover.installer.Plan(old, ())
    )
    monkeypatch.setattr(supervisor, "open_fd", lambda *args: 0)
    monkeypatch.setattr(supervisor, "read_json", lambda *args, **kwargs: old_grant)
    monkeypatch.setattr(supervisor, "check_local", lambda *_args: None)
    calls = []

    async def transaction(*args, write, oid, probe=False):
        assert (state / supervisor._INFLIGHT).exists() or fault == "none"
        calls.append((write, probe))
        if fault == "db_fail":
            raise RuntimeError("fixture commit failure")
        return not (probe and fault == "readback_fail")

    monkeypatch.setattr(recover.installer, "_resume_transaction", transaction)
    operation = uuid4()

    async def run():
        return await recover.recover_auth_continuation(
            None,
            {},
            old,
            new,
            old_grant,
            {},
            operation,
            "b" * 64,
            oid=123,
            unit_sha="c" * 64,
            marker_sha=hashlib.sha256(raw).hexdigest(),
        )

    archive = state / recover._archive_name(old)
    if fault == "none":
        assert asyncio.run(run()) == ({"receipt": True}, {"grant": True})
        assert calls == [(True, False), (False, True)]
        assert not (state / supervisor._INFLIGHT).exists()
        assert (
            archive.read_bytes() == raw
            and intent.read_bytes() == recover._intent_bytes(old)
        )
        with supervisor._effect_fence():
            pass
        calls.clear()
        assert asyncio.run(run()) == ({"receipt": True}, {"grant": True})
        assert calls == [(False, True)]
        assert archive.read_bytes() == raw
    else:
        with pytest.raises((RuntimeDeniedError, RuntimeError, FileNotFoundError)):
            asyncio.run(run())
        assert (
            state / supervisor._INFLIGHT
        ).read_bytes() == raw and not archive.exists()
        if fault in ("wrong_mode", "missing_intent", "worker_busy"):
            assert not calls
        elif fault == "db_fail":
            assert calls == [(True, False)]
        else:
            assert calls == [(True, False), (False, True)]
