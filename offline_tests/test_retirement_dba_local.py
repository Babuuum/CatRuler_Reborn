import hashlib
import json
from pathlib import Path

import pytest

from app.publication_queue.runtime import RuntimeDeniedError
from offline_tests.test_admin_unstarted_attestation import receipt
from tools import catruler_queue_retirement_dba_local as local
from tools.catruler_queue_retire_admin_unstarted import attest

DAEMON = b"11111111-2222-3333-4444-555555555555\n"
CONFIG = Path("/run/fixture-owned-config")
PREFIX = (local.DOCKER, "--config", str(CONFIG), "--host", local.DOCKER_HOST)


def probe(d, frame, runner):
    return local.execute_once(
        d,
        frame,
        runner,
        config=CONFIG,
        socket_guard=lambda: (1,),
        config_guard=lambda _: (2,),
    )


def fixture():
    source, spec, now = receipt()
    d = dict(
        version=1,
        container_id="1" * 64,
        image_id="sha256:" + "2" * 64,
        role="dba_fixture",
        owner_oid=33,
        marker="synthetic_marker",
        daemon_sha256=hashlib.sha256(DAEMON).hexdigest(),
    )
    d = local.descriptor(json.dumps(d).encode())
    p = attest(json.dumps(source).encode(), spec, now)
    return d, p, local.frame(p, d)


@pytest.mark.parametrize(
    "case,expected,calls",
    [
        ("known", "admission_staged", 3),
        ("denied", "admission_not_staged", 3),
        ("rc_lost", "admission_present", 6),
        ("malformed", "admission_unknown", 6),
        ("signal", "admission_present", 6),
        ("raise", "admission_unknown", 6),
    ],
)
def test_one_exact_command_and_only_one_readback(case, expected, calls):
    d, _, frame = fixture()
    recorded = []

    def runner(argv, data=b""):
        recorded.append((argv, data))
        assert argv[: len(PREFIX)] == PREFIX
        if argv[len(PREFIX)] == "info":
            assert not data
            return 0, DAEMON
        if argv[len(PREFIX)] == "inspect":
            return (
                0,
                f"{d['container_id']} {d['image_id']} /{local.CONTAINER_NAME} true\n".encode(),
            )
        assert argv == (
            *PREFIX,
            "exec",
            "-i",
            d["container_id"],
            "/bin/sh",
            "-ec",
            local.CMD_IN,
        )
        assert data[: len(frame)] == frame
        assert d["marker"] not in str(argv)
        if len(recorded) == 3:
            assert data == frame + local._sql("stage")
            if case == "raise":
                raise TimeoutError("synthetic transport loss")
            return {
                "known": (0, b"admission_staged\n"),
                "denied": (0, b"admission_not_staged\n"),
                "rc_lost": (2, b"admission_staged\n"),
                "malformed": (0, b"admission_staged\nextra\n"),
                "signal": (-15, b""),
            }[case]
        assert data == frame + local._sql("read")
        return (
            (0, b"admission_present\n")
            if case in ("rc_lost", "signal")
            else (0, b"admission_not_found\n")
        )

    assert probe(d, frame, runner) == expected
    assert len(recorded) == calls


@pytest.mark.parametrize(
    "bad",
    [
        "odd",
        "oversize",
        "raw",
        "newline",
        "duplicate",
        "json_space",
        "wrong_binding",
        "wrong_type",
        "ascii",
    ],
)
def test_capsule_parser_stops_before_container_probe(bad):
    d, _, frame = fixture()
    raw = bytes.fromhex(frame.split()[2].decode())
    data = json.loads(raw)
    if bad == "odd":
        frame = frame[:-2] + b"\n"
    if bad == "oversize":
        frame = b"\\set capsule " + b"00" * 4097 + b"\n"
    if bad == "raw":
        frame = b"\\set capsule select *\n"
    if bad == "newline":
        frame += b"\\echo sentinel\n"
    if bad == "duplicate":
        raw = raw[:-1] + b',"\\u0072ole":"dba_fixture"}'
    if bad == "json_space":
        raw = b" " + raw
    if bad == "wrong_binding":
        raw = json.dumps(
            data | {"role": "wrong"}, sort_keys=True, separators=(",", ":")
        ).encode()
    if bad == "wrong_type":
        raw = json.dumps(
            data | {"owner_oid": True}, sort_keys=True, separators=(",", ":")
        ).encode()
    if bad == "ascii":
        raw = raw[:-1] + b',"wrong":"\xff"}'
    if bad in {"duplicate", "json_space", "wrong_binding", "wrong_type", "ascii"}:
        frame = b"\\set capsule " + raw.hex().encode() + b"\n"

    def forbidden(*_):
        pytest.fail("unvalidated frame reached container")

    with pytest.raises((RuntimeDeniedError, ValueError)):
        probe(d, frame, forbidden)


@pytest.mark.parametrize("change", ["id", "image", "name", "stopped", "extra"])
def test_exact_docker_identity_must_match_before_sql(change):
    d, _, frame = fixture()
    values = [d["container_id"], d["image_id"], "/" + local.CONTAINER_NAME, "true"]
    i = {"id": 0, "image": 1, "name": 2, "stopped": 3, "extra": 4}[change]
    values[i : i + 1] = ["invalid"]
    calls = []

    def runner(cmd, *_):
        calls.append(cmd)
        assert cmd[: len(PREFIX)] == PREFIX
        if cmd[len(PREFIX)] == "info":
            return 0, DAEMON
        assert cmd[len(PREFIX)] == "inspect"
        return 0, (" ".join(values) + "\n").encode()

    with pytest.raises(RuntimeDeniedError):
        probe(d, frame, runner)
    assert len(calls) == 2


def test_sql_is_pinned_and_commands_only_use_immutable_scope():
    stage, read = local._sql("stage"), local._sql("read")
    assert b"BEGIN READ ONLY;" in read and b"admit_unstarted_v1" not in read
    assert stage.count(b"admit_unstarted_v1") == 1
    assert stage.count(b":'capsule'") == read.count(b":'capsule'") == 1
    assert (
        b"IS JSON OBJECT WITH UNIQUE KEYS" in stage
        and b"IS JSON OBJECT WITH UNIQUE KEYS" in read
    )
    assert stage.index(b"COMMIT;") < stage.index(b"\\echo")
    assert read.index(b"COMMIT;") < read.index(b"\\echo")
    assert "env -i" in local.CMD_IN and "/usr/local/bin/psql -X -w" in local.CMD_IN
    assert "-h /var/run/postgresql -p 5432" in local.CMD_IN
    assert "PGPASSWORD" not in local.CMD_IN and "PGOPTIONS" not in local.CMD_IN
    assert local.SAFE_ENV == {"PATH": "/usr/bin:/bin", "LANG": "C"}


def test_child_output_bound_and_stderr_discarded():
    import sys

    rc, output = local._bounded(
        (
            sys.executable,
            "-c",
            "import sys; sys.stderr.write('sentinel'); print('fixed')",
        )
    )
    assert (rc, output) == (0, b"fixed\n")
    with pytest.raises(RuntimeDeniedError):
        local._bounded((sys.executable, "-c", "print('synthetic'*1024)"))


def test_protected_descriptor_alias_root_mode_and_cloexec(monkeypatch, tmp_path):
    import os
    from types import SimpleNamespace

    stats = {}
    originals = []
    real_fstat = os.fstat
    try:
        for index in range(3):
            p = tmp_path / f"descriptor{index}"
            p.write_bytes(b"fixture")
            p.chmod(0o600)
            fd = os.open(p, os.O_RDONLY)
            originals.append(fd)
            os.set_inheritable(fd, True)
            values = {
                n: getattr(real_fstat(fd), n)
                for n in (
                    "st_uid",
                    "st_mode",
                    "st_nlink",
                    "st_size",
                    "st_dev",
                    "st_ino",
                    "st_ctime_ns",
                    "st_mtime_ns",
                )
            }
            values["st_uid"] = 0
            stats[fd] = SimpleNamespace(**values)
        monkeypatch.setattr(local.os, "geteuid", lambda: 0)
        monkeypatch.setattr(
            local.os, "fstat", lambda fd: stats.get(fd) or real_fstat(fd)
        )
        assert len(local.protected(tuple(originals))) == 3
        assert not any(os.get_inheritable(fd) for fd in originals)
        with pytest.raises(RuntimeDeniedError):
            local.protected((originals[0], originals[0], originals[2]))
        orig_inode = stats[originals[2]].st_ino
        stats[originals[2]].st_ino = stats[originals[1]].st_ino
        with pytest.raises(RuntimeDeniedError):
            local.protected(tuple(originals))
        stats[originals[2]].st_ino = orig_inode
        stats[originals[2]].st_mode = 0o100644
        with pytest.raises(RuntimeDeniedError):
            local.protected(tuple(originals))
    finally:
        for fd in originals:
            os.close(fd)


def test_identity_rechecked_before_only_readback_and_uncontained_does_not_read():
    d, _, frame = fixture()
    for failure in ("daemon_drift", "container_drift", "uncontained", "socket_drift"):
        calls = []
        broken = False

        def socket():
            return (1,) if not broken or failure != "socket_drift" else (2,)

        def runner(argv, data=b""):
            nonlocal broken
            assert argv[: len(PREFIX)] == PREFIX
            command = argv[len(PREFIX)]
            calls.append(command)
            if command == "info":
                return 0, (
                    b"55555555-4444-3333-2222-111111111111\n"
                    if broken and failure == "daemon_drift"
                    else DAEMON
                )
            if command == "inspect":
                state = "false" if broken and failure == "container_drift" else "true"
                return (
                    0,
                    f"{d['container_id']} {d['image_id']} /{local.CONTAINER_NAME} {state}\n".encode(),
                )
            assert data == frame + local._sql("stage")
            broken = True
            if failure == "uncontained":
                raise local.ProcessUncontainedError("fixture")
            return -15, b""

        assert (
            local.execute_once(
                d,
                frame,
                runner,
                config=CONFIG,
                socket_guard=socket,
                config_guard=lambda _: (5,),
            )
            == "admission_unknown"
        )
        assert calls.count("exec") == 1
        assert calls.count("info") == (
            1 if failure in ("uncontained", "socket_drift") else 2
        )


@pytest.mark.parametrize("site", ["fileno", "register"])
def test_real_child_is_reaped_on_setup_failure_after_popen(monkeypatch, site):
    import os
    import sys
    import time

    captured = []
    old = local.subprocess.Popen
    old_selector = local.selectors.DefaultSelector
    start = time.monotonic()
    baseline = len(os.listdir("/proc/self/fd"))

    def start_child(*args, **kwargs):
        proc = old(*args, **kwargs)
        captured.append(proc)
        if site == "fileno":
            monkeypatch.setattr(
                proc.stdout, "fileno", lambda: (_ for _ in ()).throw(OSError("fixture"))
            )
        return proc

    def configure():
        selector = old_selector()
        if site == "register":
            monkeypatch.setattr(
                selector,
                "register",
                lambda *_: (_ for _ in ()).throw(OSError("fixture")),
            )
        return selector

    monkeypatch.setattr(local.subprocess, "Popen", start_child)
    monkeypatch.setattr(local.selectors, "DefaultSelector", configure)
    with pytest.raises(OSError):
        local._bounded((sys.executable, "-c", "import time; time.sleep(20)"))
    assert len(captured) == 1 and captured[0].poll() is not None
    assert len(os.listdir("/proc/self/fd")) == baseline
    assert time.monotonic() - start < 2.5


def test_real_child_ignoring_term_is_killed_once_and_reaped(monkeypatch):
    import signal
    import sys
    import time

    actual = local.subprocess.Popen
    seen = []

    def record(*a, **kw):
        p = actual(*a, **kw)
        seen.append(p)
        return p

    monkeypatch.setattr(local.subprocess, "Popen", record)
    start = time.monotonic()
    with pytest.raises(RuntimeDeniedError):
        local._bounded(
            (
                sys.executable,
                "-c",
                "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(20)",
            ),
            seconds=0.40,
        )
    assert len(seen) == 1 and seen[0].poll() == -signal.SIGKILL
    assert time.monotonic() - start < 2.5


def test_compound_stream_and_both_wait_failures_never_implicit_wait(monkeypatch):
    import subprocess

    class Stream:
        closed = False

        def fileno(self):
            raise OSError("fixture")

        def close(self):
            raise OSError("fixture")

    class Child:
        stdout = Stream()
        stdin = Stream()

        def __enter__(self):
            pytest.fail("implicit ownership context forbidden")

        def poll(self):
            return None

        def wait(self, *, timeout):
            history.append(("wait", timeout))
            raise subprocess.TimeoutExpired("synthetic", timeout)

        def terminate(self):
            history.append(("term", None))

        def kill(self):
            history.append(("kill", None))

    history = []
    monkeypatch.setattr(local.subprocess, "Popen", lambda *_a, **_k: Child())
    with pytest.raises(local.ProcessUncontainedError):
        local._bounded(("fixture",))
    assert history == [
        ("term", None),
        ("wait", local.PROCESS_GRACE),
        ("kill", None),
        ("wait", local.PROCESS_GRACE),
    ]


@pytest.mark.parametrize(
    "mode",
    [
        "exact",
        "oversize",
        "pressure",
        "broken",
        "bad_utf",
        "extra",
        "silent",
        "nonzero",
    ],
)
def test_real_pipe_bound_and_full_duplex(mode, monkeypatch):
    import sys

    monkeypatch.setenv("DOCKER_CONTEXT", "bad_context")
    monkeypatch.setenv("DOCKER_HOST", "tcp://not-a-daemon.invalid")
    monkeypatch.setenv("DOCKER_TLS_VERIFY", "1")
    monkeypatch.setenv("DOCKER_CONFIG", "/not-trusted")
    payload = b"x" * 100_000 if mode in ("pressure", "broken") else b""
    programs = {
        "exact": "print('x'*255)",
        "oversize": "print('x'*256)",
        "pressure": "import sys; sys.stdout.buffer.write(b'x'*128); sys.stdout.flush(); assert len(sys.stdin.buffer.read())==100000",
        "broken": "import os; os.close(0); print('closed')",
        "bad_utf": "import sys; sys.stdout.buffer.write(b'\\xff')",
        "extra": "print('one\\ntwo')",
        "silent": "pass",
        "nonzero": "print('admission_staged'); raise SystemExit(4)",
    }
    prefix = "import os; assert all(k not in os.environ for k in ('DOCKER_CONTEXT','DOCKER_HOST','DOCKER_TLS_VERIFY','DOCKER_CONFIG'));"
    argv = (sys.executable, "-c", prefix + programs[mode])
    if mode == "oversize":
        with pytest.raises(RuntimeDeniedError):
            local._bounded(argv, payload)
    else:
        rc, value = local._bounded(argv, payload)
        assert rc == (4 if mode == "nonzero" else 0)
        assert (
            value
            == {
                "exact": b"x" * 255 + b"\n",
                "pressure": b"x" * 128,
                "broken": b"closed\n",
                "bad_utf": b"\xff",
                "extra": b"one\ntwo\n",
                "silent": b"",
                "nonzero": b"admission_staged\n",
            }[mode]
        )
