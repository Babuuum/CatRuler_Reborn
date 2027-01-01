"""Offline checks for private handoff rejection and single-owner cleanup."""

import os
import subprocess
import sys
import threading
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest

from app.publication_queue.child_protocol import PrepTicket
from f6_tests.test_queue_supervisor import plans
from tools import catruler_queue_supervisor as supervisor


@pytest.mark.parametrize("invalid", ["none", "wrong_hash", "no_owner", "wrong_type"])
def test_invalid_handoff_denied_before_any_descriptor(monkeypatch, invalid):
    spec = plans(datetime.now(UTC))[0].control
    supplied = {
        "none": None,
        "wrong_hash": PrepTicket("f" * 64, spec.due.date(), uuid4(), spec.due),
        "no_owner": PrepTicket(spec.plan_hash(), spec.due.date()),
        "wrong_type": "private-sentinel",
    }[invalid]
    monkeypatch.setattr(
        supervisor, "_descriptor", lambda *a: pytest.fail("opened descriptor")
    )
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    with ExitStack() as stack:
        assert (
            supervisor._run_child(spec, stack, {}, (), "prepare-run", ticket=supplied)
            == "prep_handoff_denied"
        )


@pytest.mark.parametrize("ignore", [False, True])
def test_owned_cleanup_with_actual_term_responsive_and_ignoring_child(ignore):
    program = (
        "import signal,time;"
        + ("signal.signal(signal.SIGTERM,signal.SIG_IGN);" if ignore else "")
        + "print('ready',flush=True);time.sleep(20)"
    )
    proc = subprocess.Popen(
        [sys.executable, "-B", "-c", program],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env={},
    )
    try:
        assert proc.stdout.readline() == b"ready\n"
        start = monotonic()
        assert supervisor._owned_cleanup(proc, None, None)
        assert monotonic() - start < 7
        assert proc.returncode == (-9 if ignore else -15)
        assert proc.stdout.closed
        with pytest.raises(ProcessLookupError):
            os.kill(proc.pid, 0)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3)
        proc.stdout.close()


def test_unreadable_process_and_stuck_broker_are_unresolved():
    class Child:
        stdout = None
        returncode = None

        def __init__(self):
            self.terms = self.kills = self.waits = 0

        def poll(self):
            return None

        def terminate(self):
            self.terms += 1

        def kill(self):
            self.kills += 1

        def wait(self, *, timeout):
            assert timeout == 3
            self.waits += 1
            raise subprocess.TimeoutExpired("private-sentinel", timeout)

        class Stdout:
            @staticmethod
            def close():
                pass

    release = threading.Event()
    broker = threading.Thread(target=release.wait, daemon=True)
    broker.start()
    p = Child()
    p.stdout = p.Stdout()
    try:
        assert not supervisor._owned_cleanup(p, None, broker)
        assert (p.terms, p.kills, p.waits) == (1, 1, 2)
    finally:
        release.set()
        broker.join(timeout=1)


@pytest.mark.parametrize("mode", ["term", "kill", "negative"])
def test_deployed_capability_profile_reaps_distinct_uid_worker(mode):
    # The existing lane guarantees a disposable user and network namespace.
    assert os.geteuid() == 0
    assert os.environ["FR6_PREP_PARENT_NET"] != os.readlink("/proc/self/ns/net")
    root = Path(__file__).resolve().parents[1]
    units = [
        root / "deploy/catruler-queue/catruler-queue.service",
        root / "deploy/catruler-queue/egress/catruler-queue.service",
    ]
    expected = {"CAP_SETUID", "CAP_SETGID", "CAP_KILL"}
    for unit in units:
        lines = unit.read_text().splitlines()
        [caps] = [
            line.partition("=")[2]
            for line in lines
            if line.startswith("CapabilityBoundingSet=")
        ]
        assert set(caps.split()) == expected and "NoNewPrivileges=yes" in lines
    caps = {"CAP_SETUID": "setuid", "CAP_SETGID": "setgid", "CAP_KILL": "kill"}
    if mode == "negative":
        expected.remove("CAP_KILL")
    bounding = "-all," + ",".join("+" + caps[x] for x in sorted(expected))
    code = r"""
import os, subprocess, sys
from tools import catruler_queue_supervisor as supervisor
mode = sys.argv[1]
child = r'''
import os, signal, sys, time
assert os.geteuid() == os.getegid() == 65534 and not os.getgroups()
status = dict(line.split(":",1) for line in open("/proc/self/status") if ":" in line)
assert int(status["CapEff"].strip(),16) == int(status["CapPrm"].strip(),16) == 0
assert status["NoNewPrivs"].strip() == "1"
if sys.argv[1] == "kill":
    signal.signal(signal.SIGTERM,signal.SIG_IGN)
print("ready",flush=True)
time.sleep(2 if sys.argv[1] == "negative" else 15)
'''
p = subprocess.Popen(
    ["/usr/bin/python3", "-I", "-B", "-c", child, mode],
    user=65534,group=65534,extra_groups=[],start_new_session=True,
    stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,env={},
)
try:
    assert p.stdout.readline() == b"ready\n"
    clean = supervisor._owned_cleanup(p,None,None)
    if mode == "negative":
        assert not clean
        assert p.wait(timeout=5) == 0
    else:
        assert clean and p.returncode == (-9 if mode=="kill" else -15)
finally:
    if p.poll() is None:
        p.wait(timeout=20)
    p.stdout.close()
"""
    subprocess.run(
        [
            "/usr/bin/setpriv",
            "--bounding-set=" + bounding,
            "--no-new-privs",
            sys.executable,
            "-B",
            "-c",
            code,
            mode,
        ],
        cwd=root,
        check=True,
        timeout=30,
        stdin=subprocess.DEVNULL,
    )
