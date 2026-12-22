"""Offline checks for private handoff rejection and single-owner cleanup."""

import os
import subprocess
import sys
import threading
from contextlib import ExitStack
from datetime import UTC, datetime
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
