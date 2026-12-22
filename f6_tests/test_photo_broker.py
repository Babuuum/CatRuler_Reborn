import os
import socket
import threading
from time import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.publication_queue import photo_broker as broker
from app.publication_queue.photo_grant_candidate import _Secret

SCOPE = b"a" * 64 + b":4:209:1893456000:" + b"b" * 32
TOKEN = b"synthetic-photo-test-value"
ATTEMPT = b"f" * 32


def harness(monkeypatch, *, pid=None, deadline=None):
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    a.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
    a.settimeout(0.05)
    read = Mock(return_value=SimpleNamespace(version=(1,), secret=_Secret(TOKEN)))
    monkeypatch.setattr(broker, "_owner_read", read)
    worker = threading.Thread(
        target=broker.serve,
        args=(
            a,
            (pid or os.getpid(), os.getuid(), os.getgid()),
            SCOPE,
            deadline if deadline is not None else time() + 10,
            object(),
        ),
    )
    worker.start()
    return broker.BrokerPhotoSource(b.detach(), SCOPE), worker, read


def test_private_snapshot_bound_once_and_swap_before_wire(monkeypatch):
    photo, worker, read = harness(monkeypatch)
    try:
        assert not read.called
        assert photo.snapshot() == TOKEN.decode()
        assert photo.snapshot() is None
        assert photo.current()
        assert photo.bind(ATTEMPT)
        assert not photo.bind(b"e" * 32)
        assert photo.current()
        read.return_value = SimpleNamespace(version=(2,), secret=_Secret(TOKEN))
        assert not photo.current()
        assert not photo.current()
    finally:
        photo.close()
        worker.join(timeout=2)
    assert not worker.is_alive()


@pytest.mark.parametrize("kind", ["peer", "scope", "truncation", "expiry"])
def test_invalid_wire_never_reads_source(monkeypatch, kind):
    photo, worker, read = harness(
        monkeypatch,
        pid=(os.getpid() + 1 if kind == "peer" else None),
        deadline=(time() - 1 if kind == "expiry" else None),
    )
    try:
        if kind == "scope":
            photo.scope = SCOPE.replace(b":4:", b":5:")
        if kind == "truncation":
            photo.scope = b"x" * 900
        try:
            assert photo.snapshot() is None
        except (BrokenPipeError, ConnectionResetError):
            assert kind in ("truncation", "expiry")
        assert not read.called
    finally:
        photo.close()
        worker.join(timeout=2)
    assert not worker.is_alive()
