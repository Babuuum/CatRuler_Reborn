"""Receipt recovery admission without credentials, network or database effects."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.publication_queue import ready_transfer
from app.publication_queue.child_protocol import decode_status
from app.publication_queue.runtime import Runtime
from f6_tests.test_marked_stock_scheduler import stock_spec
from tools import catruler_queue_supervisor as supervisor


class Result:
    def __init__(self, value):
        self.value = value

    def one(self):
        return self.value

    def scalar_one(self):
        return self.value

    def mappings(self):
        return self

    def all(self):
        return self.value


class Connection:
    def __init__(self, *values):
        self.values = iter(values)
        self.queries = []

    async def execute(self, query, parameters=None):
        self.queries.append(str(query))
        return Result(next(self.values))


class Engine:
    def __init__(self, conn):
        self.conn = conn

    @asynccontextmanager
    async def connect(self):
        yield self.conn


def spec():
    return stock_spec(datetime.now(UTC) + timedelta(seconds=1319))


def exact(s):
    return dict(
        target=s.target,
        due=s.due,
        epoch=s.epoch,
        group_id=s.group,
        prepare_at=s.prepare_at,
        deadline=s.deadline,
        caption_hash="a" * 64,
        frame_hashes=["b" * 64] * 4,
        **s.identity_policy().parameters(),
    )


@pytest.mark.parametrize("objects", [(False, False), (True, True)])
def test_explicit_absence(objects):
    s = spec()
    conn = Connection(objects, False)
    assert asyncio.run(ready_transfer.spec_receipt(conn, s)) is None
    assert len(conn.queries) == (1 if not objects[0] else 2)


@pytest.mark.parametrize("objects", [(False, True), (True, False)])
def test_partial_installation_denies(objects):
    with pytest.raises(ValueError):
        asyncio.run(ready_transfer.spec_receipt(Connection(objects), spec()))


@pytest.mark.parametrize("field", list(exact(spec())))
def test_full_identity_mismatch_denies(field):
    s = spec()
    row = exact(s)
    # Payload hashes are compared against the locked appointment in VKQueue.
    if field in ("caption_hash", "frame_hashes"):
        return
    row[field] = None
    with pytest.raises(ValueError):
        asyncio.run(
            ready_transfer.spec_receipt(Connection((True, True), True, [row]), s)
        )


@pytest.mark.parametrize("rows", [[], [dict()], [dict(), dict()]])
def test_invalid_marked_view_denies(rows):
    with pytest.raises((ValueError, KeyError)):
        asyncio.run(
            ready_transfer.spec_receipt(Connection((True, True), True, rows), spec())
        )


def test_recovered_runtime_is_queue_only():
    s = spec()
    runtime = object.__new__(Runtime)
    runtime.spec = s
    runtime.engine = Engine(Connection((True, True), True, [exact(s)]))
    runtime._preflight = AsyncMock()
    runtime._status = AsyncMock(
        return_value=SimpleNamespace(
            state="ready", prepare_at=s.prepare_at, deadline=s.deadline
        )
    )
    assert asyncio.run(runtime.recovered_ready_proof()) == "recovered_ready"
    runtime._preflight.assert_awaited_once_with(enforce_window=False)


@pytest.mark.parametrize(
    "result,expected",
    [
        ("recovered_ready", "standby"),
        ("not_admitted", "not_admitted"),
        ("auth_ok", "not_admitted"),
    ],
)
def test_supervisor_recovery_skips_all_effects(monkeypatch, result, expected):
    s = spec()
    seen = []
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda f: None)
    monkeypatch.setattr(supervisor, "read_json", lambda *a: {})
    monkeypatch.setattr(supervisor, "_provision", lambda *a, **kw: ({}, ()))

    def launch(*args, **kw):
        seen.append(args[-1])
        assert args[-1] == "recovered-ready-proof"
        assert "fence" not in kw
        return result

    monkeypatch.setattr(supervisor, "_run_child", launch)
    assert supervisor._guarded_tick(s, preflight=False, fence=object()) == expected
    assert seen == ["recovered-ready-proof"]


@pytest.mark.parametrize(
    "status,code,expected",
    [
        (b"recovered_ready\n", 0, "recovered_ready"),
        (b"recovery_absent\n", 0, "recovery_absent"),
        (b"not_admitted\n", 1, "not_admitted"),
        (b"auth_ok\n", 0, "child_unresolved"),
        (b"recovered_ready\n", 1, "child_unresolved"),
    ],
)
def test_strict_recovery_protocol(status, code, expected):
    assert decode_status("recovered-ready-proof", status, code) == expected
