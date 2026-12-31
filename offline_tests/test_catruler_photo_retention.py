"""Synthetic runner checks. No transport, database, provider, or live filesystem."""

import asyncio
import json
import os
import socket
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from tools import catruler_photo_retention as r

NOW = datetime(2026, 12, 26, 4, tzinfo=UTC)
ORIGIN = datetime(2026, 10, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def forbid_wire(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Pure runner test attempted network or DB connection")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)


class Clock:
    def __init__(self):
        self.wall = NOW
        self.tick = 100.0

    def host(self):
        return r.HostClock(lambda: self.wall, lambda: self.tick)

    def move(self, seconds):
        self.wall += timedelta(seconds=seconds)
        self.tick += seconds


class Store:
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.cursor = None
        self.locked = None
        self.calls = []
        self.receipts = set()
        self.sessions = []
        self.fail_expire = self.fail_cas = self.fail_close = False
        self.bad_page = False
        self.page_override = None
        self.ack_override = None
        self.cancel_at = None
        self.skew = 0
        self.incomplete_receipt = False
        self.clock_hook = None
        self.expire_hook = None
        self.clock = Clock()
        self.result = "purged"

    async def connect(self):
        session = FakeSession(self, len(self.sessions))
        self.sessions.append(session)
        self.calls.append(("connect", session.sid))
        return session

    async def execute(self, synchronized=True):
        async def sync():
            return synchronized

        return await r.run(self.connect, synchronized=sync, clock=self.clock.host())


class FakeSession:
    def __init__(self, store, sid):
        self.s = store
        self.sid = sid
        self.closed = False

    def record(self, action, *args):
        assert not self.closed
        self.s.calls.append((action, self.sid, *args))

    def owned(self):
        assert self.s.locked == self.sid

    async def lock(self):
        self.record("lock")
        if self.s.locked is not None:
            return False
        self.s.locked = self.sid
        return True

    async def unlock(self):
        self.record("unlock")
        self.owned()
        if self.s.cancel_at == "unlock":
            raise asyncio.CancelledError
        self.s.locked = None
        return True

    async def clock(self):
        self.record("clock")
        self.owned()
        if self.s.clock_hook:
            self.s.clock_hook(self.s.clock)
        return self.s.clock.wall + timedelta(seconds=self.s.skew)

    async def cursor(self):
        self.record("cursor")
        self.owned()
        return self.s.cursor

    async def page(self, limit):
        self.record("page", limit)
        self.owned()
        selected = [
            {"due": due, "occurrence": occurrence, "cursor_due": self.s.cursor}
            for due, occurrence in self.s.rows
            if self.s.cursor is None or due > self.s.cursor
        ][:limit]
        if self.s.page_override:
            selected = self.s.page_override(selected)
        if self.s.bad_page:
            selected.reverse()
        return selected

    async def expire(self, candidate, host):
        self.record("expire", candidate.due)
        self.owned()
        assert host == self.s.clock.wall
        if self.s.expire_hook:
            self.s.expire_hook(self.s.clock)
        outcome = self.s.result(candidate) if callable(self.s.result) else self.s.result
        if self.s.cancel_at == "expire_before":
            raise asyncio.CancelledError
        if outcome == "purged":
            self.s.receipts.add((candidate.due, candidate.occurrence))
        if self.s.cancel_at == "expire_after":
            raise asyncio.CancelledError
        if self.s.fail_expire:
            raise RuntimeError("credential that must never appear in output")
        if self.s.ack_override is not None:
            return self.s.ack_override
        return {
            "outcome": outcome,
            "logical_bytes": r.MAX_SLOT_BYTES if outcome == "purged" else 0,
        }

    async def advance(self, cursor, due):
        self.record("advance", due)
        self.owned()
        assert self.s.cursor == cursor
        if self.s.cancel_at == "advance_before":
            raise asyncio.CancelledError
        self.s.cursor = due
        if self.s.cancel_at == "advance_after":
            raise asyncio.CancelledError
        if self.s.fail_cas:
            return False
        return True

    async def reset(self, cursor):
        self.record("reset")
        self.owned()
        assert self.s.cursor == cursor
        assert not [due for due, _ in self.s.rows if cursor is None or due > cursor]
        self.s.cursor = None
        return True

    async def receipt(self, candidate):
        self.record("receipt", candidate.due)
        assert self.sid > 0 and self.s.sessions[0].closed and self.s.locked is None
        if self.s.incomplete_receipt:
            return "absent"
        return (
            "purged"
            if (candidate.due, candidate.occurrence) in self.s.receipts
            else "HOLD"
        )

    async def close(self):
        self.record("close")
        if self.s.cancel_at == "close":
            raise asyncio.CancelledError
        if self.s.fail_close:
            raise RuntimeError("unconfirmed close")
        if self.s.locked == self.sid:
            self.s.locked = None
        self.closed = True

    def terminate(self):
        self.s.calls.append(("terminate", self.sid))
        self.closed = True


def rows(count, legacy=()):
    return [
        (ORIGIN + timedelta(hours=i), None if i in legacy else UUID(int=i + 1))
        for i in range(count)
    ]


def count(store, action):
    return sum(c[0] == action for c in store.calls)


@pytest.mark.asyncio
async def test_six_successful_slots_and_48_mib_limit():
    store = Store(rows(30))
    result = await store.execute()
    assert result.status == "cap_reached"
    assert (result.examined, result.successful, result.advanced) == (6, 6, 6)
    assert result.logical_bytes == 48 * 1024 * 1024
    assert result.backlog_present is True and result.more_pages is True
    assert count(store, "expire") == 6 and count(store, "reset") == 0
    assert store.cursor == rows(30)[5][0]
    assert store.locked is None and store.sessions[0].closed


@pytest.mark.asyncio
async def test_24_hold_legacy_busy_fairness_and_next_cycle_without_wrap():
    store = Store(rows(27, legacy=(0, 7)))
    store.result = lambda candidate: "busy" if candidate.occurrence.int % 2 else "held"
    first = await store.execute()
    assert first.examined == first.advanced == 24
    assert first.successful == first.logical_bytes == 0
    assert first.backlog_present is True and first.more_pages is None
    assert first.outcomes["legacy_skipped"] == 2
    assert first.outcomes["held"] + first.outcomes["busy"] == 22
    assert store.cursor == rows(27)[23][0]
    assert count(store, "reset") == 0
    second = await store.execute()
    assert second.examined == second.advanced == 3
    assert second.cycle_complete and store.cursor is None
    assert second.backlog_present is True and second.more_pages is False
    assert count(store, "reset") == 1 and count(store, "expire") == 25


@pytest.mark.asyncio
async def test_empty_page_resets_cursor_only_once():
    store = Store()
    store.cursor = ORIGIN
    result = await store.execute()
    assert result.status == "cycle_complete" and result.examined == 0
    assert result.backlog_present is None and result.more_pages is False
    assert count(store, "reset") == 1 and count(store, "expire") == 0


@pytest.mark.asyncio
async def test_overlapping_invocation_never_reads_or_mutates():
    store = Store(rows(2))
    store.locked = 777  # Another independent run holds lock.
    result = await store.execute()
    assert result.status == "lock_not_acquired" and store.locked == 777
    assert [c[0] for c in store.calls] == ["connect", "lock", "close"]


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["expire_ack", "cursor_ack"])
async def test_unknown_ack_stops_and_independent_receipt(mode):
    store = Store(rows(3))
    store.fail_expire = mode == "expire_ack"
    store.fail_cas = mode == "cursor_ack"
    result = await store.execute()
    assert result.status == "mutation_unknown" and result.receipt == "purged"
    assert result.backlog_present is None and result.more_pages is None
    assert count(store, "expire") == 1
    assert count(store, "advance") == (1 if mode == "cursor_ack" else 0)
    assert count(store, "reset") == count(store, "unlock") == 0
    trace = [c[0] for c in store.calls]
    assert trace.index("close") < trace.index("receipt")
    assert len(store.sessions) == 2 and all(s.closed for s in store.sessions)
    assert "credential" not in json.dumps(result.summary())


@pytest.mark.asyncio
async def test_absent_receipt_not_evidence_of_no_effect():
    store = Store(rows(2))
    store.fail_expire = store.incomplete_receipt = True
    result = await store.execute()
    assert result.status == "mutation_unknown" and result.receipt == "unknown"
    assert count(store, "advance") == 0 and len(store.receipts) == 1


@pytest.mark.asyncio
async def test_uncertain_session_teardown_refuses_receipt():
    store = Store(rows(2))
    store.fail_expire = store.fail_close = True
    result = await store.execute()
    assert result.status == "mutation_unknown" and result.receipt == "unknown"
    assert len(store.sessions) == 1 and count(store, "terminate") == 1
    assert count(store, "receipt") == count(store, "advance") == 0


@pytest.mark.asyncio
async def test_clock_unsynchronized_inert_and_bad_db_skew_no_mutation():
    store = Store(rows(1))
    result = await store.execute(synchronized=False)
    assert result.status == "clock_unsynchronized" and not store.calls
    store.skew = 6
    result = await store.execute()
    assert result.status == "db_clock_skew" and count(store, "expire") == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("shift", [-1, 6])
async def test_wall_reversal_or_monotonic_drift_blocks_before_expiry(shift):
    store = Store(rows(3))
    store.clock_hook = lambda c: setattr(c, "wall", c.wall + timedelta(seconds=shift))
    result = await store.execute()
    assert result.status == "host_clock_changed"
    assert (
        count(store, "expire") == count(store, "advance") == count(store, "reset") == 0
    )


@pytest.mark.asyncio
async def test_little_time_remaining_prevents_next_candidate():
    store = Store(rows(30))
    store.expire_hook = lambda c: c.move(51)
    result = await store.execute()
    assert result.status == "time_budget" and result.examined == 1
    assert count(store, "expire") == 1 and count(store, "advance") == 1


@pytest.mark.asyncio
async def test_reversed_page_invalid_no_mutation():
    store = Store(rows(2))
    store.bad_page = True
    result = await store.execute()
    assert result.status == "invalid_page"
    assert count(store, "expire") == count(store, "advance") == 0


def test_default_cli_never_reads_config_or_connects(monkeypatch, capsys):
    def forbidden(*args, **kwargs):
        pytest.fail("default mode touched credential/transport")

    monkeypatch.setattr(r, "_read_config", forbidden)
    monkeypatch.setattr(r, "connect_local", forbidden)
    assert r.main([]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "disabled"


def test_explicit_config_disallows_network_and_never_logs_secret(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(tmp_path))
    monkeypatch.setattr(r, "_dedicated_identity", lambda: (1234, 1234))
    f = tmp_path / r.CREDENTIAL
    payload = {
        "host": "127.0.0.1",
        "port": 5432,
        "database": "catruler_queue",
        "marker": "not_a_real_marker_123",
        "password": "synthetic_example_no_secret",
        "target": r.TARGET,
    }
    f.write_text(json.dumps(payload))
    f.chmod(0o400)
    assert r.main(["--run"]) == 78  # Denied before any possible connection.
    output = capsys.readouterr().out
    assert payload["password"] not in output and payload["marker"] not in output
    assert json.loads(output)["status"] == "not_admitted"


def test_timer_singleton_persistent_utc_and_no_provider_or_restarts():
    directory = Path(__file__).resolve().parents[1] / "deploy/catruler-queue"
    timer = (directory / "catruler-photo-retention.timer").read_text()
    unit = (directory / "catruler-photo-retention.service").read_text()
    assert "OnCalendar=*-*-* 04:00:00 UTC" in timer and "Persistent=true" in timer
    assert "Unit=catruler-photo-retention.service" in timer
    assert "TimeoutStartSec=75s" in unit and "Restart=no" in unit
    assert "Type=oneshot" in unit and "RestrictAddressFamilies=AF_UNIX" in unit
    assert "tools.catruler_photo_retention --run" in unit


@pytest.mark.asyncio
async def test_complete_cycle_from_null_only_reports_bounded_observed_empty():
    store = Store(rows(2))
    result = await store.execute()
    assert result.cycle_complete and result.backlog_present is False
    assert result.more_pages is False
    assert store.cursor is None and count(store, "reset") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["expire_before", "expire_after", "advance_before", "advance_after"]
)
async def test_cancellation_before_or_after_mutation_ack_never_retries(mode):
    store = Store(rows(3))
    store.cancel_at = mode
    with pytest.raises(asyncio.CancelledError):
        await store.execute()
    assert count(store, "expire") == 1 and count(store, "advance") <= 1
    assert count(store, "reset") == count(store, "unlock") == 0
    assert store.sessions[0].closed
    assert count(store, "receipt") == 1 and store.sessions[1].closed
    assert len(store.receipts) == (0 if mode == "expire_before" else 1)
    assert (store.cursor is not None) == (mode == "advance_after")


@pytest.mark.asyncio
async def test_cancellation_on_close_terminates_and_has_no_observer():
    store = Store(rows(2))
    store.fail_expire = True
    store.cancel_at = "close"
    result = await store.execute()
    assert result.status == "mutation_unknown" and result.receipt == "unknown"
    assert count(store, "terminate") == 1
    assert count(store, "receipt") == count(store, "advance") == 0


@pytest.mark.asyncio
async def test_cancellation_on_unlock_still_closes_old_connection():
    store = Store()
    store.cancel_at = "unlock"
    result = await store.execute()
    assert result.status == "unlock_unknown"
    assert store.sessions[0].closed and count(store, "close") == 1
    assert count(store, "receipt") == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mutate",
    [
        lambda p: [p[0], p[0]],
        lambda p: [{**p[0], "occurrence": UUID(int=0)}],
        lambda p: [{**p[0], "occurrence": "not-uuid"}],
        lambda p: [{**p[0], "due": None}],
        lambda p: [{**p[0], "cursor_due": ORIGIN}],
        lambda p: p * 13,
    ],
)
async def test_bad_page_shapes_fail_closed(mutate):
    store = Store(rows(2))
    store.page_override = mutate
    result = await store.execute()
    assert result.status in ("invalid_page", "invalid_timestamp")
    assert (
        count(store, "expire") == count(store, "advance") == count(store, "reset") == 0
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ack",
    [
        {"outcome": "bad", "logical_bytes": 0},
        {"outcome": "purged", "logical_bytes": True},
        {"outcome": "purged", "logical_bytes": 0},
        {"outcome": "purged", "logical_bytes": r.MAX_SLOT_BYTES + 1},
        {"outcome": "purged", "logical_bytes": -1},
        {"outcome": "held", "logical_bytes": 1},
    ],
)
async def test_malformed_expiry_ack_never_advances(ack):
    store = Store(rows(3))
    store.ack_override = ack
    result = await store.execute()
    assert result.status == "mutation_unknown" and result.successful == 0
    assert count(store, "expire") == 1 and count(store, "advance") == 0
    assert result.logical_bytes == 0 and result.more_pages is None


@pytest.fixture
def fake_cfg():
    return {
        "host": "/run/catruler-test-db",
        "port": 5432,
        "database": "catruler_queue",
        "marker": "not_a_real_marker_123",
        "password": "synthetic_example_no_secret",
        "target": r.TARGET,
    }


def test_credential_bytes_exact_and_reject_links_or_wrong_mode(tmp_path, fake_cfg):
    f = tmp_path / r.CREDENTIAL
    raw = json.dumps(fake_cfg).encode()
    f.write_bytes(raw)
    f.chmod(0o400)
    fd = os.open(tmp_path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        assert (
            r._parse_config(r._credential_bytes(fd, os.geteuid(), os.getegid()))
            == fake_cfg
        )
        f.chmod(0o600)
        with pytest.raises(r.HoldError):
            r._credential_bytes(fd, os.geteuid(), os.getegid())
        f.chmod(0o400)
        alt = tmp_path / "other"
        alt.hardlink_to(f)
        with pytest.raises(r.HoldError):
            r._credential_bytes(fd, os.geteuid(), os.getegid())
        f.unlink()
        f.symlink_to(alt)
        with pytest.raises(OSError):
            r._credential_bytes(fd, os.geteuid(), os.getegid())
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    "bad",
    [
        {"host": "127.0.0.1"},
        {"host": "/run/../socket"},
        {"port": True},
        {"database": "other"},
        {"target": "other"},
    ],
)
def test_bad_credential_values_never_reach_db(fake_cfg, bad):
    with pytest.raises(r.HoldError):
        r._parse_config(json.dumps(fake_cfg | bad).encode())


def test_os_identity_exact_unprivileged_account(monkeypatch):
    monkeypatch.setattr(
        r.pwd, "getpwnam", lambda name: SimpleNamespace(pw_uid=42, pw_gid=43)
    )
    monkeypatch.setattr(r.grp, "getgrnam", lambda name: SimpleNamespace(gr_gid=43))
    monkeypatch.setattr(r.os, "getuid", lambda: 42)
    monkeypatch.setattr(r.os, "geteuid", lambda: 42)
    monkeypatch.setattr(r.os, "getgid", lambda: 43)
    monkeypatch.setattr(r.os, "getegid", lambda: 43)
    monkeypatch.setattr(r.os, "getgroups", lambda: [43])
    assert r._dedicated_identity() == (42, 43)
    monkeypatch.setattr(r.os, "geteuid", lambda: 0)
    with pytest.raises(r.HoldError):
        r._dedicated_identity()
    monkeypatch.setattr(r.os, "geteuid", lambda: 42)
    monkeypatch.setattr(r.os, "getgroups", lambda: [43, 0])
    with pytest.raises(r.HoldError):
        r._dedicated_identity()


class ModeTransactionFake:
    mode_active = False
    mode_path_set = False
    mode_events = None
    mode_failure = None

    def transaction(self, **kwargs):
        assert kwargs == {"readonly": True}
        assert self.mode_events is None
        self.mode_events = []
        return self

    async def __aenter__(self):
        assert not self.mode_active
        self.mode_active = True
        self.mode_events.append("begin")
        return self

    async def execute(self, sql):
        assert self.mode_active and sql == "SET LOCAL search_path=pg_catalog"
        self.mode_events.append("set_local")
        if self.mode_failure == "set_local":
            raise RuntimeError("set_local failed")
        self.mode_path_set = True
        return "SET"

    def check_mode(self):
        assert self.mode_active and self.mode_path_set
        self.mode_events.append("query")

    async def __aexit__(self, kind, value, trace):
        assert self.mode_active
        self.mode_active = self.mode_path_set = False
        self.mode_events.append("rollback" if kind else "commit")
        if self.mode_failure == "commit":
            raise RuntimeError("commit unknown")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wrong", [None, "role", "marker", "inet", "inet_type", "missing"]
)
async def test_actual_db_identity_marker_unix_and_role_negative(
    fake_cfg, wrong, monkeypatch
):
    values = [r.ROLE, r.ROLE, fake_cfg["database"], fake_cfg["marker"], True]
    if wrong == "role":
        values[1] = "different_role"
    elif wrong == "marker":
        values[3] = "different_marker"
    elif wrong == "inet":
        values[4] = False
    elif wrong == "inet_type":
        values[4] = 1
    elif wrong == "missing":
        values.pop()

    class Conn(ModeTransactionFake):
        terminated = False

        async def fetchrow(self, sql):
            assert (
                "inet_server_addr() IS NULL" in sql
                and "inet_server_port() IS NULL" in sql
            )
            assert "session_user, current_user, current_database()" in sql
            return tuple(values)

        async def fetchval(self, sql, *args):
            if sql == r.RECOVERY_CATALOG_SQL:
                return "absent"
            if sql == r.CATALOG_FUNCTION_SQL_V1:
                assert args == (r.CATALOG_FUNCTION_BODY_SHA_V1, r.ROLE)
                return True
            if sql == "SELECT publication_f6.photo_retention_catalog_sha_v1()":
                assert not args
                return r.CATALOG_SHA_V1
            self.check_mode()
            if sql == r.STOCK_RETENTION_CATALOG_SQL:
                assert not args
                return r.CATALOG_SHA_V1
            assert sql == r.ADMIN_METADATA_SQL_V1
            assert args == (r.ADMIN_FENCE_BODY_SHA_V1,)
            return "bare"

        def terminate(self):
            self.terminated = True

    conn = Conn()

    async def connect(**kwargs):
        assert kwargs["user"] == r.ROLE and kwargs["host"] == fake_cfg["host"]
        assert kwargs["server_settings"]["lock_timeout"] == "1000"
        assert kwargs["server_settings"]["statement_timeout"] == "5000"
        return conn

    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    if wrong is None:
        wrapped = await r.connect_local(fake_cfg)
        assert wrapped.conn is conn and not conn.terminated
        assert conn.mode_events == ["begin", "set_local", "query", "query", "commit"]
        assert not conn.mode_active
    else:
        with pytest.raises(r.HoldError):
            await r.connect_local(fake_cfg)
        assert conn.terminated and conn.mode_events is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [
        None,
        "malformed",
        123,
        RuntimeError("credential-like private failure"),
    ],
)
async def test_catalog_readiness_wrong_or_missing_function_fails_closed(
    fake_cfg, value, monkeypatch
):
    class Conn:
        terminated = False
        catalog_calls = 0

        async def fetchrow(self, sql):
            return (r.ROLE, r.ROLE, fake_cfg["database"], fake_cfg["marker"], True)

        async def fetchval(self, sql, *args):
            if sql == r.RECOVERY_CATALOG_SQL:
                return "absent"
            if sql == r.CATALOG_FUNCTION_SQL_V1:
                assert args == (r.CATALOG_FUNCTION_BODY_SHA_V1, r.ROLE)
                return True
            assert (
                sql == "SELECT publication_f6.photo_retention_catalog_sha_v1()"
                and not args
            )
            self.catalog_calls += 1
            if isinstance(value, Exception):
                raise value
            return value

        def terminate(self):
            self.terminated = True

    conn = Conn()

    async def connect(**kwargs):
        return conn

    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    with pytest.raises((r.HoldError, RuntimeError)):
        await r.connect_local(fake_cfg)
    assert conn.catalog_calls == 1 and conn.terminated


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "catalog,mode,admitted,checks",
    [
        (r.CATALOG_SHA_V1, "bare", True, 2),
        (r.ADMIN_CATALOG_SHA_V1, "admin", True, 2),
        (r.CATALOG_SHA_V1, "admin", False, 2),
        (r.ADMIN_CATALOG_SHA_V1, "bare", False, 2),
        (r.CATALOG_SHA_V1, "hold", False, 2),
        (r.ADMIN_CATALOG_SHA_V1, "hold", False, 2),
        (r.ADMIN_CATALOG_SHA_V1, None, False, 2),
        (r.ADMIN_CATALOG_SHA_V1, 1, False, 2),
        (r.ADMIN_CATALOG_SHA_V1, "ADMIN", False, 2),
        (r.ADMIN_CATALOG_SHA_V1, RuntimeError("metadata unavailable"), False, 2),
        (None, "admin", False, 1),
        (
            "8238092528c09b973cf5a530f391397cddd77a0901928f64c2b0cc72815330ed",
            "admin",
            False,
            1,
        ),
        (
            "fc85c4bbb77f21312b7a4334a59b14c81826b011582d6bce4c05f6911417e5aa",
            "admin",
            False,
            1,
        ),
    ],
)
async def test_catalog_mode_pair_exact_and_prelock(
    fake_cfg, monkeypatch, catalog, mode, admitted, checks
):
    calls = []

    class Conn(ModeTransactionFake):
        terminated = False

        async def fetchrow(self, sql):
            assert "inet_server_addr() IS NULL" in sql
            return (r.ROLE, r.ROLE, fake_cfg["database"], fake_cfg["marker"], True)

        async def fetchval(self, sql, *args):
            if sql == r.RECOVERY_CATALOG_SQL:
                return "absent"
            calls.append((sql, args))
            if len(calls) == 1:
                assert sql == r.CATALOG_FUNCTION_SQL_V1
                assert args == (r.CATALOG_FUNCTION_BODY_SHA_V1, r.ROLE)
                return True
            if len(calls) == 2:
                assert sql == "SELECT publication_f6.photo_retention_catalog_sha_v1()"
                assert not args
                return (
                    "a" * 64
                    if admitted and mode == "admin"
                    else catalog or r.ADMIN_CATALOG_SHA_V1
                )
            self.check_mode()
            if len(calls) == 3:
                assert sql == r.STOCK_RETENTION_CATALOG_SQL
                assert not args
                return catalog
            assert sql == r.ADMIN_METADATA_SQL_V1
            assert args == (r.ADMIN_FENCE_BODY_SHA_V1,)
            if isinstance(mode, Exception):
                raise mode
            return mode

        def terminate(self):
            self.terminated = True

    conn = Conn()

    async def connect(**kwargs):
        return conn

    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    if admitted:
        wrapped = await r.connect_local(fake_cfg)
        assert wrapped.conn is conn and not conn.terminated
    else:
        with pytest.raises((r.HoldError, RuntimeError)):
            await r.connect_local(fake_cfg)
        assert conn.terminated
    assert not conn.mode_active
    assert conn.mode_events == [
        "begin",
        "set_local",
        *(["query"] * checks),
        "commit" if admitted else "rollback",
    ]
    assert len(calls) == checks + 2
    assert all("run_lock" not in call[0] for call in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "metadata", [False, None, 1, "true", RuntimeError("metadata unavailable")]
)
async def test_catalog_function_untrusted_not_invoked(fake_cfg, monkeypatch, metadata):
    calls = []

    class Conn:
        terminated = False

        async def fetchrow(self, sql):
            assert "inet_server_addr() IS NULL" in sql
            return (r.ROLE, r.ROLE, fake_cfg["database"], fake_cfg["marker"], True)

        async def fetchval(self, sql, *args):
            if sql == r.RECOVERY_CATALOG_SQL:
                return "absent"
            calls.append((sql, args))
            assert sql == r.CATALOG_FUNCTION_SQL_V1
            assert args == (r.CATALOG_FUNCTION_BODY_SHA_V1, r.ROLE)
            if isinstance(metadata, Exception):
                raise metadata
            return metadata

        def terminate(self):
            self.terminated = True

    conn = Conn()

    async def connect(**kwargs):
        return conn

    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    with pytest.raises((r.HoldError, RuntimeError)):
        await r.connect_local(fake_cfg)
    assert len(calls) == 1 and conn.terminated


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["set_local", "commit"])
async def test_catalog_mode_transaction_failure_terminates_prelock(
    fake_cfg, monkeypatch, failure
):
    class Conn(ModeTransactionFake):
        terminated = False
        mode_failure = failure

        async def fetchrow(self, sql):
            return (r.ROLE, r.ROLE, fake_cfg["database"], fake_cfg["marker"], True)

        async def fetchval(self, sql, *args):
            if sql == r.RECOVERY_CATALOG_SQL:
                return "absent"
            if sql == r.CATALOG_FUNCTION_SQL_V1:
                return True
            if sql == "SELECT publication_f6.photo_retention_catalog_sha_v1()":
                return r.ADMIN_CATALOG_SHA_V1
            self.check_mode()
            if sql == r.STOCK_RETENTION_CATALOG_SQL:
                return r.ADMIN_CATALOG_SHA_V1
            assert sql == r.ADMIN_METADATA_SQL_V1
            return "admin"

        def terminate(self):
            self.terminated = True

    conn = Conn()

    async def connect(**kwargs):
        return conn

    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    with pytest.raises(RuntimeError):
        await r.connect_local(fake_cfg)
    assert conn.terminated and not conn.mode_active
    if failure == "set_local":
        assert conn.mode_events == ["begin", "set_local", "rollback"]
    else:
        assert conn.mode_events == ["begin", "set_local", "query", "query", "commit"]
