"""AC1 admission wiring with synthetic authority, no DB or external endpoints."""

import asyncio
import os
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from app.publication_queue.child_protocol import decode_status
from app.publication_queue.runtime import Runtime, RuntimeDeniedError
from app.publication_queue.stock_ticket import StockTicket
from app.publication_queue.stock_timing import cutoff
from f6_tests.test_marked_stock_scheduler import stock_spec
from tools import catruler_queue_run as child
from tools import catruler_queue_supervisor as supervisor


@pytest.mark.parametrize(
    "status,code,expected",
    [
        (b"auth_ok\n", 0, "auth_ok"),
        (b"auth_ok\n", 1, "child_unresolved"),
        (b"auth_community_denied\n", 1, "auth_community_denied"),
        (b"ready\n", 0, "child_unresolved"),
        (b"auth_ok\nextra\n", 0, "child_unresolved"),
    ],
)
def test_auth_status_contract(status, code, expected):
    assert decode_status("auth-preflight", status, code) == expected


@pytest.mark.parametrize("extra", ["--claim-fd", "--admin-fd", "--stock-authority-fd"])
def test_auth_child_rejects_effect_descriptors(monkeypatch, extra):
    spec = stock_spec(datetime.now(UTC) + timedelta(seconds=1319))
    monkeypatch.setattr(child, "read_spec", lambda fd: spec)
    resolver = AsyncMock(side_effect=AssertionError("resolver must stay dormant"))
    monkeypatch.setattr(child, "resolve_runtime", resolver)
    args = child.parse(
        ["auth-preflight", "--spec-fd", "10", "--provision-fd", "11", extra, "12"]
    )
    assert asyncio.run(child.execute(args)) == "not_admitted"
    resolver.assert_not_called()


@pytest.mark.parametrize(
    "outcome,changed",
    [
        ("auth_ok", False),
        ("auth_community_denied", False),
        ("auth_ok", True),
        ("child_unresolved", False),
    ],
)
def test_supervisor_auth_before_claim_and_denial_once(monkeypatch, outcome, changed):
    spec = stock_spec(datetime.now(UTC) + timedelta(seconds=1319))
    fence = object()
    roles = {"provider": "provider", "billing_evidence": {}}
    ticket = StockTicket(
        spec.plan_hash(),
        spec.occurrence,
        spec.prepare_at.date(),
        uuid4(),
        cutoff(spec, "lease"),
    )
    seen = []
    consumed = []
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda f: None)
    monkeypatch.setattr(
        supervisor,
        "read_json",
        lambda path, stack: roles if path.name == "roles.json" else {},
    )
    versions = iter(["v1", "v2" if changed else "v1"])
    monkeypatch.setattr(supervisor, "_auth_versions", lambda *a: next(versions))

    def intent(*a):
        if consumed:
            raise FileExistsError
        consumed.append(True)
        seen.append("intent")

    monkeypatch.setattr(supervisor, "_auth_intent", intent)

    def provision(spec, stack, now, **kw):
        return {"auth": kw.get("auth_preflight", False)}, ()

    monkeypatch.setattr(supervisor, "_provision", provision)

    def launch(actual, stack, payload, fds, mode, **kw):
        if mode == "recovered-ready-proof":
            assert actual is spec and "fence" not in kw
            return "recovery_absent"
        assert actual is spec and kw["fence"] is fence
        seen.append(mode)
        if mode == "auth-preflight":
            assert payload["auth"] and consumed
            return outcome
        assert outcome == "auth_ok" and not changed
        return ticket if mode == "prepare-claim" else "ready"

    monkeypatch.setattr(supervisor, "_run_child", launch)
    result = supervisor._guarded_tick(spec, preflight=False, fence=fence)
    if outcome == "auth_ok" and not changed:
        assert result == "ready"
        assert seen == ["intent", "auth-preflight", "prepare-claim", "prepare-run"]
    else:
        assert result != "ready"
        assert seen == ["intent", "auth-preflight"]
    # A fresh process cannot reconstruct success from the durable intent.
    monkeypatch.setattr(supervisor, "_auth_versions", lambda *a: "v1")
    assert supervisor._guarded_tick(spec, preflight=False, fence=fence) != "ready"
    assert seen.count("auth-preflight") == 1


def test_auth_intent_exclusive_private_and_synced(tmp_path, monkeypatch):
    spec = stock_spec(datetime.now(UTC) + timedelta(seconds=1319))
    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    checks = []
    synced = []
    fence = SimpleNamespace(
        directory=directory,
        vacant=lambda: checks.append("vacant"),
        _leaf_identity=lambda fd, name: checks.append("leaf"),
    )
    monkeypatch.setattr(
        supervisor, "_check_effect_fence", lambda f: checks.append("fence")
    )
    real_sync = os.fsync
    monkeypatch.setattr(
        supervisor.os, "fsync", lambda fd: (synced.append(fd), real_sync(fd))
    )
    try:
        supervisor._auth_intent(spec, fence)
        assert checks[0:2] == ["fence", "vacant"]
        assert len(synced) == 2 and synced[-1] == directory
        path = next(tmp_path.iterdir())
        assert path.stat().st_mode & 0o777 == 0o600
        with pytest.raises(FileExistsError):
            supervisor._auth_intent(spec, fence)
    finally:
        os.close(directory)


def test_auth_launcher_broker_without_stock_or_claim(monkeypatch):
    spec = stock_spec(datetime.now(UTC) + timedelta(seconds=1319))
    role = SimpleNamespace(pw_uid=1001, pw_gid=1001)
    owner = SimpleNamespace(pw_uid=1002)
    monkeypatch.setattr(
        supervisor.pwd, "getpwnam", lambda name: owner if name == "babuuum" else role
    )
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda f: None)
    monkeypatch.setattr(
        supervisor, "_descriptor", lambda data, stack: 80 if "provider" in data else 81
    )
    monkeypatch.setattr(supervisor, "_photo_directory", lambda cfg: object())
    monkeypatch.setattr(supervisor, "_inflight_record", lambda *a: b"auth")

    def reserve(raw):
        return os.open("/dev/null", os.O_RDONLY)

    fence = SimpleNamespace(reserve=reserve, _record_matches=lambda *a: None)
    observed = []

    def launch(*args, **kw):
        argv, fds = args[11:13]
        assert args[8] == "auth-preflight"
        assert args[1] is not None and args[2] is not None
        assert args[5] is args[6] is None
        assert (
            "--stock-authority-fd" not in argv
            and "--claim-fd" not in argv
            and "--admin-fd" not in argv
        )
        assert "stock_channel" not in kw
        observed.append(True)
        return "auth_ok"

    monkeypatch.setattr(supervisor, "_launch_owned", launch)
    payload = {
        "photo": dict(
            path="/home/babuuum/.config/catruler-private",
            uid=1002,
            dev=1,
            ino=2,
            initial=True,
        ),
        "provider": {"token_fd": None, "billing_fd": None},
    }
    with ExitStack() as stack:
        assert (
            supervisor._launch_prepared_child(
                spec, stack, payload, (), "auth-preflight", None, None, fence
            )
            == "auth_ok"
        )
    assert observed == [True]
