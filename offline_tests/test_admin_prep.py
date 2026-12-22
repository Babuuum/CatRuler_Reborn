"""Offline checks for private one-control approval framing."""

import json
import socket
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from app.publication_queue.admin_prep import AdminEnvelope, db_uuid
from app.publication_queue.admin_prep_ticket import (
    AdminPrepTicket,
    read_admin_prep_ticket,
    send_admin_prep_ticket,
)
from app.publication_queue.child_protocol import PrepTicket, read_prep_ticket


def ticket():
    due = datetime(2030, 1, 2, 14, tzinfo=UTC)
    return AdminPrepTicket(
        uuid4(),
        uuid4(),
        uuid4(),
        "one",
        1,
        7,
        "a" * 32,
        "cf_flux_klein",
        "b" * 40,
        "sha256:" + "c" * 64,
        "d" * 64,
        "e" * 64,
        due.date(),
        due - timedelta(minutes=10),
        due,
        due + timedelta(minutes=1),
        due + timedelta(seconds=50),
        due - timedelta(seconds=5),
    )


@pytest.mark.parametrize(
    "change",
    [
        {"epoch": True},
        {"epoch": 0},
        {"model": "unapproved"},
        {"target": "one\n"},
        {"approval": UUID(int=0)},
        {"source": "a" * 39},
    ],
)
def test_bad_admin_scope_not_encoded(change):
    with pytest.raises(ValueError, match="invalid admin prep receipt"):
        replace(ticket(), **change).encode()


def test_expiry_and_lease_are_half_open_scope():
    t = ticket()
    for bad in (
        replace(t, expires=t.due),
        replace(t, utc_day=t.utc_day + timedelta(days=1)),
        replace(t, lease=t.due + timedelta(seconds=1)),
    ):
        assert not bad.valid()
    assert t.valid()


def test_framing_distinguishes_admin_and_ordinary_and_rejects_trailing():
    t = ticket()
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with left, right:
        send_admin_prep_ticket(left, t)
        assert read_admin_prep_ticket(right) == t
    with pytest.raises(ValueError):
        PrepTicket.decode(t.encode())
    with pytest.raises(ValueError):
        AdminPrepTicket.decode(t.encode() + b" ")
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with left, right:
        send_admin_prep_ticket(left, t)
        with pytest.raises(ValueError):
            read_prep_ticket(right)
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with left, right:
        left.send(t.encode())
        left.send(b"extra")
        left.shutdown(socket.SHUT_WR)
        with pytest.raises(ValueError, match="invalid admin prep framing"):
            read_admin_prep_ticket(right)


def test_separate_envelope_exact_json_and_no_extra_authority():
    t = ticket()
    envelope = AdminEnvelope(t.approval, t.plan, t.settings, t.expires)
    assert AdminEnvelope.parse(json.dumps(envelope.payload()).encode()) == envelope
    for extra in (
        {"version": True},
        {"recipient": "anything"},
        {"approval": str(uuid4()).upper()},
    ):
        with pytest.raises(ValueError):
            AdminEnvelope.parse(json.dumps(envelope.payload() | extra).encode())


def test_database_uuid_is_normalized_at_the_trusted_boundary_only():
    from asyncpg.pgproto.pgproto import UUID as PGUUID

    approved = uuid4()
    native = PGUUID(str(approved))
    assert type(native) is not UUID and db_uuid(native) == approved
    assert type(db_uuid(native)) is UUID
    with pytest.raises(ValueError):
        db_uuid(str(approved))


def test_db_scalar_binding_rejects_hostile_uuid_subclass():
    class Hidden(UUID):
        @property
        def int(self):
            raise AssertionError("untrusted scalar accessor")

    hostile = object.__new__(Hidden)
    with pytest.raises(ValueError, match="invalid admin prep owner"):
        db_uuid(hostile)


@pytest.mark.parametrize(
    "case,expected",
    [
        ("ok", "ready"),
        ("commit_ack_lost", "prep_unresolved"),
        ("ordinary_receipt", "prep_unresolved"),
        ("wrong_tuple", "prep_unresolved"),
        ("verify_denied", "prep_unresolved"),
        ("changed_descriptor", "prep_unresolved"),
        ("existing_marker", "standby"),
        ("explicit_denial", "admin_prep_blocked"),
    ],
)
def test_admin_supervisor_blocks_billing_and_role_handles_before_exact_ack(
    monkeypatch, case, expected
):
    from f6_tests.test_queue_supervisor import plans
    from tools import catruler_queue_supervisor as supervisor

    now = datetime.now(UTC)
    spec = replace(
        plans(now)[0].control,
        due=now + timedelta(minutes=2),
        deadline=now + timedelta(minutes=3),
    )
    env = AdminEnvelope(
        uuid4(), spec.plan_hash(), "e" * 64, spec.due + timedelta(seconds=50)
    )
    other = replace(env, configuration="f" * 64)
    t = AdminPrepTicket(
        env.approval,
        spec.occurrence,
        uuid4(),
        spec.target,
        spec.epoch,
        spec.group,
        spec.generation_account,
        "cf_flux_klein",
        spec.source,
        spec.image,
        env.plan,
        env.configuration,
        now.date(),
        spec.prepare_at,
        spec.due,
        spec.deadline,
        env.expires,
        spec.due,
    )
    assert t.valid()
    seen = []
    calls = []
    record = {"billing_evidence": {}}

    def scope(*_):
        calls.append("scope")
        return other if case == "changed_descriptor" and len(calls) > 1 else env

    def provision(*_, preflight=False, **__):
        seen.append("db_only" if preflight else "role_handles")
        assert preflight or case == "ok"
        return {}, ()

    def child(*args, ticket=None, admin=None, fence=None):
        mode = args[-1]
        assert admin == env
        seen.append(mode)
        if mode == "prepare-claim":
            return {
                "commit_ack_lost": "prep_unresolved",
                "ordinary_receipt": PrepTicket(env.plan, now.date(), t.owner, t.lease),
                "wrong_tuple": replace(t, settings="f" * 64),
                "explicit_denial": "admin_prep_blocked",
            }.get(case, t)
        if mode == "prepare-verify":
            assert ticket is t
            return (
                "prep_unresolved" if case == "verify_denied" else "prep_claim_current"
            )
        if mode == "prepare-preflight":
            assert case == "existing_marker"
            return "standby"
        assert mode == "prepare-run" and ticket is t and case == "ok"
        return "ready"

    def billing(_):
        assert case == "ok"
        seen.append("billing_marker")
        return True

    monkeypatch.setattr(supervisor, "read_json", lambda *_: record)
    monkeypatch.setattr(supervisor, "_admin_scope", scope)
    monkeypatch.setattr(
        supervisor, "_billing_marker_absent", lambda _: case != "existing_marker"
    )
    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(supervisor, "_run_child", child)
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    monkeypatch.setattr(supervisor, "_claim_billing", billing)
    assert supervisor.run_tick(spec) == expected
    if case == "ok":
        assert seen == [
            "db_only",
            "prepare-claim",
            "prepare-verify",
            "billing_marker",
            "role_handles",
            "prepare-run",
        ]
    else:
        assert not {"billing_marker", "role_handles", "prepare-run"} & set(seen)
        if case == "existing_marker":
            assert seen == ["db_only", "prepare-preflight"]


def test_admin_effectful_route_checks_exact_window_before_fake_wire():
    import asyncio

    import httpx

    from app.publication_queue.runtime import _GatedTransport

    async def verify():
        trace = []
        expires = ticket().expires
        at = expires - timedelta(milliseconds=1)

        async def gate():
            trace.append("proof")
            if at >= expires:
                raise RuntimeError("scope closed")

        async def wire(request):
            trace.append("actual_fake_transport")
            return httpx.Response(200, request=request)

        def factory():
            trace.append("transport_open")
            return httpx.MockTransport(wire)

        transport = _GatedTransport(gate, factory)
        try:
            request = httpx.Request("POST", "https://fixture.invalid/method")
            assert (await transport.handle_async_request(request)).status_code == 200
            at = expires
            with pytest.raises(RuntimeError, match="scope closed"):
                await transport.handle_async_request(request)
            assert trace == [
                "proof",
                "transport_open",
                "actual_fake_transport",
                "proof",
            ]
        finally:
            await transport.aclose()

    asyncio.run(verify())
