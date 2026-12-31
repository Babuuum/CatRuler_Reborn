"""Exact CLI prepare-run + real Runtime/PreparationWorker/DailyGeneration.
Synthetic queue transaction acknowledgments and HTTP MockTransport only; no PG,
credential reads or external traffic. This tests the previously skipped binding.
"""

import asyncio
import json
import os
import socket
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest

from app.publication_queue import runtime as rt
from app.publication_queue.admin_prep import AdminEnvelope
from app.publication_queue.admin_prep_ticket import (
    AdminPrepTicket,
    send_admin_prep_ticket,
)
from app.publication_queue.prep_worker import DirectFreeAuthority
from app.services.catruler_workers_free import DailyWorkersFreePolicy
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN, runtime_response
from f6_tests.test_provider_wire_integration import Leaf, Sink
from tools import catruler_queue_run as cli


def spec_for(now, policy):
    due = now + timedelta(minutes=5)
    return rt.RuntimeSpec(
        source="b" * 40,
        image="sha256:" + "c" * 64,
        host="fixture",
        schema="publication_f6",
        database="vk_test",
        db_role="catruler_queue_worker",
        restore_floor=3,
        target="one",
        owner=uuid4(),
        channel=uuid4(),
        group=7,
        photo_account="42",
        generation_account=ACCOUNT,
        occurrence=uuid4(),
        due=due,
        deadline=due + timedelta(minutes=1),
        epoch=1,
        photo_source="photo",
        wall_source="wall",
        reader_source="reader",
        entry_source=cli.RESOLVER,
        enabled=True,
        identity_policy_version=1 if policy else None,
        identity_source_tree="d" * 40 if policy else None,
    )


def prohibit_network(monkeypatch):
    def deny(*args, **kwargs):
        pytest.fail("Physical network is forbidden in this focused CLI fixture")

    monkeypatch.setattr(socket.socket, "connect", deny)
    monkeypatch.setattr(socket.socket, "connect_ex", deny)
    monkeypatch.setattr(socket, "getaddrinfo", deny)


@pytest.mark.parametrize("case", ["policy1", "legacy", "wrong_ticket", "zero_uuid"])
def test_prepare_run_real_runtime_and_fake_provider_wire(monkeypatch, case):
    now = datetime.now(UTC)
    # Keep one synthetic ticket within its real UTC-day contract. Near midnight
    # the fixture clock can safely move because no DB/production clock is used.
    if (now + timedelta(minutes=6)).date() != now.date():
        now = now.replace(hour=12, minute=0, second=0, microsecond=0)
    spec = spec_for(now, case != "legacy")
    assert spec.valid()
    envelope = AdminEnvelope(uuid4(), spec.plan_hash(), "e" * 64, spec.deadline)
    ticket = AdminPrepTicket(
        envelope.approval,
        spec.occurrence,
        uuid4(),
        spec.target,
        spec.epoch,
        spec.group,
        spec.generation_account,
        "cf_flux_klein",
        spec.source,
        spec.image,
        spec.plan_hash(),
        envelope.configuration,
        spec.due.date(),
        spec.prepare_at,
        spec.due,
        spec.deadline,
        envelope.expires,
        now + timedelta(seconds=90),
    )
    assert ticket.valid() and ticket.matches_spec(spec)
    sent_ticket = replace(ticket, plan="f" * 64) if case == "wrong_ticket" else ticket
    calls, history, payloads, sink_events = [], [], [], []
    leaf_events, leaf_calls = [], []
    sink = Sink(sink_events)
    sink.allowed = True

    async def billing(account):
        assert account == ACCOUNT
        return SimpleNamespace(
            provider="cloudflare",
            account_id=account,
            dashboard_status="free",
            machine_status="unverified",
            dashboard_observed_at=datetime.now(UTC),
        )

    async def authority():
        return DirectFreeAuthority(
            ACCOUNT, now + timedelta(seconds=100), True, True, True, True
        )

    async def provider():
        settings = SimpleNamespace(
            CLOUDFLARE_API_TOKEN=TOKEN,
            CLOUDFLARE_ACCOUNT_ID=ACCOUNT,
            OPEN_ROUTER_API_KEY="",
            HUGGING_FACE_API_KEY="",
            POLLEN_API_KEY="",
        )
        return rt.ProviderRole(
            cli.RESOLVER, settings, DailyWorkersFreePolicy(ACCOUNT, billing), authority
        )

    async def forbidden_role(*args):
        pytest.fail("Preparation must not resolve photo, wall or reader roles")

    def physical(request):
        ordinal = len(calls)
        assert history[-1] == ("reserve", ordinal)
        assert request.url.host == "api.cloudflare.com"
        assert request.headers["authorization"] == "Bearer " + TOKEN
        calls.append(ordinal)
        return runtime_response(ordinal)

    def streaming_answer(request):
        response = physical(request)
        return response.status_code, response.content

    def transport():
        if case == "policy1":
            return Leaf(streaming_answer, leaf_events, leaf_calls)
        return httpx.MockTransport(physical)

    class Queue:
        def __init__(self, engine):
            assert engine is None

        async def prep_fence(self, claim, evidence):
            assert claim.owner == ticket.owner and evidence.account == ACCOUNT
            history.append(("fence", None))
            return True

        async def load_generation(self, claim, evidence, recipe, proof):
            assert claim.owner == ticket.owner and proof.account == ACCOUNT
            return []

        async def reserve_generation(self, claim, evidence, recipe, proof, ordinal):
            assert claim.owner == ticket.owner and ordinal == len(payloads)
            history.append(("reserve", ordinal))
            return True

        async def store_generation(self, claim, evidence, recipe, proof, ordinal, data):
            assert history[-1] == ("reserve", ordinal) and calls[-1] == ordinal
            assert type(data) is bytes and data  # noqa: E721
            payloads.append(data)
            history.append(("store", ordinal))

        async def finish_generation(self, claim, evidence, recipe, proof, completed):
            assert completed == payloads and len(completed) == 5
            assert len(set(completed[1:])) == 4
            history.append(("ready", None))
            return True

    runtime = rt.Runtime(
        spec,
        None,
        None,
        rt.RoleBindings(provider, forbidden_role, forbidden_role, forbidden_role),
        transport_factory=transport,
        clock=lambda: now,
        provider_trace_sink=sink,
    )

    # Only the protected descriptor/DB proof seams are synthetic. The actual
    # CLI parser, ticket socket decoder, admin binding, prepare_from_claim,
    # Runtime.once/_once, PreparationWorker and DailyGeneration all execute.
    async def preflight(
        *, enforce_window=True, admin_stage=None, ticket=None, admin_started=None
    ):
        assert runtime._admin_prep == envelope
        if admin_stage is not None:
            assert admin_stage == "prepare" and ticket == sent_ticket
        return now + timedelta(seconds=100)

    async def status():
        return SimpleNamespace(
            state="preparing", prepare_at=spec.prepare_at, deadline=spec.deadline
        )

    async def resolve(spec_arg, provisioning_fd, *, preflight=False):
        assert spec_arg == spec and not preflight and provisioning_fd == provision_fd
        return runtime

    monkeypatch.setattr(runtime, "_preflight", preflight)
    monkeypatch.setattr(runtime, "_status", status)
    monkeypatch.setattr(rt, "GenerationQueue", Queue)
    monkeypatch.setattr(cli, "resolve_runtime", resolve)
    if case == "zero_uuid":
        monkeypatch.setattr(cli, "uuid4", lambda: UUID(int=0))
    prohibit_network(monkeypatch)
    spec_fd, provision_fd, admin_fd = (
        os.open(os.devnull, os.O_RDONLY) for _ in range(3)
    )
    try:
        descriptors = {
            spec_fd: json.dumps(spec.protected_fields(), default=str).encode(),
            admin_fd: json.dumps(
                envelope.payload(), sort_keys=True, separators=(",", ":")
            ).encode(),
        }
        monkeypatch.setattr(
            cli, "read_protected_fd", lambda fd, maximum: descriptors[fd]
        )
        parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with parent, child:
            send_admin_prep_ticket(parent, sent_ticket)
            args = cli.parse(
                [
                    "prepare-run",
                    "--spec-fd",
                    str(spec_fd),
                    "--provision-fd",
                    str(provision_fd),
                    "--admin-fd",
                    str(admin_fd),
                    "--claim-fd",
                    str(child.fileno()),
                ]
            )
            result = asyncio.run(cli.execute(args))
    finally:
        for fd in (spec_fd, provision_fd, admin_fd):
            os.close(fd)

    if case in ("wrong_ticket", "zero_uuid"):
        assert result == (
            "prep_unresolved" if case == "wrong_ticket" else "not_admitted"
        )
        assert calls == history == payloads == sink.records == []
    else:
        assert result == "ready" and calls == list(range(5)), (
            result,
            calls,
            history,
            len(sink.records),
        )
        assert history == [("fence", None)] + [
            step for n in range(5) for step in (("reserve", n), ("store", n))
        ] + [("ready", None)]
        if case == "policy1":
            assert type(runtime._diagnostic_run) is UUID and runtime._diagnostic_run.int
            assert len(sink.records) == 5
            assert [rec["scope"]["ordinal"] for rec in sink.records] == list(range(5))
            assert len(leaf_calls) == 5
            assert leaf_events.count("body_complete") == 5
            assert leaf_events.count("response_close") == 5
            assert leaf_events.count("transport_close") == 5
            for rec in sink.records:
                checks = {
                    "invocation": rec["scope"]["invocation"]
                    == runtime._diagnostic_run.hex,
                    "occurrence": rec["scope"]["occurrence"] == spec.occurrence.hex,
                    "owner": rec["scope"]["claim_owner"] == ticket.owner.hex,
                    "terminal": rec["terminal"] == "accepted",
                    "wire_complete": rec["wire_evidence"] == "complete",
                }
                assert all(checks.values()), (rec["scope"]["ordinal"], checks)
        else:
            assert runtime._diagnostic_run is None and sink.records == []


def test_publication_branch_keeps_existing_invocation_binding(monkeypatch):
    spec = spec_for(datetime.now(UTC), True)
    runtime = rt.Runtime(spec, None, None, None)
    seen = []

    async def publish():
        assert type(runtime._diagnostic_run) is UUID and runtime._diagnostic_run.int
        seen.append(runtime._diagnostic_run)
        return "confirmed"

    monkeypatch.setattr(runtime, "publish_once", publish)
    monkeypatch.setattr(cli, "read_spec", lambda fd: spec)
    monkeypatch.setattr(cli, "resolve_runtime", AsyncMock(return_value=runtime))
    prohibit_network(monkeypatch)
    args = cli.parse(["run-once", "--spec-fd", "10", "--provision-fd", "11"])
    # At due is necessary for the execute run-once branch.
    monkeypatch.setattr(cli, "datetime", SimpleNamespace(now=lambda tz: spec.due))
    assert asyncio.run(cli.execute(args)) == "confirmed"
    assert len(seen) == 1
