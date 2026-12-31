"""T27/T31 exact trusted resolver activation, fixture FD/engine seams only."""

import json
import socket
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from app.publication_queue import deployment_resolver as resolver
from app.publication_queue.provider_wire_trace import Phase, ScopeStage
from app.publication_queue.runtime import Runtime, RuntimeSpec


@pytest.mark.parametrize(
    "new_policy,preflight", [(False, False), (False, True), (True, False), (True, True)]
)
@pytest.mark.asyncio
async def test_actual_resolver_provider_trace_gate(monkeypatch, new_policy, preflight):
    now = datetime.now(UTC)
    spec = RuntimeSpec(
        source="a" * 40,
        image="sha256:" + "b" * 64,
        host=socket.gethostname(),
        schema="publication_f6",
        database="vk_test",
        db_role="catruler_queue_worker",
        restore_floor=1,
        target="one",
        owner=uuid4(),
        channel=uuid4(),
        group=7,
        photo_account="42",
        generation_account="c" * 32,
        occurrence=uuid4(),
        due=now + timedelta(minutes=3),
        deadline=now + timedelta(minutes=5),
        epoch=1,
        photo_source="photo",
        wall_source="wall",
        reader_source="reader",
        entry_source=resolver.RESOLVER,
        enabled=True,
        identity_policy_version=1 if new_policy else None,
        identity_source_tree="d" * 40 if new_policy else None,
    )
    assert spec.valid()
    db = dict(
        host="127.0.0.1",
        port=5432,
        database=spec.database,
        role=spec.db_role,
        password_fd=4,
        marker="synthetic-test-marker",
    )
    provision = dict(
        plan_hash=spec.plan_hash(),
        source=spec.source,
        image=spec.image,
        host=spec.host,
        restore_generation=1,
        old_publisher_disabled=True,
        exclusive_authority=True,
        verified_at=now.isoformat(),
        valid_until=(now + timedelta(minutes=4)).isoformat(),
        queue_db=db,
        app_db=db | dict(role="app_reader", password_fd=None if preflight else 5),
        photo=dict(path="/synthetic-only", uid=1000, dev=1, ino=2, initial=True),
        provider=dict(
            account=spec.generation_account,
            token_fd=None if preflight else 6,
            direct_workers_ai=True,
            hard_free_cap=10000,
            plan_change_controlled=True,
            allow_unknown_headroom=True,
            known_exhausted=None,
            verified_at=None,
            valid_until=None,
            billing_mode=resolver.MODE,
            billing_fd=None if preflight else 7,
        ),
        community_key_fd=None if preflight else 8,
        reader=dict(group=7, anchor=71, source=spec.reader_source, token_fd=None),
    )
    if new_policy:
        provision["identity_source_tree"] = spec.identity_source_tree
    frames = []

    def supplied(fd, maximum):
        assert (fd, maximum) == (3, 16384)
        return json.dumps(provision).encode()

    class Engine:
        async def dispose(self):
            frames.append("dispose")

    made = []
    real_bill = resolver.SubscriptionEvidence

    def billing(*args, **kwargs):
        result = real_bill(*args, **kwargs)
        made.append(result)
        return result

    def sink(packet):
        pytest.fail("resolver gate must not emit anything")

    def forbidden(*args, **kwargs):
        pytest.fail("no network, credential read, or DB proof in activation fixture")

    monkeypatch.setattr(resolver, "read_protected_fd", supplied)
    monkeypatch.setattr(resolver, "_engine", lambda config: Engine())
    monkeypatch.setattr(resolver, "_secret", forbidden)
    monkeypatch.setattr(resolver, "SubscriptionEvidence", billing)
    monkeypatch.setattr(resolver, "journal_send", sink)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    runtime = await resolver.resolve_runtime(spec, 3, preflight=preflight)
    assert type(runtime) is Runtime
    enabled = new_policy and not preflight
    assert (runtime._provider_trace_sink is sink) is enabled
    assert (runtime.provider_wire_scope() is not None) is enabled
    default = Runtime(spec, None, None, None)
    assert default.provider_wire_scope() is None
    invocation = uuid4()
    runtime.bind_diagnostic_run(invocation)
    if enabled:
        scope = runtime.provider_wire_scope()
        assert (
            scope.occurrence,
            scope.due,
            scope.epoch,
            scope.plan_hash,
            scope.invocation,
            scope.scope_stage,
        ) == (
            spec.occurrence,
            spec.due,
            spec.epoch,
            spec.plan_hash(),
            invocation,
            ScopeStage.PRECLAIM,
        )
        assert scope.claim_owner is scope.ordinal is scope.rank is None
        assert len(made) == 1
        trace = made[0]._trace_factory()
        assert trace is not None and trace._phase is Phase.CF_BILLING_SUBSCRIPTIONS
        assert trace._scope == scope
    else:
        assert (
            not made if preflight else len(made) == 1 and made[0]._trace_factory is None
        )
    await runtime.aclose()
    assert frames == ["dispose"]
