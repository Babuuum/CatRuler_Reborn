"""Actual guarded Foundation and subscription delegate, with no external network."""

import json
from datetime import timedelta
from uuid import uuid4

import httpx
import pytest

from app.core.services.generation.cloudflare_observation import capture
from app.core.services.generation.observation import (
    Channel,
    Mode,
    Observer,
    PhysicalSource,
    Route,
    Scope,
    StorageScope,
)
from app.core.services.generation.quota_denial import (
    DefinitiveQuotaDeniedError,
    ProviderError,
)
from app.publication_queue.generation_adapter import Recipe
from app.publication_queue.runtime import _GatedTransport
from app.services.cloudflare_billing_evidence import SubscriptionEvidence
from f6_tests.test_cloudflare_billing_evidence import CANONICAL
from f6_tests.test_generation_adapter import ACCOUNT, NOW, factory, response


def observation(frame=None, *, capacity=256):
    ch = Channel(
        "a" * 40,
        installed_oci="sha256:" + "b" * 64,
        capacity=capacity,
        storage_scope=StorageScope(uuid4(), 1),
    )
    return Observer(
        ch,
        Scope(uuid4(), 1, frame=frame, rank=0 if frame is not None else None),
        Route.QUEUE,
        mode=Mode.RUNTIME_REAL,
    )


class Interrupted(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b'{"success":'
        raise httpx.ReadError("PRIVATE_TRACE_SENTINEL")


class UnknownDelegate(httpx.AsyncBaseTransport):
    def __init__(self, inner):
        self.inner = inner

    async def handle_async_request(self, request):
        return await self.inner.handle_async_request(request)

    async def aclose(self):
        await self.inner.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("ordinal", range(5))
@pytest.mark.parametrize("outcome", ["success", "interrupted", "invalid"])
async def test_exact_generation_physical_and_parse_parity(ordinal, outcome):
    async def one(enabled, capacity):
        observer = observation(ordinal - 1 if ordinal else None, capacity=capacity)
        calls = []

        async def physical(req):
            calls.append("physical")
            assert req.method == "POST"
            assert req.url.host == "api.cloudflare.com"
            if outcome == "interrupted":
                return httpx.Response(200, stream=Interrupted())
            if outcome == "invalid":
                return httpx.Response(200, json={"success": True, "result": None})
            return response(ordinal)

        async def guard():
            calls.append("lease")

        def factory_once():
            calls.append("factory")
            return httpx.MockTransport(physical)

        async def commit():
            calls.append("commit")
            return True

        g = factory(physical)
        g._transport_factory = lambda: _GatedTransport(
            guard,
            factory_once,
            _generation=enabled,
            _source=PhysicalSource.FIXTURE,
        )
        with capture(observer if enabled else None):
            try:
                value = await g.generate(Recipe.from_due(ACCOUNT, NOW), ordinal, commit)
            except Exception as exc:
                value = type(exc)
        raw, drops = observer.channel.drain()
        assert all("PRIVATE_TRACE_SENTINEL" not in row for row in raw)
        return value, calls, [json.loads(row) for row in raw], drops

    absent = await one(False, 8)
    normal = await one(True, 8)
    full = await one(True, 1)
    assert absent[:2] == normal[:2] == full[:2]
    assert normal[1] == ["commit", "lease", "factory", "physical"]
    assert absent[2] == []
    assert full[3] > 0
    scope = ordinal - 1 if ordinal else None
    assert {row["frame"] for row in normal[2]} == {scope}
    assert {row["mode"] for row in normal[2]} == {"synthetic_fixture"}
    assert {row["route"] for row in normal[2]} == {
        "cf_flux_klein" if ordinal else "cf_glm_flash"
    }
    assert {row["model"] for row in normal[2]} == {
        (
            "@cf/black-forest-labs/flux-2-klein-4b"
            if ordinal
            else "@cf/zai-org/glm-4.7-flash"
        )
    }

    signals = [r["signal"] for r in normal[2]]
    assert signals[:2] == ["handler_entered", "headers_received"]
    expected = {
        "success": ["body_complete", "parsed", "parsed"],
        "invalid": ["body_complete", "unknown"],
        "interrupted": [],
    }
    assert signals[2:] == expected[outcome]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["quota", "ambiguous", "denied", "factory", "untrusted"]
)
async def test_quota_authority_and_untrusted_delegate(case):
    observer = observation()
    calls = []

    async def physical(req):
        calls.append("physical")
        if case in {"quota", "ambiguous"}:
            return httpx.Response(
                429,
                json={
                    "success": False,
                    "result": None,
                    "errors": [{"code": 3036 if case == "quota" else 7}],
                },
            )
        return response(0)

    async def guard():
        calls.append("lease")
        if case == "denied":
            raise RuntimeError("sentinel")

    async def commit():
        return True

    def choose():
        calls.append("factory")
        if case == "factory":
            raise LookupError("sentinel")
        inner = httpx.MockTransport(physical)
        return UnknownDelegate(inner) if case == "untrusted" else inner

    g = factory(physical)
    g._transport_factory = lambda: _GatedTransport(
        guard, choose, _generation=True, _source=PhysicalSource.FIXTURE
    )
    with capture(observer):
        try:
            value = await g.generate(Recipe.from_due(ACCOUNT, NOW), 0, commit)
        except Exception as exc:
            value = type(exc)
    raw, _ = observer.channel.drain()
    events = [json.loads(line) for line in raw]
    assert calls.count("physical") == (0 if case in {"denied", "factory"} else 1)
    assert (value is DefinitiveQuotaDeniedError) is (case == "quota")
    assert any(e["signal"] == "definitive_reject" for e in events) is (case == "quota")
    if case in {"denied", "factory"}:
        assert [e["signal"] for e in events] == ["denied"]
    if case == "untrusted":
        assert [(e["signal"], e["mode"]) for e in events] == [("unknown", None)]
        assert value == "Кот и дебют.".encode()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["valid", "http_denied", "body_unknown", "expired_before_wire"]
)
async def test_one_subscription_physical_call_and_cache_no_wire(case):
    obs = observation()
    calls = []
    tick = [NOW]

    def read():
        calls.append("secret")
        return "PRIVATE_TRACE_SENTINEL"

    async def admit():
        calls.append("admit")
        return NOW if case == "expired_before_wire" else NOW + timedelta(hours=1)

    async def wire(req):
        calls.append("wire")
        assert req.method == "GET"
        assert req.url.path.endswith("/subscriptions")
        if case == "body_unknown":
            return httpx.Response(
                200, headers={"Content-Type": "application/json"}, stream=Interrupted()
            )
        return httpx.Response(401 if case == "http_denied" else 200, json=CANONICAL)

    evidence = SubscriptionEvidence(
        ACCOUNT,
        "a" * 64,
        admit,
        read,
        clock=lambda: tick[0],
        _observer=obs,
        _fixture_transport=httpx.MockTransport(wire),
    )
    first = await evidence.get()
    assert await evidence.get() is first
    tick[0] += timedelta(minutes=5)
    assert await evidence.get() is None
    raw, dropped = obs.channel.drain()
    assert not dropped and all("PRIVATE_TRACE_SENTINEL" not in row for row in raw)
    events = [json.loads(row) for row in raw]
    assert calls == (
        ["admit"] if case == "expired_before_wire" else ["admit", "secret", "wire"]
    )
    assert sum(e["signal"] == "handler_entered" for e in events) == (
        case != "expired_before_wire"
    )
    assert all(e["mode"] != "runtime_real" for e in events)
    assert {(e["route"], e["model"]) for e in events} == {
        ("cf_billing_subscriptions", None)
    }

    assert (first is not None) is (case == "valid")
    if case == "valid":
        assert [e["signal"] for e in events if e["stage"] == "billing_cache"] == [
            "proof_checked",
            "denied",
        ]


def test_supervisor_durable_marker_is_not_a_subscription_request(tmp_path, monkeypatch):
    from dataclasses import replace
    from datetime import UTC, datetime

    from offline_tests.additional_generation_routes.test_lifecycle_observation import (
        context,
        rows,
    )
    from tools import catruler_queue_supervisor as supervisor

    spec, _ = context()
    spec = replace(spec, due=datetime.now(UTC) + timedelta(minutes=1))
    _, trace = context(spec)
    state = tmp_path / "billing"
    state.mkdir(mode=0o700)
    # Native owner check requires production root; scope paths and actual
    # O_EXCL/write/fsync/read remain executed on the synthetic private directory.
    monkeypatch.setattr(supervisor, "_state_identity", lambda fd: None)
    monkeypatch.setattr(supervisor, "protected_path", lambda path: path)
    monkeypatch.setattr(supervisor, "BILLING_STATE", state)

    def holder(fd, limit):
        import os

        return os.read(fd, limit)

    monkeypatch.setattr(supervisor, "read_protected_fd", holder)
    monkeypatch.setattr(supervisor, "read_json", lambda *a: {"billing_evidence": {}})
    monkeypatch.setattr(supervisor, "_provision", lambda *a, **k: ({}, set()))
    children = []

    def child(*args, **kwargs):
        mode = args[-1]
        children.append(mode)
        return "preflight_ok" if mode == "prepare-preflight" else "ready"

    monkeypatch.setattr(supervisor, "_run_child", child)
    assert supervisor.run_tick(spec, _observation=trace) == "ready"
    assert supervisor.run_tick(spec, _observation=trace) == "billing_blocked"
    data, dropped = rows(trace)
    assert not dropped
    assert [row["signal"] for row in data if row["stage"] == "billing_marker"] == [
        "durable_commit_ack",
        "denied",
    ]
    assert not any(row["stage"] == "billing_subscription" for row in data)
    assert children == ["prepare-preflight", "run-once", "prepare-preflight"]
    assert len(tuple(state.iterdir())) == 1


@pytest.mark.asyncio
async def test_oversized_stream_never_confirms_full_body_or_parse(monkeypatch):
    from app.core.services.generation.provider_foundation import adapters

    monkeypatch.setattr(adapters, "MAX_RESPONSE_BYTES", 8)
    obs = observation()
    calls = []

    async def guard():
        return None

    async def admit():
        return True

    async def physical(request):
        calls.append(request.method)
        return httpx.Response(200, content=b'{"success":true}')

    g = factory(physical)
    g._transport_factory = lambda: _GatedTransport(
        guard,
        lambda: httpx.MockTransport(physical),
        _generation=True,
        _source=PhysicalSource.FIXTURE,
    )
    with capture(obs), pytest.raises(ProviderError):
        await g.generate(Recipe.from_due(ACCOUNT, NOW), 0, admit)
    assert calls == ["POST"]
    raw, _ = obs.channel.drain()
    events = [json.loads(row) for row in raw]
    assert [row["signal"] for row in events] == ["handler_entered", "headers_received"]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["admit", "credential", "wrong_fixture"])
async def test_billing_denial_before_any_transport(monkeypatch, case):
    obs = observation()
    calls = []

    async def admit():
        calls.append("admitted")
        if case == "admit":
            raise RuntimeError("PRIVATE_TRACE_SENTINEL")
        return NOW + timedelta(hours=1)

    def secret():
        calls.append("secret")
        if case == "credential":
            raise ValueError("PRIVATE_TRACE_SENTINEL")
        pytest.fail("unexpected secret")

    def denied(*a, **k):
        pytest.fail("neither real nor fake client may be called")

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", denied)
    evidence = SubscriptionEvidence(
        ACCOUNT,
        "a" * 64,
        admit,
        secret,
        clock=lambda: NOW,
        _observer=obs,
        _fixture_transport=(
            object() if case == "wrong_fixture" else httpx.MockTransport(denied)
        ),
    )
    assert await evidence.get() is await evidence.get() is None
    assert calls == (["admitted", "secret"] if case == "credential" else ["admitted"])
    raw, _ = obs.channel.drain()
    assert all("PRIVATE_TRACE_SENTINEL" not in row for row in raw)
    assert [
        (e["stage"], e["signal"], e["reason"], e["mode"]) for e in map(json.loads, raw)
    ] == [
        ("billing_subscription", "denied", "no_wire", None),
        ("billing_cache", "denied", "not_claimed", None),
    ]


@pytest.mark.asyncio
async def test_nested_unobserved_billing_cannot_borrow_generation_frame_and_late_task():
    import asyncio

    from app.core.services.generation.cloudflare_observation import current_capture

    obs = observation(0)
    calls = []
    release = asyncio.Event()
    spawned = []

    async def billing_wire(req):
        calls.append(req.method)
        assert current_capture() is None
        return httpx.Response(200, json=CANONICAL)

    async def admit_billing():
        assert current_capture() is None
        return NOW + timedelta(hours=1)

    bill = SubscriptionEvidence(
        ACCOUNT,
        "a" * 64,
        admit_billing,
        lambda: "PRIVATE_TRACE_SENTINEL",
        clock=lambda: NOW,
        _fixture_transport=httpx.MockTransport(billing_wire),
    )

    async def late():
        await release.wait()
        assert current_capture() is None

    async def guard():
        outer = current_capture()
        assert outer is not None
        assert await bill.get() is not None
        assert current_capture() is outer
        spawned.append(asyncio.create_task(late()))

    async def physical(request):
        calls.append(request.method)
        return response(1)

    async def admit():
        return True

    g = factory(physical)
    g._transport_factory = lambda: _GatedTransport(
        guard,
        lambda: httpx.MockTransport(physical),
        _generation=True,
        _source=PhysicalSource.FIXTURE,
    )
    with capture(obs):
        await g.generate(Recipe.from_due(ACCOUNT, NOW), 1, admit)
    release.set()
    await spawned[0]
    assert calls == ["GET", "POST"]
    raw, _ = obs.channel.drain()
    rows = [json.loads(row) for row in raw]
    assert {row["route"] for row in rows} == {"cf_flux_klein"}
    assert [
        (row["method"], row["frame"])
        for row in rows
        if row["signal"] == "handler_entered"
    ] == [("POST", 0)]
