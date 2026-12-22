"""A/B queue/decoder/provenance controls; no database or network."""

import json
from uuid import uuid4

import httpx
import pytest

from app.core.services.generation.observation import (
    Channel,
    Mode,
    Observer,
    PhysicalSource,
    Route,
    Scope,
    Signal,
    Stage,
    StorageScope,
    physical_mode,
)
from app.publication_queue.observation_lane import Binding, Lane, _decode

_RELEASE = "a" * 40


def event_channel(binding, n=1):
    channel = Channel(
        binding.release,
        installed_oci=binding.oci,
        capacity=max(n, 1),
        storage_scope=StorageScope(binding.scope, binding.epoch),
    )
    obs = Observer(channel, Scope(uuid4(), binding.epoch), Route.QUEUE)
    for _ in range(n):
        obs.emit(Stage.ADMISSION, Signal.STARTED)
    return channel


def test_closed_decoder_rejects_rebinding_and_arbitrary_values():
    binding = Binding(uuid4(), 3, _RELEASE)
    channel = event_channel(binding)
    source = channel.storage_scope
    (raw,), drops = channel.drain()
    assert not drops and _decode(raw, source, binding).seq == 1
    control = json.loads(raw)
    for patch in (
        {"source": "synthetic-private"},
        {"operation": "not-an-id"},
        {"http_status": True},
        {"utc_epoch_ms": 10**12 * 10**5},
        {"seq": False},
        {"frame": 1},
        {"epoch": 4},
        {"release_sha": "a" * 39 + "b"},
        {"mode": "runtime_real"},
    ):
        candidate = json.dumps(control | patch)
        assert _decode(candidate, source, binding) is None
    assert _decode(raw[:-1] + ',"epoch":3}', source, binding) is None
    assert _decode("[" * 1500 + "]" * 1500, source, binding) is None
    assert _decode(object(), source, binding) is None


@pytest.mark.asyncio
async def test_missing_lane_stays_bounded_without_false_dispatch_proof():
    binding = Binding(uuid4(), 3, _RELEASE)
    ticks = [1.0]
    lane = Lane(None, binding, capacity=2, batch=2, clock=lambda: ticks[0])
    assert lane.capture(event_channel(binding, n=4)) == 2
    assert lane.pending_summary() == (2, 0, 2)
    assert await lane.flush_once() == "sink_unavailable"
    assert lane.pending_summary() == (0, 0, 4)
    assert await lane.flush_once() == "idle"
    ticks[0] += 1
    assert await lane.flush_once() == "sink_unavailable"
    assert lane.pending_summary() == (0, 0, 4)


@pytest.mark.asyncio
async def test_explicit_transport_provenance_never_inferred_from_wrapper():
    fake = httpx.MockTransport(lambda _: pytest.fail("no wire call"))
    direct = httpx.AsyncHTTPTransport(trust_env=False)
    try:
        # Even a fake wrapper might delegate to real HTTP. It only receives
        # fixture authority from an explicit trusted fixture composition.
        assert physical_mode(None, fake) is None
        assert physical_mode(PhysicalSource.FIXTURE, fake) is Mode.SYNTHETIC_FIXTURE
        assert (
            physical_mode(
                PhysicalSource.VERIFIED_DIRECT_TLS, fake, release_verified=True
            )
            is None
        )
        assert physical_mode(PhysicalSource.VERIFIED_DIRECT_TLS, direct) is None
        assert (
            physical_mode(
                PhysicalSource.VERIFIED_DIRECT_TLS, direct, release_verified=True
            )
            is Mode.RUNTIME_REAL
        )
        assert physical_mode(PhysicalSource.FIXTURE, direct) is None
    finally:
        await direct.aclose()


@pytest.mark.asyncio
async def test_cross_scope_or_fingerprint_never_drains_or_relabels_channel():
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.publication_queue.observation_lane import Store

    original = Binding(uuid4(), 3, _RELEASE)
    wrong = (
        Binding(uuid4(), 3, _RELEASE),  # same release and epoch, different target
        Binding(original.scope, 4, _RELEASE),
        Binding(original.scope, 3, "b" * 40),
        Binding(original.scope, 3, _RELEASE, "sha256:" + "b" * 64),
    )
    for dst in wrong:
        channel = event_channel(original)
        source = channel.storage_scope
        target_lane = Lane(None, dst)
        assert target_lane.capture(channel) == 0
        assert target_lane.pending_summary() == (0, 0, 0)
        assert await target_lane.flush_once() == "idle"
        (raw,), drops = channel.drain()
        assert drops == 0 and _decode(raw, source, dst) is None
        entry = _decode(raw, source, original)
        assert entry.params()["scope"] == original.scope
        assert entry.params()["release"] == original.release
        engine = create_async_engine(
            "postgresql+asyncpg://unused@127.0.0.1:1/unused", hide_parameters=True
        )
        target_store = Store(engine, dst)

        class NeverSQL:
            def begin(self):
                pytest.fail("mismatched source attempted a SQL connection")

        try:
            target_store._engine = NeverSQL()
            assert await target_store._append((entry,)) == ("denied",)
        finally:
            await engine.dispose()
    unbound = Channel(_RELEASE)
    Observer(unbound, Scope(uuid4(), 3), Route.QUEUE).emit(
        Stage.ADMISSION, Signal.STARTED
    )
    assert Lane(None, original).capture(unbound) == 0 and len(unbound.drain()[0]) == 1


def test_vk_exclusive_label_codec_and_ingress_agree():
    from app.core.services.generation.observation import VK_ONLY_STAGES, Model

    binding = Binding(uuid4(), 1, _RELEASE)
    source = StorageScope(binding.scope, binding.epoch)
    kinds = (
        (Route.QUEUE, None, Stage.OPERATION),
        (Route.CF_CAPTION, Model.CF_GLM, Stage.CF_CAPTION),
        (Route.CF_IMAGE, Model.CF_KLEIN, Stage.CF_IMAGE),
        (Route.CF_BILLING, None, Stage.BILLING_MARKER),
        (Route.MODELSCOPE_RANKED, Model.QWEN, Stage.OPERATION),
        (Route.MODELSCOPE_LEGACY, Model.QWEN, Stage.OPERATION),
        (Route.GIGACHAT_PERS, Model.GIGA_LITE, Stage.OPERATION),
    )
    for route, model, prior in kinds:
        channel = Channel(binding.release, storage_scope=source)
        obs = Observer(channel, Scope(uuid4(), binding.epoch), route, model)
        obs.emit(prior, Signal.STARTED)
        (old,), dropped = channel.drain()
        assert _decode(old, source, binding) is not None and not dropped
        for prohibited in VK_ONLY_STAGES:
            obs.emit(prohibited, Signal.STARTED)
            assert channel.drain() == ((), 0)
            twisted = json.loads(old) | {"stage": prohibited.value}
            assert _decode(json.dumps(twisted), source, binding) is None
    for permitted in (*VK_ONLY_STAGES, Stage.CLAIM, Stage.HANDOFF):
        channel = Channel(binding.release, storage_scope=source)
        good = Observer(channel, Scope(uuid4(), binding.epoch), Route.VK_QUEUE)
        good.emit(permitted, Signal.STARTED)
        (raw,), dropped = channel.drain()
        assert _decode(raw, source, binding) is not None and not dropped
        bad = Observer(channel, good.scope, Route.VK_QUEUE, Model.GIGA_LITE)
        bad.emit(permitted, Signal.STARTED)
        assert channel.drain() == ((), 0)
        twisted = json.loads(raw) | {"model": Model.GIGA_LITE.value}
        assert _decode(json.dumps(twisted), source, binding) is None
