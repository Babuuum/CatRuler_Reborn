"""Transport and proof oracles independent of PostgreSQL availability."""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from app.publication_queue.domain import Claim, WallEvent, digest
from app.publication_queue.fixture_vk import OfflineFixture, PhotoRef, Recipe
from app.publication_queue.fixture_vk_queue import FixtureBridgeQueue
from app.publication_queue.fixture_vk_worker import FixtureVKBridge
from f6_tests.vk_fixture_cases import Observer, Wire

DUE = datetime(2031, 1, 1, tzinfo=UTC)
CLAIM = Claim("fixture", DUE, UUID(int=1), 1, 42)
REFS = tuple(PhotoRef(-42, i) for i in range(1, 5))


def test_invocation_oracle_detects_overwrite():
    wire = Wire()
    for _ in range(2):
        asyncio.run(wire.wall(CLAIM, REFS, "fixture"))
    assert len(wire.posts) == 1
    assert wire.wall_calls == [("fixture", DUE)] * 2


def test_event_projection_preserves_position_and_refuses_arbitrary_kind():
    event = WallEvent.from_event("fixture", 91, DUE, DUE, "transport_started")
    assert (event.seq, event.phase, event.outcome) == (91, "attempt", "fenced")
    with pytest.raises(KeyError):
        WallEvent.from_event("fixture", 92, DUE, DUE, "untrusted")


@pytest.mark.parametrize(
    "mode",
    [
        "",
        "group",
        "zero",
        "post",
        "duplicate",
        "short",
        "foreign",
        "changed",
        "blank",
        "caption",
    ],
)
def test_independent_readback(mode):
    engine = SimpleNamespace(
        echo=False, sync_engine=SimpleNamespace(hide_parameters=True)
    )
    queue = FixtureBridgeQueue(engine)
    wire = Wire()
    reader = Observer({(42, 23): (REFS, "fixture")}, [DUE])
    reader.mode = mode
    bridge = FixtureVKBridge(
        queue, OfflineFixture(wire, reader), Recipe("fixture"), AsyncMock()
    )
    manifest = SimpleNamespace(
        bridge_refs=("-42_1", "-42_2", "-42_3", "-42_4"),
        caption="fixture",
        frame_hashes=("a", "b", "c", "d"),
    )
    queue.known_acceptance = AsyncMock(return_value=(CLAIM, 23))
    queue.bound_manifest = AsyncMock(return_value=manifest)
    queue.record_proof = AsyncMock(return_value=False)
    asyncio.run(bridge.verify_known("fixture", DUE))
    assert reader.reads == [(42, 23)] and not wire.wall_calls
    queue.record_proof.assert_awaited_once()
    proof = queue.record_proof.await_args.args[1]
    if mode:
        assert proof.frame_hashes == () and proof.caption_hash == ""
    else:
        assert proof.frame_hashes == manifest.frame_hashes
        assert proof.caption_hash == digest(b"fixture")
