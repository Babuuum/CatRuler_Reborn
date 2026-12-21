"""Offline invocation counts independent of PostgreSQL availability."""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from app.publication_queue.domain import Claim, Material, digest
from app.publication_queue.fixture_vk import OfflineFixture, Recipe, Temporary
from app.publication_queue.fixture_vk_queue import FixtureBridgeQueue
from app.publication_queue.fixture_vk_worker import FixtureVKBridge
from f6_tests.vk_fixture_cases import Observer, Wire


@pytest.mark.parametrize(
    ("mode", "uploads", "saves"),
    [
        ("once", [1, 2, 2, 3, 4], [1, 2, 3, 4]),
        ("refuse", [1, 1], []),
        ("lost_save", [1, 2, 3], [1, 2, 3]),
        ("timeout", [1], []),
        ("bad_receipt", [1], []),
        ("restart_bad", [], []),
        ("restart_good", [2, 3, 4], [1, 2, 3, 4]),
        ("foreign", [], []),
        ("query", [], []),
    ],
)
def test_transport_counts(mode, uploads, saves):
    material = Material((b"a", b"b", b"c", b"d"), "caption")
    claim = Claim("offline", datetime.now(UTC), uuid4(), 1, 42, material)
    q = FixtureBridgeQueue(
        SimpleNamespace(echo=False, sync_engine=SimpleNamespace(hide_parameters=True))
    )
    wire = Wire()
    wire.mode = mode
    if mode in ("foreign", "query"):
        url = (
            "https://upload.invalid.example/a"
            if mode == "foreign"
            else "https://upload.invalid/a?extra=1"
        )
        wire.temporary = AsyncMock(return_value=Temporary(1, 42, url))
    if mode == "timeout":

        async def timeout(_claim, i, _temp, _frame):
            wire.calls.append(("upload", i))
            raise TimeoutError

        wire.upload = timeout
    bridge = FixtureVKBridge(
        q, OfflineFixture(wire, Observer({}, [])), Recipe("fixture"), AsyncMock()
    )
    q.claim_upload = AsyncMock(return_value=claim)
    q.upload_uncertain = AsyncMock()
    q.seal_refs = AsyncMock(return_value=True)
    items = [
        SimpleNamespace(ordinal=i, phase="ready", attempts=0, source_hash=digest(frame))
        for i, frame in enumerate(material.frames, 1)
    ]

    if mode.startswith("restart_"):
        items[0].phase = "uploaded"
        items[0].upload_body = (
            digest(b"fixture-receipt:a")
            if mode == "restart_good"
            else "Bearer synthetic"
        )

    async def progress(_claim, _e, item=None, phase=None, **data):
        if item is None:
            return items
        item.phase = phase
        item.attempts += int(phase == "uploading")
        item.upload_body = data.get("body", getattr(item, "upload_body", None))
        item.photo = data.get("photo")
        return item

    q.progress = progress
    success = mode in ("once", "restart_good")
    assert asyncio.run(bridge.upload_once()) == (
        "attachments_ready" if success else "upload_unresolved"
    )
    assert [i for name, i in wire.calls if name == "upload"] == uploads
    assert [i for name, i in wire.calls if name == "save"] == saves
    assert q.seal_refs.await_count == int(success)
    if mode == "bad_receipt":
        assert all(getattr(item, "upload_body", None) is None for item in items)
    assert not wire.wall_calls


def test_queue_rejects_bad_receipts_before_transaction():
    class StringSubclass(str):
        pass

    q = FixtureBridgeQueue(
        SimpleNamespace(echo=False, sync_engine=SimpleNamespace(hide_parameters=True))
    )
    for bad in (
        None,
        123,
        b"a" * 64,
        StringSubclass("a" * 64),
        "a" * 63,
        "a" * 65,
        "A" * 64,
        "g" * 64,
        "a" * 64 + "\n",
        "Bearer synthetic",
        '{"response":"synthetic"}',
        "https://upload.invalid/example?signature=synthetic",
    ):
        with pytest.raises(ValueError, match="invalid fixture receipt"):
            asyncio.run(q.progress(None, None, phase="uploaded", body=bad))
    with pytest.raises(ValueError, match="unexpected fixture receipt"):
        asyncio.run(q.progress(None, None, phase="saving", body="synthetic"))
