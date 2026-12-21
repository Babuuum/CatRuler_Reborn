"""Synthetic wire and independent read side; the fake endpoints keep their own ledger."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

from sqlalchemy import text

from app.publication_queue.domain import Receipt, Result, digest
from app.publication_queue.fixture_vk import (
    OfflineFixture,
    PhotoRef,
    Recipe,
    Saved,
    Temporary,
    Uploaded,
    WallRead,
)
from app.publication_queue.fixture_vk_queue import FixtureBridgeQueue
from app.publication_queue.fixture_vk_worker import FixtureVKBridge


class Wire:
    def __init__(self):
        self.calls = []
        self.saved = {}
        self.posts = {}
        self.mode = ""

    async def text(self, claim, recipe):
        self.calls.append(("caption", recipe.prompt))
        return "" if self.mode == "bad_caption" else "fixture caption"

    async def frame(self, claim, ordinal, recipe):
        self.calls.append(("frame", ordinal, recipe.prompt))
        return f"fixture frame {ordinal}".encode()

    async def temporary(self, claim, ordinal):
        self.calls.append(("temporary", ordinal))
        return Temporary(ordinal, claim.group_id, "synthetic-address")

    async def upload(self, claim, ordinal, temp, frame):
        assert temp.ordinal == ordinal
        self.calls.append(("upload", ordinal))
        group = claim.group_id + (self.mode == "unbound_upload")
        return Uploaded(ordinal, group, digest(frame), "synthetic-upload-body")

    async def save(self, claim, ordinal, uploaded):
        self.calls.append(("save", ordinal))
        self.saved[ordinal] = uploaded.source_hash
        if self.mode == "lost_save" and ordinal == 3:
            raise TimeoutError("do not log fixture responses")
        photo = 7 if self.mode == "duplicate" else ordinal
        return Saved(ordinal, uploaded.source_hash, PhotoRef(-claim.group_id, photo))

    async def wall(self, claim, refs, caption):
        self.calls.append(("wall",))
        self.posts[(claim.group_id, 23)] = (refs, caption)
        if self.mode == "lost_wall":
            raise TimeoutError("do not log fixture responses")
        return Receipt(Result.ACCEPTED, 23, claim.group_id)


class Observer:
    def __init__(self, ledger, clock):
        self.ledger, self.clock = ledger, clock
        self.mode = ""

    async def read(self, group, post):
        refs, caption = self.ledger[(group, post)]
        if self.mode == "changed":
            refs = tuple(reversed(refs))
        return WallRead(group, post, self.clock[0], True, refs, caption)


async def bridge_cases(engine, clock, fixture_factory, due, lead, window):
    q = FixtureBridgeQueue(engine, fixture_clock=lambda: clock[0])

    async def make(name, cap=20):
        clock[0] = due - lead
        legacy = fixture_factory(q, engine, name, clock)
        await legacy.auth()
        await legacy.enqueue(due)
        async with engine.begin() as c:
            await c.execute(
                text(
                    "UPDATE publication_f6.target SET bridge_fixture=true WHERE name=:name"
                ),
                dict(name=name),
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.fixture_item_policy VALUES (:account,:cap)"
                ),
                dict(account=legacy.e.account, cap=cap),
            )
        w = Wire()
        r = Observer(w.posts, clock)
        b = FixtureVKBridge(
            q, OfflineFixture(w, r), Recipe("frozen local prompt"), legacy.evidence
        )
        return legacy, b, w, r

    _, b, w, reader = await make("bridge-positive")
    assert await b.prep_once() == "ready"
    assert w.calls == [("caption", "frozen local prompt")] + [
        ("frame", i, "frozen local prompt") for i in range(1, 5)
    ]
    assert await b.send_once() == "idle"
    assert sorted(await asyncio.gather(b.upload_once(), b.upload_once())) == [
        "attachments_ready",
        "idle",
    ]
    assert sum(c[0] == "save" for c in w.calls) == 4
    assert await b.upload_once() == "idle"
    assert await b.send_once() == "idle"
    clock[0] = due
    reader.mode = "changed"
    assert sorted(await asyncio.gather(b.send_once(), b.send_once())) == [
        "accepted_unverified",
        "idle",
    ]
    reader.mode = ""
    assert await b.verify_known("bridge-positive", due) == "confirmed"
    assert w.calls.count(("wall",)) == 1

    _, b, w, _ = await make("bridge-item-quota", cap=3)
    assert await b.prep_once() == "prep_unresolved"
    assert [c[0] for c in w.calls] == ["caption", "frame", "frame"]
    assert await b.prep_once() == "idle" and len(w.calls) == 3

    f, b, w, _ = await make("bridge-bad-caption")
    w.mode = "bad_caption"
    assert await b.prep_once() == "prep_unresolved"
    assert [c[0] for c in w.calls] == ["caption"]

    f, b, w, _ = await make("bridge-order")
    claim = await q.claim_prep(f.e, lease=timedelta(seconds=150))
    assert claim is not None and await q.prep_fence(claim, f.e)
    assert not await q.reserve_item(claim, f.e, 4)
    assert sorted(
        await asyncio.gather(
            q.reserve_item(claim, f.e, 0), q.reserve_item(claim, f.e, 0)
        )
    ) == [False, True]
    assert not await FixtureBridgeQueue(
        engine, fixture_clock=lambda: clock[0]
    ).reserve_item(claim, f.e, 1)
    assert await q.complete_item(claim, f.e, 0)
    assert await q.reserve_item(claim, f.e, 1)
    assert not w.calls

    for mode in ("lost_save", "duplicate", "unbound_upload"):
        f, b, w, _ = await make(f"bridge-{mode}")
        assert await b.prep_once() == "ready"
        w.mode = mode
        assert await b.upload_once() == "upload_unresolved"
        assert await f.state() == "upload_unknown"
        if mode == "unbound_upload":
            assert not w.saved
        assert await b.upload_once() == "idle"
        clock[0] = due
        assert await b.send_once() == "idle" and not w.posts

    for mode in ("lost_wall", "late", "lost_fence", "revoked"):
        f, b, w, _ = await make(f"bridge-{mode}")
        assert await b.prep_once() == "ready"
        assert await b.upload_once() == "attachments_ready"
        clock[0] = due
        w.mode = mode
        if mode == "lost_wall":
            assert await b.send_once() == "unknown"
            assert len(w.posts) == 1
        else:
            fence = q.send_fence

            async def altered(*args, actual=fence, case=mode, fixture=f):
                outcome = await actual(*args)
                assert outcome
                if case == "late":
                    clock[0] = due + window
                elif case == "lost_fence":
                    raise TimeoutError("durable ACK unknown")
                else:
                    fixture.e = replace(fixture.e, epoch=2)
                return outcome

            with patch.object(q, "send_fence", altered):
                assert await b.send_once() == "intent_unresolved"
            assert not w.posts
        assert await b.send_once() == "idle"
