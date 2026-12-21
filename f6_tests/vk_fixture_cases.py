"""Synthetic wire and independent read side; the fake endpoints keep their own ledger."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.domain import Receipt, Result, Slot, digest
from app.publication_queue.fixture_vk import (
    OfflineFixture,
    PhotoRef,
    Recipe,
    Saved,
    Temporary,
    TemporaryRefusedError,
    Uploaded,
    WallRead,
)
from app.publication_queue.fixture_vk_queue import FixtureBridgeQueue
from app.publication_queue.fixture_vk_worker import FixtureVKBridge


class Wire:
    def __init__(self):
        self.calls = []
        self.saved = {}
        self.wall_calls = []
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
        return Temporary(
            ordinal, claim.group_id, f"https://upload.invalid/{len(self.calls)}"
        )

    async def upload(self, claim, ordinal, temp, frame):
        assert temp.ordinal == ordinal
        self.calls.append(("upload", ordinal))
        if self.mode == "refuse" or (
            self.mode == "once"
            and self.calls.count(("upload", ordinal)) == 1
            and ordinal == 2
        ):
            raise TemporaryRefusedError
        group = claim.group_id + (self.mode == "unbound_upload")
        receipt = digest(b"fixture-receipt:" + frame)
        if self.mode == "bad_receipt":
            receipt = "https://upload.invalid/example?signature=synthetic"
        return Uploaded(ordinal, group, digest(frame), receipt)

    async def save(self, claim, ordinal, uploaded):
        self.calls.append(("save", ordinal))
        expected = digest(f"fixture-receipt:fixture frame {ordinal}".encode())
        if self.mode == "check_receipt" and uploaded.opaque != expected:
            raise ValueError("receipt mismatch")
        self.saved[ordinal] = uploaded.source_hash
        if self.mode == "lost_save" and ordinal == 3:
            raise TimeoutError("do not log fixture responses")
        photo = 7 if self.mode == "duplicate" else ordinal
        return Saved(ordinal, uploaded.source_hash, PhotoRef(-claim.group_id, photo))

    async def wall(self, claim, refs, caption):
        self.wall_calls.append((claim.target, claim.due))
        self.posts[(claim.group_id, 23)] = (refs, caption)
        if self.mode == "lost_wall":
            raise TimeoutError("do not log fixture responses")
        return Receipt(Result.ACCEPTED, 23, claim.group_id)


class Observer:
    def __init__(self, ledger, clock):
        self.reads = []
        self.ledger, self.clock = ledger, clock
        self.mode = ""

    async def read(self, group, post):
        self.reads.append((group, post))
        refs, caption = self.ledger[(group, post)]
        if self.mode == "changed":
            refs = tuple(reversed(refs))
        return WallRead(
            group + (self.mode == "group"),
            0 if self.mode == "zero" else post + (self.mode == "post"),
            self.clock[0],
            True,
            {
                "duplicate": refs[:3] + refs[:1],
                "short": refs[:3],
                "foreign": refs[:3] + (PhotoRef(-group, 999),),
            }.get(self.mode, refs),
            {"blank": " ", "caption": caption + " "}.get(self.mode, caption),
        )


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

    f, b, w, r = await make("stale-upload")
    assert await b.prep_once() == "ready"
    old = await q.claim_upload(f.e)
    first = (await q.progress(old, f.e))[0]
    clock[0] += timedelta(seconds=101)
    with pytest.raises(ValueError):
        await q.progress(old, f.e, first, "uploading", address=digest(b"old"))
    fresh = await q.claim_upload(f.e)
    pending = await q.progress(fresh, f.e, first, "uploading", address=digest(b"one"))
    retry = await q.progress(fresh, f.e, pending, "retry")
    with pytest.raises(ValueError):
        await q.progress(fresh, f.e, retry, "uploading", address=digest(b"one"))
    second = await q.progress(fresh, f.e, retry, "uploading", address=digest(b"two"))
    with pytest.raises(ValueError):
        await q.progress(fresh, f.e, pending, "uploaded", body=digest(b"late"))
    await q.upload_uncertain(old)
    assert (await q.progress(fresh, f.e))[0] == second
    assert len(w.calls) == 5 and not w.wall_calls

    f, b, w, r = await make("missing-after-seal")
    assert await b.prep_once() == "ready"
    assert await b.upload_once() == "attachments_ready"
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "DELETE FROM publication_f6.fixture_item WHERE target=:t AND ordinal=4"
            ),
            dict(t=f.target),
        )
    clock[0] = due
    assert await b.send_once() == "intent_unresolved"
    assert not w.wall_calls

    for stage in ("ready", "uploaded", "saved", "retry", "missing", "saving"):
        f, b, w, r = await make("resume-" + stage)
        w.mode = "once" if stage == "retry" else ""
        if stage == "uploaded":
            w.mode = "check_receipt"
        complete = q.complete_item
        progress = q.progress

        async def interrupt_complete(claim, e, ordinal, source):
            result = await complete(claim, e, ordinal, source)
            if ordinal == 2:
                raise asyncio.CancelledError
            return result

        async def interrupt_progress(*args, **kwargs):
            result = await progress(*args, **kwargs)
            # progress re-enters itself with conn inside the transaction.
            # Interrupt only after the outer call commits the checkpoint.
            if kwargs.get("conn") is not None:
                return result
            if getattr(result, "ordinal", None) == 2 and result.phase == (
                "saved" if stage == "missing" else stage
            ):
                raise asyncio.CancelledError
            return result

        if stage == "ready":
            with (
                patch.object(q, "complete_item", interrupt_complete),
                pytest.raises(asyncio.CancelledError),
            ):
                await b.prep_once()
        else:
            assert await b.prep_once() == "ready"
            with (
                patch.object(q, "progress", interrupt_progress),
                pytest.raises(asyncio.CancelledError),
            ):
                await b.upload_once()
        async with engine.connect() as conn:
            committed = await conn.scalar(
                text(
                    "SELECT phase FROM publication_f6.fixture_item "
                    "WHERE target=:target AND due=:due AND ordinal=2"
                ),
                dict(target=f.target, due=due),
            )
        if committed != ("saved" if stage == "missing" else stage):
            pytest.fail(f"stage={stage} checkpoint not committed", pytrace=False)
        clock[0] += timedelta(seconds=151)
        if stage == "missing":
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "DELETE FROM publication_f6.fixture_item WHERE target=:t AND ordinal=2"
                    ),
                    dict(t=f.target),
                )
        restart = FixtureVKBridge(
            FixtureBridgeQueue(engine, fixture_clock=lambda: clock[0]),
            OfflineFixture(w, r),
            b.recipe,
            f.evidence,
        )
        assert await restart.prep_once() == ("ready" if stage == "ready" else "idle")
        assert sum(c[0] == "caption" for c in w.calls) == 1
        assert [c[1] for c in w.calls if c[0] == "frame"] == [1, 2, 3, 4]
        before = w.calls.copy()
        blocked = stage in ("missing", "saving")
        expected = "upload_unresolved" if blocked else "attachments_ready"
        outcome = await restart.upload_once()
        if outcome != expected:
            safe = (
                outcome
                if outcome in ("idle", "attachments_ready", "upload_unresolved")
                else "unexpected"
            )
            pytest.fail(
                f"stage={stage} outcome={safe} expected={expected}", pytrace=False
            )
        if blocked:
            if w.calls != before or w.wall_calls:
                pytest.fail(f"stage={stage} unexpected transport", pytrace=False)
        else:
            assert [c[1] for c in w.calls if c[0] == "upload"] == (
                [1, 2, 2, 3, 4] if stage == "retry" else [1, 2, 3, 4]
            )
            assert [c[1] for c in w.calls if c[0] == "save"] == [1, 2, 3, 4]
            clock[0] = due
            assert await restart.send_once() == "confirmed"
            assert len(w.wall_calls) == 1

    f, b, w, r = await make("bad-receipt")
    w.mode = "bad_receipt"
    assert await b.prep_once() == "ready"
    assert await b.upload_once() == "upload_unresolved"
    assert await b.upload_once() == "idle"
    async with engine.connect() as conn:
        stored = await conn.scalar(
            text(
                "SELECT count(upload_body) FROM publication_f6.fixture_item "
                "WHERE target=:target AND due=:due"
            ),
            dict(target=f.target, due=due),
        )
    assert stored == 0
    clock[0] = due
    assert await b.send_once() == "idle"
    assert sum(c[0] == "upload" for c in w.calls) == 1
    assert not any(c[0] == "save" for c in w.calls)
    assert not w.wall_calls

    f, b, w, r = await make("retry-limit")
    w.mode = "refuse"
    assert await b.prep_once() == "ready"
    assert await b.upload_once() == "upload_unresolved"
    assert await b.upload_once() == "idle"
    assert w.calls.count(("upload", 1)) == w.calls.count(("temporary", 1)) == 2
    assert not w.saved and not w.wall_calls

    f, b, w, reader = await make("bridge-positive")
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
    for mode in (
        "group",
        "zero",
        "post",
        "duplicate",
        "short",
        "foreign",
        "blank",
        "caption",
    ):
        reader.mode = mode
        assert await b.verify_known(f.target, due) == "accepted_unverified"
        assert await f.state() == "accepted"
    reader.mode = ""
    assert await b.verify_known("bridge-positive", due) == "confirmed"
    assert reader.reads == [(f.e.group_id, 23)] * 10
    assert w.wall_calls == [(f.target, due)]
    events = await q.wall_events(f.target)
    assert [(e.phase, e.outcome) for e in events] == [
        ("intent", "reserved"),
        ("attempt", "fenced"),
        ("response", "accepted"),
        *[("verification", "mismatch")] * 9,
        ("verification", "confirmed"),
    ]
    assert await q.wall_events(f.target, after=events[2].seq) == events[3:]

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
    assert await q.complete_item(claim, f.e, 0, b"caption")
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
        before = list(w.calls)
        fresh_worker = FixtureVKBridge(
            FixtureBridgeQueue(engine, fixture_clock=lambda: clock[0]),
            OfflineFixture(w, Observer(w.posts, clock)),
            b.recipe,
            f.evidence,
        )
        assert await fresh_worker.upload_once() == "idle"
        assert w.calls == before
        if mode == "lost_save":
            assert [c for c in w.calls if c[0] == "save"] == [
                ("save", i) for i in range(1, 4)
            ]
        clock[0] = due
        assert await b.send_once() == "idle" and not w.wall_calls

    for mode in ("lost_wall", "late", "lost_fence", "revoked"):
        f, b, w, _ = await make(f"bridge-{mode}")
        assert await b.prep_once() == "ready"
        assert await b.upload_once() == "attachments_ready"
        clock[0] = due
        w.mode = mode
        if mode == "lost_wall":
            assert await b.send_once() == "unknown"
            assert await f.state() == "unknown"
            later = due + timedelta(hours=4)
            assert (
                await q.schedule(
                    (Slot(f.target, later, later - lead, later + window, due),)
                )
                == 1
            )
            restarted = create_async_engine(engine.url, hide_parameters=True)
            try:
                fresh = FixtureBridgeQueue(restarted, fixture_clock=lambda: clock[0])
                worker = FixtureVKBridge(
                    fresh,
                    OfflineFixture(w, Observer(w.posts, clock)),
                    b.recipe,
                    f.evidence,
                )
                assert await worker.send_once() == "idle"
                assert await worker.verify_known(f.target, due) == "no_known_receipt"
                clock[0] = later - lead
                assert await worker.prep_once() == "idle"
                assert await f.state(later) == "pending"
                assert sum(c[0] in ("caption", "frame") for c in w.calls) == 5
                assert w.wall_calls == [(f.target, due)]
                events = await fresh.wall_events(f.target)
                assert [e.outcome for e in events] == [
                    "reserved",
                    "fenced",
                    "unresolved",
                ]
            finally:
                await restarted.dispose()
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
            assert not w.wall_calls
        assert await b.send_once() == "idle"
        assert len(w.wall_calls) == int(mode == "lost_wall")
