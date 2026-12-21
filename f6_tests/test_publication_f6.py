"""Fresh dedicated PG16 only. The driver receives no application connection settings."""

import asyncio
import os
import socket
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from itertools import count
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import URL, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.domain import (
    FRAME_LIMIT,
    Evidence,
    Material,
    Proof,
    Receipt,
    Result,
    Slot,
    digest,
    recurring,
)
from app.publication_queue.repository import Queue
from app.publication_queue.worker import Worker

T = datetime(2031, 1, 3, 10, tzinfo=UTC)
LEAD = timedelta(minutes=10)
W = timedelta(minutes=5)
EPS = timedelta(microseconds=1)
PACK = Material((b"frame 1", b"frame 2", b"frame 3", b"frame 4"), "FIXTURE_CAPTION")


def test_fr6_recurrence_and_manifest():
    zone = ZoneInfo("Europe/Moscow")
    slots = recurring(
        "one", T.date(), 2, (time(12), time(16), time(20)), zone, lead=LEAD, window=W
    )
    assert len(slots) == 6 and slots[0].due.hour == 9
    assert len({s.due for s in slots}) == 6
    assert slots[1].predecessor == slots[0].due
    assert slots[0].due - slots[0].prepare_at == LEAD
    with pytest.raises(ValueError):
        Slot("one", T.replace(tzinfo=None), T, T + W).params()
    with pytest.raises(ValueError):
        recurring(
            "one",
            datetime(2031, 11, 2).date(),
            1,
            (time(1, 30),),
            ZoneInfo("America/New_York"),
            lead=LEAD,
            window=W,
        )
    for frames, caption in (
        ((b"x",) * 4, "x"),
        (PACK.frames[:3], "x"),
        ((b"x" * (FRAME_LIMIT + 1), *PACK.frames[1:]), "x"),
        (PACK.frames, "   "),
        (PACK.frames, "x" * 4097),
    ):
        with pytest.raises(ValueError):
            Material(frames, caption).hashes()


GROUP_IDS = count(1000)


class Fixture:
    def __init__(self, q, engine, target, clock):
        self.q, self.engine, self.target, self.clock = q, engine, target, clock
        self.invocations = 0
        self.ledger = []
        self.preps = 0
        self.e = Evidence(
            target,
            1,
            f"{target}-fake-account",
            "fake-free",
            T + timedelta(days=2),
            True,
            True,
            next(GROUP_IDS),
        )
        self.mode = "ok"
        self.pack = PACK
        self.before_publish = None

    async def auth(self):
        async with self.engine.begin() as c:
            await c.execute(
                text(
                    """
                INSERT INTO publication_f6.free_policy(account,daily_prep_limit)
                VALUES (:account,150) ON CONFLICT DO NOTHING
            """
                ),
                dict(account=self.e.account),
            )
            await c.execute(
                text(
                    """
                INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,
                                                  free_account,free_model,wall_group_id)
                VALUES (:name,1,true,true,true,:account,:model,:group)
            """
                ),
                dict(
                    name=self.target,
                    account=self.e.account,
                    model=self.e.model,
                    group=self.e.group_id,
                ),
            )

    async def evidence(self):
        return self.e

    async def prepare(self, _claim):
        self.preps += 1
        if self.mode == "prep_lost":
            raise TimeoutError("fixture generator outcome unknown")
        return self.pack

    async def publish(self, claim):
        self.invocations += 1
        if self.before_publish is not None:
            await self.before_publish()
        post = len(self.ledger) + 1
        if self.mode == "reject":
            return Receipt(Result.REJECTED)
        self.ledger.append((claim, post))
        if self.mode == "lost_ack":
            raise TimeoutError("fixture secret must not escape")
        return Receipt(Result.ACCEPTED, post, claim.group_id)

    async def readback(self, claim, post):
        source, _ = next(x for x in self.ledger if x[1] == post)
        assert source.material is not None
        return Proof(
            claim.target,
            claim.due,
            claim.owner,
            post,
            source.group_id,
            self.clock[0],
            self.mode != "hidden",
            digest(source.material.caption.encode()),
            tuple(map(digest, source.material.frames)),
        )

    async def enqueue(self, *dues):
        slots = tuple(Slot(self.target, d, d - LEAD, d + W) for d in dues)
        return await self.q.schedule(slots)

    async def state(self, due=T):
        async with self.engine.connect() as c:
            return (
                await c.execute(
                    text(
                        """
                SELECT state FROM publication_f6.appointment WHERE target=:t AND due=:d
            """
                    ),
                    dict(t=self.target, d=due),
                )
            ).scalar_one()

    async def mark(self, **flags):
        allowed = {"legacy_stopped", "restore_verified", "armed"}
        assert flags and flags.keys() <= allowed
        async with self.engine.begin() as c:
            status = ",".join(k + "=:" + k for k in flags)
            await c.execute(
                text(f"UPDATE publication_f6.target SET {status} WHERE name=:t"),
                flags | {"t": self.target},
            )


def test_fr6_postgres_contract(monkeypatch):
    if "FR6_TEST_PORT" not in os.environ or "FR6_TEST_PASSWORD" not in os.environ:
        pytest.skip("named disposable PostgreSQL16 fixture not supplied")
    original_connect, original_connect_ex = (
        socket.socket.connect,
        socket.socket.connect_ex,
    )
    endpoint = ("127.0.0.1", int(os.environ["FR6_TEST_PORT"]))

    def allow_only_local(original):
        def connect(sock, address):
            if sock.family != socket.AF_INET or address != endpoint:
                raise AssertionError(
                    "only the disposable fixture endpoint is permitted"
                )
            return original(sock, address)

        return connect

    monkeypatch.setattr(socket.socket, "connect", allow_only_local(original_connect))
    monkeypatch.setattr(
        socket.socket, "connect_ex", allow_only_local(original_connect_ex)
    )
    asyncio.run(pg_contract())


async def pg_contract():
    path = Path(__file__).parents[1] / "app/publication_queue/schema.sql"
    url = URL.create(
        "postgresql+asyncpg",
        "fr6_fixture",
        os.environ["FR6_TEST_PASSWORD"],
        "127.0.0.1",
        int(os.environ["FR6_TEST_PORT"]),
        "fr6_fixture",
    )
    engine = create_async_engine(url, hide_parameters=True, pool_size=8)
    try:
        async with engine.begin() as c:
            check = (
                await c.execute(
                    text(
                        """
                SELECT current_database(),current_user,current_setting('server_version_num')::int,
                       shobj_description(oid,'pg_database')
                FROM pg_database WHERE datname=current_database()
            """
                    )
                )
            ).one()
            assert check[0:2] == ("fr6_fixture", "fr6_fixture")
            assert 160000 <= check[2] < 170000 and check[3] == "disposable fr6 fixture"
            raw = await c.get_raw_connection()
            await raw.driver_connection.execute(path.read_text())
        clock = [T - LEAD - EPS]
        q = Queue(engine, fixture_clock=lambda: clock[0])

        async def make(name, *dues):
            f = Fixture(q, engine, name, clock)
            await f.auth()
            assert await f.enqueue(*dues) == len(dues)
            return f, Worker(q, f)

        # Real PG race, no early dispatch, fresh NOWAIT from another session while provider runs.
        f, w = await make("timing", T)
        assert await f.enqueue(T.astimezone(ZoneInfo("Europe/Moscow"))) == 0
        assert await w.prep_once() == "idle"
        clock[0] = T - LEAD
        assert Counter(await asyncio.gather(*[w.prep_once() for _ in range(5)])) == {
            "ready": 1,
            "idle": 4,
        }
        assert f.preps == 1
        clock[0] = T - EPS
        assert await w.send_once() == "idle"

        async def check_unlocked():
            async with engine.begin() as con:
                row = await con.execute(
                    text(
                        """
                    SELECT 1 FROM publication_f6.appointment WHERE target='timing' FOR UPDATE NOWAIT
                """
                    )
                )
                assert row.scalar_one() == 1

        f.before_publish = check_unlocked
        clock[0] = T
        assert Counter(await asyncio.gather(*[w.send_once() for _ in range(5)])) == {
            "confirmed": 1,
            "idle": 4,
        }
        assert f.invocations == len(f.ledger) == 1 and await f.state() == "confirmed"

        # No cross-target evidence, unknown billing, expired grants, stale restore/legacy writer.
        clock[0] = T - LEAD
        f, w = await make("gates", T)
        original = f.e
        for changes in (
            dict(free=False),
            dict(free=None),
            dict(model="wrong"),
            dict(account="wrong"),
            dict(epoch=2),
            dict(expires=clock[0]),
            dict(scoped=False),
        ):
            f.e = replace(original, **changes)
            assert await w.prep_once() == "idle"
        f.e = original
        for flag in ("legacy_stopped", "restore_verified", "armed"):
            await f.mark(**{flag: False})
            assert await w.prep_once() == "idle"
            await f.mark(**{flag: True})
        assert f.preps == 0
        claim = await q.claim_prep(f.e, lease=timedelta(seconds=150))
        assert claim is not None
        assert Counter(
            await asyncio.gather(*[q.prep_fence(claim, f.e) for _ in range(4)])
        ) == {True: 1, False: 3}
        assert await q.finish_prep(claim, f.e, PACK)

        # A detached restart using a fresh engine/worker cannot re-enter an ambiguous intent.
        clock[0] = T - LEAD
        f, w = await make("ambiguous", T, T + timedelta(hours=4))
        assert await w.prep_once() == "ready"
        clock[0] = T
        f.mode = "lost_ack"
        assert await w.send_once() == "unknown"
        restarted = create_async_engine(url, hide_parameters=True)
        try:
            q2 = Queue(restarted, fixture_clock=lambda: clock[0])
            assert await Worker(q2, f).send_once() == "idle"
            assert await Worker(q2, f).verify_known(f.target, T) == "no_known_receipt"
            clock[0] = T + timedelta(hours=4) - LEAD
            assert await Worker(q2, f).prep_once() == "idle"
            assert f.invocations == len(f.ledger) == 1 and f.preps == 1
        finally:
            await restarted.dispose()

        # Crash after committing the once-only transport fence, before the call/receipt.
        clock[0] = T - LEAD
        f, w = await make("crash", T)
        assert await w.prep_once() == "ready"
        clock[0] = T
        intent = await q.claim_send(f.e)
        assert intent is not None
        assert Counter(
            await asyncio.gather(*[q.send_fence(intent, f.e) for _ in range(5)])
        ) == {True: 1, False: 4}
        assert await w.send_once() == "idle"
        assert f.invocations == 0
        clock[0] = T + W
        assert await q.sweep() >= 1
        assert await f.state() == "unknown"

        # Receipt alone cannot confirm; read-only recovery uses same exact ID and bytes.
        clock[0] = T - LEAD
        f, w = await make("proof", T)
        assert await w.prep_once() == "ready"
        clock[0] = T
        f.mode = "hidden"
        assert await w.send_once() == "accepted_unverified"
        assert await f.state() == "accepted"
        claim, post = await q.known_acceptance(f.target, T)
        proof = await f.readback(claim, post)
        for changes in (
            dict(target="other"),
            dict(post_id=post + 1),
            dict(group_id=proof.group_id + 1),
            dict(observed_at=T - EPS),
            dict(observed_at=T + EPS),
            dict(caption_hash="bad"),
            dict(frame_hashes=("same",) * 4),
            dict(due=T + EPS),
        ):
            assert not await q.record_proof(
                claim, replace(proof, visible=True, **changes)
            )
        f.mode = "ok"
        assert await w.verify_known(f.target, T) == "confirmed"
        assert f.invocations == len(f.ledger) == 1
        events = repr(await q.inspect(f.target))
        assert all(
            w not in events
            for w in ("FIXTURE_CAPTION", "fake-account", "fake-free", "frame 1")
        )

        # Incomplete manifest first, then deadline: no partial publication or retry after W.
        clock[0] = T - LEAD
        f, w = await make("partial", T)
        f.pack = Material(PACK.frames[:3], PACK.caption)
        assert await w.prep_once() == "prep_unresolved"
        clock[0] = T + W - EPS
        assert await w.send_once() == "idle"
        clock[0] = T + W
        assert await w.prep_once() == "idle" and await w.send_once() == "idle"
        assert await q.sweep(limit=1) == 1 and await f.state() == "prep_unknown"
        assert f.invocations == 0

        # Quota enforced transactionally; all prep failures charged as reserved fake budget.
        clock[0] = T - LEAD
        f, w = await make("capped", T)
        async with engine.begin() as c:
            await c.execute(
                text(
                    "UPDATE publication_f6.free_policy SET daily_prep_limit=1 WHERE account='capped-fake-account'"
                )
            )
        f.pack = Material(PACK.frames[:3], PACK.caption)
        assert await w.prep_once() == "prep_unresolved"
        clock[0] += timedelta(seconds=151)
        assert await w.prep_once() == "idle" and f.preps == 1

        # Concurrent target+model competition cannot multiply one account's allowance.
        clock[0] = T - LEAD
        contestants = []
        for name, account, model in (
            ("shared-a", "shared", "model-a"),
            ("shared-b", "shared", "model-b"),
            ("isolated-account", "isolated", "model-a"),
        ):
            item = Fixture(q, engine, name, clock)
            item.e = replace(item.e, account=account, model=model)
            await item.auth()
            await item.enqueue(T)
            contestants.append((item, Worker(q, item)))
        async with engine.begin() as c:
            await c.execute(
                text(
                    "UPDATE publication_f6.free_policy SET daily_prep_limit=1 WHERE account IN ('shared','isolated')"
                )
            )
        assert Counter(
            await asyncio.gather(*(w.prep_once() for _, w in contestants))
        ) == {"ready": 2, "idle": 1}
        assert sum(item.preps for item, _ in contestants[:2]) == 1
        assert contestants[2][0].preps == 1
        assert (
            await asyncio.gather(*(w.prep_once() for _, w in contestants))
            == ["idle"] * 3
        )

        clock[0] = T - LEAD
        f, w = await make("prep-lost", T)
        f.mode = "prep_lost"
        assert await w.prep_once() == "prep_unresolved"
        clock[0] += timedelta(seconds=151)
        assert await w.prep_once() == "idle"
        await q.sweep()
        assert await f.state() == "prep_unknown"
        assert await w.prep_once() == "idle" and f.preps == 1 and f.invocations == 0
        async with engine.connect() as c:
            assert (
                await c.execute(
                    text(
                        "SELECT used FROM publication_f6.prep_budget WHERE account=:a AND utc_day=:d"
                    ),
                    dict(a=f.e.account, d=T.date()),
                )
            ).scalar_one() == 1

        clock[0] = T - LEAD
        f, w = await make("stale-commit", T)
        assert await w.prep_once() == "ready"
        with pytest.raises(DBAPIError):
            async with engine.begin() as c:
                await c.execute(
                    text(
                        "UPDATE publication_f6.appointment SET caption='tampered' WHERE target='stale-commit'"
                    )
                )
        clock[0] = T
        real_fence = q.send_fence

        async def late_fence(*args):
            permitted = await real_fence(*args)
            clock[0] = T + W
            return permitted

        with patch.object(q, "send_fence", late_fence):
            assert await w.send_once() == "intent_unresolved"
        assert f.invocations == 0 and await w.send_once() == "idle"

        # Advance >100 fixtures in explicitly bounded cycles, distinct wall/receipt pairs.
        observed = set()
        for idx in range(3):
            slot_due = T + timedelta(hours=5 + idx)
            clock[0] = slot_due - LEAD
            batch = [
                await make(f"progress-{idx}-{item}", slot_due) for item in range(40)
            ]
            for _, worker in batch:
                assert await worker.prep_once() == "ready"
            clock[0] = slot_due
            for fake, worker in batch:
                assert await worker.send_once() == "confirmed"
                assert fake.invocations == 1
                observed.add((fake.e.group_id, fake.ledger[0][1]))
        assert len(observed) == 120
        async with engine.connect() as c:
            assert (
                await c.execute(
                    text(
                        "SELECT count(*) FROM publication_f6.appointment WHERE target LIKE 'progress-%' AND state='confirmed'"
                    )
                )
            ).scalar_one() == 120

        # Actual independent PostgreSQL observer: can inspect safe views but
        # can neither read protected columns nor change the queue.
        async with engine.begin() as c:
            await c.execute(text("CREATE ROLE fr6_observer NOLOGIN"))
            await c.execute(
                text("GRANT USAGE ON SCHEMA publication_f6 TO fr6_observer")
            )
            await c.execute(
                text(
                    """
                GRANT SELECT ON publication_f6.operator_slots,publication_f6.operator_events
                TO fr6_observer
            """
                )
            )
        async with engine.begin() as c:
            await c.execute(text("SET LOCAL ROLE fr6_observer"))
            row = (
                await c.execute(
                    text(
                        """
                SELECT state,has_receipt FROM publication_f6.operator_slots WHERE target='proof'
            """
                    )
                )
            ).one()
            assert tuple(row) == ("confirmed", True)
            kinds = (
                (
                    await c.execute(
                        text(
                            """
                SELECT kind FROM publication_f6.operator_events WHERE target='proof' ORDER BY seq
            """
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert kinds[-3:] == ["proof_mismatch", "proof_mismatch", "confirmed"]
        for stmt in (
            "SELECT caption FROM publication_f6.appointment",
            "SELECT free_account FROM publication_f6.target",
            "UPDATE publication_f6.appointment SET state='missed'",
            "DELETE FROM publication_f6.operator_events",
        ):
            with pytest.raises(DBAPIError) as err:
                async with engine.begin() as c:
                    await c.execute(text("SET LOCAL ROLE fr6_observer"))
                    await c.execute(text(stmt))
            assert getattr(err.value.orig, "sqlstate", None) == "42501"

        # >100 persisted potential occurrences across test targets; a held oldest row
        # on one target must not hold PREP or SEND of a separately admitted target.
        clock[0] = T - LEAD
        f, w = await make(
            "blocked", T, *[T + timedelta(minutes=x) for x in range(1, 121)]
        )
        other, ow = await make("independent", T)
        async with engine.begin() as lock:
            await lock.execute(
                text(
                    """
                SELECT 1 FROM publication_f6.appointment WHERE target='blocked' AND due=:due FOR UPDATE
            """
                ),
                dict(due=T),
            )
            assert await asyncio.wait_for(w.prep_once(), timeout=3) == "idle"
            assert await asyncio.wait_for(ow.prep_once(), timeout=3) == "ready"
            clock[0] = T
            assert await asyncio.wait_for(ow.send_once(), timeout=3) == "confirmed"
        assert await w.prep_once() == "ready" and await w.send_once() == "confirmed"
        async with engine.connect() as c:
            rows = (
                await c.execute(
                    text(
                        """
                SELECT state,count(*) FROM publication_f6.appointment
                WHERE target='blocked' GROUP BY state
            """
                    )
                )
            ).all()
        assert dict(rows) == {"pending": 120, "confirmed": 1}
        from f6_tests.vk_fixture_cases import bridge_cases

        await bridge_cases(engine, clock, Fixture, T, LEAD, W)
        clock[0] = T - LEAD - EPS

    finally:
        await engine.dispose()
