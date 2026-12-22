"""Disposable PostgreSQL, actual generation adapter, fake physical provider."""

import asyncio
import json
from base64 import b64encode
from dataclasses import replace
from uuid import uuid4

import httpx
import pytest

from app.core.services.generation.observation import Channel, Observer, Route, Scope
from app.publication_queue import generation_adapter as adapter_module
from app.publication_queue.lifecycle_observation import _Occurrence
from app.publication_queue.prep_worker import (
    DirectFreeAuthority,
    GenerationQueue,
    PreparationWorker,
)
from f6_tests.test_generation_adapter import (
    ACCOUNT,
    TOKEN,
    factory,
    provider_image,
    response,
)
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401


async def setup(f, serve, **limits):
    await f.sql(
        "INSERT INTO publication_f6.free_policy VALUES (:account,10)", account=ACCOUNT
    )
    await f.sql(
        """
        UPDATE publication_f6.target SET free_account=:account,free_model='cf_flux_klein'
    """,
        account=ACCOUNT,
    )
    f.e = replace(f.e, account=ACCOUNT, model="cf_flux_klein")
    await f.sql("DELETE FROM publication_f6.appointment")
    await f.sql(
        """
        INSERT INTO publication_f6.appointment (target,due,prepare_at,deadline)
        VALUES ('one',:due,:due,CAST(:due AS timestamptz)+interval '5 minutes')
    """,
        due=f.due,
    )
    auth = DirectFreeAuthority(
        **(
            {
                "account": ACCOUNT,
                "valid_until": f.e.expires,
                "hard_free_cap": True,
                "direct_only": True,
                "plan_change_controlled": True,
                "allow_unknown_headroom": True,
            }
            | limits
        )
    )

    async def authority():
        return auth

    queue = GenerationQueue(f.engine)
    return queue, PreparationWorker(queue, factory(serve), f.evidence, authority)


async def expire(f):
    await f.sql(
        """
        UPDATE publication_f6.appointment SET lease_until=clock_timestamp()-interval '1 second'
    """
    )


@pytest.mark.parametrize(
    "fault",
    [
        "pass",
        "ack",
        "network",
        "duplicate",
        "stale",
        "cap",
        "resume",
        "rollback",
        "corrupt",
    ],
)
def test_real_preparation(cluster, fault, caplog, capsys, monkeypatch):  # noqa: F811
    async def check(f):
        calls = []
        acked, constructed = [], []
        original_factory = adapter_module.PostGenerator

        def create_generator(*args, **kwargs):
            constructed.append(len(calls))
            assert acked == [*range(len(calls) + 1)]
            return original_factory(*args, **kwargs)

        monkeypatch.setattr(adapter_module, "PostGenerator", create_generator)

        async def physical(req):
            n = len(calls)
            calls.append(req.url.path)
            async with f.observer.begin() as conn:
                # A physically-entered handler must see committed intent and no held row locks.
                from sqlalchemy import text

                for table in ("target", "appointment", "generation_item"):
                    await conn.execute(
                        text(f"SELECT * FROM publication_f6.{table} FOR UPDATE NOWAIT")
                    )
                row = (
                    await conn.execute(
                        text(
                            "SELECT ordinal,status FROM publication_f6.generation_item WHERE status='reserved'"
                        )
                    )
                ).one()
                assert row == (n, "reserved")
            if n == 1 and fault == "network":
                raise httpx.ReadTimeout(TOKEN)
            if n == 1 and fault == "stale":
                await f.sql(
                    "UPDATE publication_f6.appointment SET owner=gen_random_uuid()"
                )
            if n == 0 and fault == "cap":
                return httpx.Response(
                    429, json={"success": False, "errors": [{"code": 3036}]}
                )
            if n == 2 and fault == "corrupt":
                corrupt = provider_image(2)[:36] + provider_image(2)[-12:]
                return httpx.Response(
                    200,
                    json={
                        "success": True,
                        "result": {"image": b64encode(corrupt).decode()},
                    },
                )
            return response(1 if n == 2 and fault == "duplicate" else n)

        queue, worker = await setup(f, physical)
        reserve = queue.reserve_generation
        once = False

        async def wrapped(*args):
            nonlocal once
            n = args[-1]
            if fault == "resume" and n == 2 and not once:
                once = True
                return False
            if fault == "rollback" and n == 2 and not once:
                once = True
                original_now = queue._now
                ticks = 0

                async def fail_after_update(conn):
                    nonlocal ticks
                    ticks += 1
                    if ticks == 4:
                        raise TimeoutError(TOKEN)
                    return await original_now(conn)

                queue._now = fail_after_update
                try:
                    return await reserve(*args)
                finally:
                    queue._now = original_now
            ok = await reserve(*args)
            if fault == "ack" and n == 1:
                assert (
                    await f.sql(
                        "SELECT status FROM publication_f6.generation_item WHERE ordinal=1"
                    )
                ).scalar_one() == "reserved"
                raise TimeoutError(TOKEN)
            assert (
                await f.sql(
                    "SELECT status FROM publication_f6.generation_item WHERE ordinal=:n",
                    n=n,
                )
            ).scalar_one() == "reserved"
            acked.append(n)
            return ok

        queue.reserve_generation = wrapped
        trace = None
        if fault in {"pass", "stale", "cap"}:
            channel = Channel("a" * 40)
            occurrence = uuid4()
            trace = _Occurrence(
                Observer(
                    channel, Scope(occurrence, f.e.epoch, occurrence), Route.QUEUE
                ),
                f.e.target,
                f.due,
            )
        status = await worker.prep_once(_observation=trace)
        if trace is not None:
            data, losses = trace.observer.channel.drain()
            assert not losses
            rows = [json.loads(row) for row in data]
            items = {
                (row["stage"], row["frame"], row["reason"])
                for row in rows
                if row["signal"] == "durable_commit_ack"
                and row["stage"] in {"cf_caption", "cf_image"}
            }
            if fault == "pass":
                assert items == {("cf_caption", None, None)} | {
                    ("cf_image", n, None) for n in range(4)
                }
            elif fault == "cap":
                assert items == {("cf_caption", None, "free_cap")}
            else:
                assert items == {("cf_caption", None, None)}
                assert ("cf_image", 0, "unknown") in {
                    (row["stage"], row["frame"], row["signal"]) for row in rows
                }

        outcome = {"pass": "ready", "cap": "free_cap_exhausted"}.get(
            fault, "prep_unresolved"
        )
        assert status == outcome
        before = (
            await f.sql(
                "SELECT ordinal,payload,payload_hash FROM publication_f6.generation_item WHERE status='ready' ORDER BY ordinal"
            )
        ).all()
        before_count = len(calls)
        assert (
            before_count
            == {
                "pass": 5,
                "ack": 1,
                "network": 2,
                "duplicate": 3,
                "stale": 2,
                "cap": 1,
                "resume": 2,
                "rollback": 2,
                "corrupt": 3,
            }[fault]
        )
        assert len(constructed) == before_count
        if fault in ("resume", "rollback"):
            if fault == "rollback":
                assert (
                    await f.sql(
                        "SELECT status FROM publication_f6.generation_item WHERE ordinal=2"
                    )
                ).scalar_one() == "planned"
            await expire(f)
            assert await worker.prep_once() == "ready"
            assert len(calls) == 5
            after = (
                await f.sql(
                    "SELECT ordinal,payload,payload_hash FROM publication_f6.generation_item WHERE ordinal<2 ORDER BY ordinal"
                )
            ).all()
            assert before == after
        else:
            if fault != "pass":
                await expire(f)
            assert await worker.prep_once() == "idle"
            assert len(calls) == before_count
        ready = fault in ("pass", "resume", "rollback")
        result = (
            await f.sql("SELECT state,caption,frames FROM publication_f6.appointment")
        ).one()
        assert (result.state == "ready") == ready
        if ready:
            assert tuple(result.frames) == tuple(provider_image(i) for i in range(1, 5))
            assert len(set(result.frames)) == 4 and result.caption == "Кот и дебют."
        if fault == "corrupt":
            assert before[1].payload == provider_image(1)
        for (row,) in (
            await f.sql(
                "SELECT row_to_json(i)::text FROM publication_f6.generation_item i"
            )
        ).all():
            assert TOKEN not in row

    asyncio.run(scenario(cluster, check))
    assert TOKEN not in repr((caplog.text, capsys.readouterr()))


@pytest.mark.parametrize(
    "field,value",
    [
        ("hard_free_cap", False),
        ("plan_change_controlled", False),
        ("direct_only", False),
        ("known_exhausted", True),
        ("allow_unknown_headroom", False),
        ("valid_until", None),
    ],
)
def test_unproved_hard_cap_zero_wire(cluster, field, value, monkeypatch):  # noqa: F811
    monkeypatch.setattr(
        adapter_module,
        "PostGenerator",
        lambda *a, **k: pytest.fail("generator constructed"),
    )

    async def check(f):
        _, worker = await setup(
            f, lambda req: pytest.fail("unapproved generation"), **{field: value}
        )
        assert await worker.prep_once() == "prep_unresolved"
        assert not (
            await f.sql("SELECT EXISTS(SELECT FROM publication_f6.generation_item)")
        ).scalar_one()

    asyncio.run(scenario(cluster, check))


def test_two_workers_compete_for_one_appointment(cluster):  # noqa: F811
    async def check(f):
        first_entered, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def physical(req):
            n = len(calls)
            calls.append(req.url.path)
            if n == 0:
                first_entered.set()
                await release.wait()
            return response(n)

        _, first = await setup(f, physical)
        second = PreparationWorker(
            GenerationQueue(f.observer), factory(physical), f.evidence, first.authority
        )
        task = asyncio.create_task(first.prep_once())
        try:
            await asyncio.wait_for(first_entered.wait(), 10)
            assert await second.prep_once() == "idle"
            assert len(calls) == 1
        finally:
            release.set()
            assert await task == "ready"

    asyncio.run(scenario(cluster, check))


def test_shared_hard_cap_race_no_fallback(cluster):  # noqa: F811
    async def check(f):
        first_entered, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def physical(req):
            n = len(calls)
            calls.append(req.url.path)
            if n == 0:
                first_entered.set()
                await release.wait()
                return response(0)
            return httpx.Response(
                429, json={"success": False, "errors": [{"code": 3036}]}
            )

        _, first = await setup(f, physical)
        await f.sql(
            """
            INSERT INTO publication_f6.target
            VALUES ('two',1,false,true,true,true,:account,'cf_flux_klein',8)
        """,
            account=ACCOUNT,
        )
        await f.sql(
            """
            INSERT INTO publication_f6.appointment (target,due,prepare_at,deadline)
            VALUES ('two',:due,:due,CAST(:due AS timestamptz)+interval '5 minutes')
        """,
            due=f.due,
        )

        async def second_evidence():
            return replace(f.e, target="two", group_id=8)

        second = PreparationWorker(
            GenerationQueue(f.observer),
            factory(physical),
            second_evidence,
            first.authority,
        )
        task = asyncio.create_task(first.prep_once())
        try:
            await asyncio.wait_for(first_entered.wait(), 10)
            assert await second.prep_once() == "free_cap_exhausted"
            assert len(calls) == 2
        finally:
            release.set()
            assert await task == "free_cap_exhausted"
        assert len(calls) == 3
        assert (
            (
                await f.sql(
                    """
            SELECT count(*) FROM publication_f6.generation_item WHERE status='free_cap_exhausted'
        """
                )
            ).scalar_one()
            == 2
        )
        assert (
            (
                await f.sql(
                    """
            SELECT count(*) FROM publication_f6.appointment WHERE state='ready'
        """
                )
            ).scalar_one()
            == 0
        )

    asyncio.run(scenario(cluster, check))


def test_generation_intents_are_immutable(cluster):  # noqa: F811
    from sqlalchemy.exc import IntegrityError

    async def check(f):
        _, worker = await setup(f, lambda req: response(0))
        assert (
            await worker.prep_once() == "prep_unresolved"
        )  # Caption accepted; malformed first frame rejected.
        for statement in (
            "UPDATE publication_f6.generation_item SET prompt='edited' WHERE ordinal=0",
            "DELETE FROM publication_f6.generation_item WHERE ordinal=1",
            """UPDATE publication_f6.generation_item SET status='planned', reserved_at=NULL,
                utc_day=NULL,reserved_owner=NULL WHERE ordinal=1""",
        ):
            with pytest.raises(IntegrityError):
                await f.sql(statement)
        status = (
            (
                await f.sql(
                    "SELECT status FROM publication_f6.generation_item ORDER BY ordinal"
                )
            )
            .scalars()
            .all()
        )
        assert status == ["ready", "reserved", "planned", "planned", "planned"]

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "variant", ["png_info", "png_suffix", "jpeg_info", "jpeg_suffix", "jpeg_concat"]
)
def test_preparation_rejects_duplicate_first_pixels(cluster, variant):  # noqa: F811
    from f6_tests.test_generation_adapter import duplicate_pair

    async def check(f):
        first, duplicate = duplicate_pair(variant)
        seen = []

        async def physical(req):
            n = len(seen)
            seen.append(req.url.path)
            if n == 0:
                return response(0)
            assert n in (1, 2)
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "result": {
                        "image": b64encode(first if n == 1 else duplicate).decode()
                    },
                },
            )

        _, worker = await setup(f, physical)
        assert await worker.prep_once() == "prep_unresolved"
        rows = (
            await f.sql(
                """
            SELECT ordinal,status,payload,payload_hash
            FROM publication_f6.generation_item ORDER BY ordinal
        """
            )
        ).all()
        from app.publication_queue.domain import digest

        assert rows[1] == (1, "ready", first, digest(first))
        assert rows[2] == (2, "reserved", None, None)
        assert len(seen) == 3
        assert (
            await f.sql("SELECT state FROM publication_f6.appointment")
        ).scalar_one() != "ready"
        await expire(f)
        assert await worker.prep_once() == "idle"
        assert len(seen) == 3

    asyncio.run(scenario(cluster, check))
