"""Real PG16 recovery and sanitized observed-generation failure receipts."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from app.publication_queue.generation_adapter import Recipe
from app.publication_queue.repository import _PREDECESSOR
from app.publication_queue.runtime import RuntimeDeniedError
from f6_tests.test_generation_adapter import TOKEN, response
from f6_tests.test_generation_pg import setup
from f6_tests.test_queue_supervisor import ACCOUNT
from f6_tests.test_retired_control import (
    cleanup,
    confirm,
    migrate_tail,
    replacement,
    seed,
)
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools.catruler_queue_install import (
    GENERATION_UNRESOLVED,
    Plan,
    materialize,
    retire_control,
)

SCHEMA = Path("app/publication_queue/schema.sql")
MIGRATION = Path("deploy/catruler-queue/generation-quarantine.sql")
START, END = (
    "-- BEGIN GENERATION QUARANTINE SCHEMA",
    "-- END GENERATION QUARANTINE SCHEMA",
)


def test_additive_schema_parity():
    assert (
        SCHEMA.read_text().split(START)[1].split(END)[0]
        == MIGRATION.read_text().split(START)[1].split(END)[0]
    )


async def staged(f, old, *, case):
    spec = old.control
    owner = uuid4()
    lease = spec.prepare_at + timedelta(minutes=3)
    if case == "lease_not_expired":
        lease = await f.sql("SELECT clock_timestamp()+interval '10 minutes'")
        lease = lease.scalar_one()
    await f.sql(
        """
        UPDATE publication_f6.appointment
        SET state=:state,owner=:owner,epoch=1,wall_group_id=7,
            prep_attempts=1,prepare_started=true,lease_until=:lease
    """,
        state="prep_unknown" if case == "swept" else "preparing",
        owner=owner,
        lease=lease,
    )
    for event in ("preparing", "prepare_started"):
        await f.sql(
            """
            INSERT INTO publication_f6.event(target,due,at,kind)
            VALUES('one',:due,:at,:kind)
        """,
            due=spec.due,
            at=spec.prepare_at,
            kind=event,
        )
    if case == "swept":
        await f.sql(
            """
            INSERT INTO publication_f6.event(target,due,at,kind)
            VALUES('one',:due,:at,'prep_unknown')
        """,
            due=spec.due,
            at=lease,
        )
    recipe = Recipe.from_due("b" * 32 if case == "wrong_account" else ACCOUNT, spec.due)
    for ordinal in range(5):
        _, route, model, seed_arg = recipe.item(ordinal)
        await f.sql(
            """
            INSERT INTO publication_f6.generation_item
            (target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
            VALUES('one',:due,:ordinal,:hash,:account,:prompt,:route,:model,:seed)
        """,
            due=spec.due,
            ordinal=ordinal,
            hash=recipe.fingerprint(ordinal),
            account=recipe.account,
            prompt=recipe.prompt,
            route=route,
            model=model,
            seed=seed_arg,
        )
    for ordinal in (
        [0, 1]
        if case == "two_reservations"
        else ([] if case == "no_reservation" else [0])
    ):
        await f.sql(
            """
            UPDATE publication_f6.generation_item
            SET status='reserved',reserved_at=:at,utc_day=:day,reserved_owner=:owner
            WHERE ordinal=:ordinal
        """,
            at=spec.prepare_at + timedelta(seconds=30),
            day=spec.prepare_at.date(),
            owner=uuid4() if case == "wrong_owner" else owner,
            ordinal=ordinal,
        )
    await f.sql(
        """
        INSERT INTO publication_f6.prep_budget(account,utc_day,used)
        VALUES (:account,:day,1)
    """,
        account=ACCOUNT,
        day=spec.prepare_at.date(),
    )
    return spec


async def snapshots(f):
    return [
        (await f.sql(f"SELECT * FROM publication_f6.{table}")).all()
        for table in ("generation_item", "event", "prep_budget")
    ]


@pytest.mark.parametrize(
    "case", ["fresh", "migration", "swept", "race", "lost_ack", "rolled_back_ack"]
)
def test_quarantine_exact_expired_failure(cluster, case, tmp_path):  # noqa: F811
    async def check(f):
        now, old, admin, worker = await seed(f, cluster, legacy=case == "migration")
        spec = await staged(f, old, case=case)
        before = await snapshots(f)
        receipt = tmp_path / f"billing-{spec.plan_hash()}.json"
        receipt.write_bytes(b"synthetic immutable billing attempt")
        try:
            if case == "migration":
                async with f.engine.connect() as conn:
                    raw = await conn.get_raw_connection()
                    await raw.driver_connection.execute(MIGRATION.read_text())
                assert await snapshots(f) == before
                await migrate_tail(f, after_quarantine=True)
                assert await snapshots(f) == before
            new, pilot = replacement(spec, now)
            with pytest.raises(RuntimeDeniedError):
                await retire_control(f.engine, admin, old)
            with pytest.raises(RuntimeDeniedError):
                await materialize(f.engine, admin, new)

            class AckLost:
                def connect(self):
                    return f.observer.connect()

                @asynccontextmanager
                async def begin(self):
                    async with f.engine.begin() as conn:
                        yield conn
                        if case == "rolled_back_ack":
                            raise TimeoutError("synthetic rollback")
                    raise TimeoutError("synthetic commit acknowledgement lost")

            use = AckLost() if case in ("lost_ack", "rolled_back_ack") else f.engine

            async def retire(engine):
                return await retire_control(
                    engine, admin, old, reason=GENERATION_UNRESOLVED
                )

            if case == "rolled_back_ack":
                with pytest.raises(TimeoutError):
                    await retire(use)
                assert (
                    await f.sql("SELECT count(*) FROM publication_f6.retired_control")
                ).scalar_one() == 0
                assert (
                    await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
                ).scalar_one() is True
                return
            if case == "race":
                assert sorted(
                    await asyncio.gather(retire(f.engine), retire(f.observer))
                ) == ["already_retired", "retired"]
            else:
                assert await retire(use) == "retired"
            assert await retire(f.engine) == "already_retired"
            assert (
                await f.sql("SELECT state FROM publication_f6.appointment")
            ).scalar_one() == "prep_unknown"
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is False
            assert (
                await f.sql("SELECT reason FROM publication_f6.retired_control")
            ).scalar_one() == GENERATION_UNRESOLVED
            assert receipt.read_bytes() == b"synthetic immutable billing attempt"
            assert await snapshots(f) == before
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.generation_diagnostic")
            ).scalar_one() == 0
            assert await materialize(f.engine, admin, new) == "materialized"
            assert (
                await f.sql(
                    f"SELECT {_PREDECESSOR} FROM publication_f6.appointment a WHERE due=:due",
                    due=new.control.due,
                )
            ).scalar_one() is True
            assert (
                await f.sql(
                    "SELECT blocker FROM publication_f6.operator_slots WHERE due=:due",
                    due=new.control.due,
                )
            ).scalar_one() is None
            with pytest.raises(RuntimeDeniedError):
                await materialize(f.engine, admin, pilot)
            await confirm(f, new.control.due)
            assert await materialize(f.engine, admin, pilot) == "materialized"
        finally:
            await cleanup(f, worker)

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "case",
    [
        "lease_not_expired",
        "deadline_not_expired",
        "two_reservations",
        "no_reservation",
        "wrong_owner",
        "wrong_account",
        "wrong_epoch",
        "wrong_group",
        "unknown_vk",
        "vk_event",
        "dispatch_flag",
        "wall_receipt",
        "references",
        "explicit_successor",
        "unmatched_plan",
        "bad_archive",
    ],
)
def test_quarantine_refuses_ambiguous_or_mismatched_history(
    cluster, case  # noqa: F811
):  # noqa: F811
    async def check(f):
        now, old, admin, worker = await seed(
            f, cluster, future=case == "deadline_not_expired"
        )
        spec = await staged(f, old, case=case)
        before = await snapshots(f)
        try:
            mutations = {
                "wrong_epoch": "epoch=2",
                "wrong_group": "wall_group_id=8",
                "unknown_vk": "state='unknown'",
                "dispatch_flag": "dispatch_started=true",
                "wall_receipt": "post_id=88",
                "references": "bridge_refs=ARRAY['a','b','c','d']",
            }
            if case in mutations:
                await f.sql("UPDATE publication_f6.appointment SET " + mutations[case])
            if case == "vk_event":
                await f.sql(
                    """
                    INSERT INTO publication_f6.event(target,due,at,kind)
                    VALUES('one',:due,:at,'intent')
                """,
                    due=spec.due,
                    at=spec.prepare_at,
                )
                before = await snapshots(f)
            if case == "explicit_successor":
                await f.sql(
                    """
                    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor)
                    VALUES('one',:due,:due,:end,:prior)
                """,
                    due=now,
                    end=now + timedelta(minutes=1),
                    prior=spec.due,
                )
            if case == "unmatched_plan":
                old = Plan(replace(spec, occurrence=uuid4()), ())
            if case == "bad_archive":
                await f.sql(
                    """
                    INSERT INTO publication_f6.retired_control
                    VALUES('one',:due,:hash,:occurrence,clock_timestamp(),:reason)
                """,
                    due=spec.due,
                    hash=spec.plan_hash(),
                    occurrence=spec.occurrence,
                    reason=GENERATION_UNRESOLVED,
                )
                new, _ = replacement(spec, now)
                with pytest.raises(RuntimeDeniedError):
                    await materialize(f.engine, admin, new)
            with pytest.raises(RuntimeDeniedError):
                await retire_control(f.engine, admin, old, reason=GENERATION_UNRESOLVED)
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is True
            assert await snapshots(f) == before
        finally:
            await cleanup(f, worker)

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "case",
    [
        "before_wire",
        "timeout",
        "body_timeout",
        "http",
        "invalid",
        "storage",
        "lost_reserve_ack",
    ],
)
def test_durable_sanitized_generation_failure_receipt(
    cluster, case, capsys, caplog  # noqa: F811
):  # noqa: F811
    async def check(f):
        hits = []

        async def physical(req):
            hits.append(req.method)
            if case == "timeout":
                raise httpx.ReadTimeout(TOKEN)
            if case == "body_timeout":

                class BrokenBody(httpx.AsyncByteStream):
                    async def __aiter__(self):
                        yield b'{"success":'
                        raise httpx.ReadTimeout(TOKEN)

                return httpx.Response(200, stream=BrokenBody())
            if case == "http":
                return httpx.Response(503, text=TOKEN)
            if case == "invalid":
                return httpx.Response(
                    200, json={"success": True, "result": {"response": ""}}
                )
            return response(0)

        q, worker = await setup(f, physical)

        async def denied():
            raise RuntimeError(TOKEN)

        if case == "before_wire":
            worker.generator._before_wire = denied
        if case == "storage":

            async def bad_store(*args):
                await denied()

            q.store_generation = bad_store
        if case == "lost_reserve_ack":
            reserve = q.reserve_generation

            async def lost(*args):
                await reserve(*args)
                raise TimeoutError(TOKEN)

            q.reserve_generation = lost
        assert await worker.prep_once() == "prep_unresolved"
        stored = (
            await f.sql(
                """
            SELECT ordinal,stage,reason,handler_entered,http_status
            FROM publication_f6.generation_diagnostic
        """
            )
        ).one()
        expected = {
            "before_wire": ("pre_wire", "pre_wire_unconfirmed", False, None),
            "lost_reserve_ack": ("pre_wire", "pre_wire_unconfirmed", False, None),
            "timeout": ("transport", "read_timeout", True, None),
            "body_timeout": ("transport", "read_timeout", True, 200),
            "http": ("response", "upstream_http", True, 503),
            "invalid": ("response", "response_invalid_or_unconfirmed", True, 200),
            "storage": ("storage", "storage_or_ack_unconfirmed", True, 200),
        }
        assert tuple(stored) == (0, *expected[case])
        assert len(hits) == int(expected[case][2])
        assert (
            await f.sql(
                "SELECT status FROM publication_f6.generation_item WHERE ordinal=0"
            )
        ).scalar_one() == "reserved"
        assert await worker.prep_once() == "idle"
        assert len(hits) == int(expected[case][2])
        assert TOKEN not in caplog.text
        streams = capsys.readouterr()
        assert TOKEN not in streams.out + streams.err

    asyncio.run(scenario(cluster, check))
