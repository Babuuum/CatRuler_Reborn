"""Provider queue lifecycle and authoritative projections, disposable PG only."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.generation.observation import PhysicalSource
from app.publication_queue.lifecycle_observation import for_spec
from app.publication_queue.observation_lane import Binding, Lane, Store
from app.publication_queue.repository import Queue
from f6_tests.test_generation_adapter import response
from f6_tests.test_modelscope_ranked_durable import PROMPT, provider, ranked, wire
from f6_tests.test_provider_observation_persistence_pg import (
    _REVERT,
    apply,
    business_snapshot,
    setup,
)
from f6_tests.test_provider_observation_pg import generator
from f6_tests.test_runtime_queue import provision
from f6_tests.test_vk_durable import cluster as source_cluster
from f6_tests.test_vk_durable import scenario
from offline_tests.additional_generation_routes.test_lifecycle_observation import (
    context,
    rows,
)

cluster = source_cluster
_PROJECT = Path("deploy/provider-observation/runtime-projection.sql")
_RESTORE = Path("deploy/provider-observation/runtime-projection-revert.sql")


@pytest.mark.parametrize("sink", ["absent", "full", "stalled_cancelled"])
def test_real_preparation_commit_and_wire_parity_with_detached_sink(
    cluster, sink, monkeypatch
):
    async def check(f):
        calls = []

        async def physical(request):
            assert request.method == "POST" and request.url.host == "api.cloudflare.com"
            async with f.observer.begin() as independent:
                # The provider handoff cannot carry a queue transaction or row lock.
                await independent.execute(
                    text("SELECT * FROM publication_f6.appointment FOR UPDATE NOWAIT")
                )
            calls.append(request.method)
            return response(len(calls) - 1)

        runtime = await provision(f, physical, seconds=30)
        runtime._generation_source = PhysicalSource.FIXTURE
        _, trace = context(runtime.spec, capacity=1 if sink == "full" else 256)
        task = writer = None
        try:
            if sink != "absent":
                runtime._observation = trace
            if sink == "stalled_cancelled":
                db_binding, urls = await setup(f.engine, cluster[0])
                binding = Binding(
                    db_binding.scope,
                    runtime.spec.epoch,
                    runtime.spec.source,
                    runtime.spec.image,
                )
                await f.sql(
                    """
                    UPDATE provider_observation.scope SET release_sha=:release,installed_oci=:oci
                    WHERE scope_id=:scope AND epoch=:epoch
                """,
                    release=binding.release,
                    oci=binding.oci,
                    scope=binding.scope,
                    epoch=binding.epoch,
                )
                from app.core.services.generation.observation import (
                    Channel,
                    StorageScope,
                )
                from app.publication_queue.lifecycle_observation import (
                    LifecycleObservation,
                )
                from offline_tests.additional_generation_routes.test_observation_lane import (
                    event_channel,
                )

                # Controlled same scope; a separate flusher waits at explicit fixture barrier.
                trace = LifecycleObservation(
                    Channel(
                        binding.release,
                        installed_oci=binding.oci,
                        storage_scope=StorageScope(binding.scope, binding.epoch),
                    ),
                    runtime.spec.target,
                    runtime.spec.due,
                    runtime.spec.occurrence,
                )
                runtime._observation = trace
                writer = Store.open(urls[0], binding)
                entered, hold = asyncio.Event(), asyncio.Event()

                async def stalled(entries):
                    assert len(entries) == 1
                    entered.set()
                    await hold.wait()

                monkeypatch.setattr(writer, "_append", stalled)
                lane = Lane(writer, binding, capacity=2, batch=2)
                assert lane.capture(event_channel(binding)) == 1
                task = asyncio.create_task(lane.flush_once())
                await asyncio.wait_for(entered.wait(), 1)
            assert await runtime.once() == "ready"
            assert len(calls) == 5
            assert (
                (
                    await f.sql(
                        """
                SELECT state,cardinality(frames),post_id IS NOT NULL FROM publication_f6.appointment
            """
                    )
                ).one()
                == ("ready", 4, False)
            )
            assert (
                (
                    await f.sql(
                        """
                SELECT array_agg(status ORDER BY ordinal) FROM publication_f6.generation_item
            """
                    )
                ).scalar_one()
                == ["ready"] * 5
            )
            items, drops = rows(trace)
            if sink == "absent":
                assert items == [] and drops == 0
            elif sink == "full":
                assert len(items) == 1 and drops > 0
            else:
                assert not task.done()
                assert drops == 0 and ("winner", "durable_commit_ack") in {
                    (item["stage"], item["signal"]) for item in items
                }
                physical_rows = [
                    item for item in items if item["signal"] == "handler_entered"
                ]
                assert [
                    (item["stage"], item["frame"], item["mode"])
                    for item in physical_rows
                ] == [
                    ("cf_caption" if n is None else "cf_image", n, "synthetic_fixture")
                    for n in (None, 0, 1, 2, 3)
                ]
                actual_pg = {
                    (item["stage"], item["frame"])
                    for item in items
                    if item["signal"] == "durable_commit_ack"
                    and item["stage"] in {"cf_caption", "cf_image"}
                }
                assert actual_pg == {("cf_caption", None)} | {
                    ("cf_image", n) for n in range(4)
                }
                assert {item["attempt"] for item in physical_rows} == {
                    item["attempt"]
                    for item in items
                    if item["signal"] == "durable_commit_ack"
                    and (item["stage"], item["frame"]) in actual_pg
                }
                assert all(item["mode"] != "runtime_real" for item in items)
        finally:
            if task is not None:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            if writer is not None:
                await writer.close()
                await apply(f.engine, _REVERT)

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "initial,expected",
    [
        ("pending", "missed"),
        ("ready", "missed"),
        ("preparing", "prep_unknown"),
        ("uploading", "upload_unknown"),
        ("intent", "unknown"),
        ("locked", None),
        ("repeat", "missed"),
    ],
)
def test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay(
    cluster, initial, expected
):
    async def check(f):
        due = (
            await f.sql("SELECT clock_timestamp()-interval '10 minutes'")
        ).scalar_one()
        await f.sql(
            """
            INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,epoch,
                wall_group_id,prepare_started,caption,frames,frame_hashes)
            SELECT target,:due,:due,CAST(:due AS timestamptz)+interval '1 minute',:state,
                epoch,wall_group_id,:started,caption,frames,frame_hashes
            FROM publication_f6.appointment WHERE due=:original
        """,
            due=due,
            original=f.due,
            started=initial == "preparing",
            state="pending" if initial in ("locked", "repeat") else initial,
        )
        spec, _ = context()
        spec = replace(spec, target="one", due=due, deadline=due + timedelta(minutes=1))
        _, trace = context(spec)
        q = Queue(f.engine)
        observer = for_spec(trace, spec)
        assert observer is not None
        if initial == "locked":
            async with f.observer.begin() as lock:
                await lock.execute(
                    text(
                        "SELECT * FROM publication_f6.appointment WHERE due=:due FOR UPDATE"
                    ),
                    dict(due=due),
                )
                assert await q.sweep(1, slot=("one", due), _observation=observer) == 0
        else:
            assert await q.sweep(1, slot=("one", due), _observation=observer) == 1
        assert (
            await f.sql(
                "SELECT state FROM publication_f6.appointment WHERE due=:due", due=due
            )
        ).scalar_one() == ("pending" if expected is None else expected)
        assert (
            await f.sql(
                "SELECT state FROM publication_f6.appointment WHERE due=:due", due=f.due
            )
        ).scalar_one() == "ready"
        if initial == "repeat":
            assert await q.sweep(1, slot=("one", due), _observation=observer) == 0
        events, drops = rows(trace)
        assert drops == 0 and not f.calls
        proof = [(r["stage"], r["signal"], r["reason"]) for r in events]
        if initial == "locked":
            assert proof == [("sweep", "denied", "not_claimed")]
        else:
            assert proof[0] == (
                "sweep",
                "durable_commit_ack",
                "intent_unknown" if expected == "unknown" else expected,
            )
            assert len(proof) == (2 if initial == "repeat" else 1)

    asyncio.run(scenario(cluster, check))


def test_projection_is_separate_exact_epoch_read_only_and_reversible(cluster):
    async def run():
        model_engine, (d,) = await ranked(cluster)
        try:
            _, _, factory = wire()
            assert (
                await generator().generate_ranked_images(
                    PROMPT, dispatch=d, provider=provider(model_engine, factory)
                )
            ).ready
        finally:
            await model_engine.dispose()

        async def check(f):
            initial = await business_snapshot(f.engine)
            binding, urls = await setup(f.engine, cluster[0])
            await apply(f.engine, _PROJECT)
            reader = create_async_engine(urls[1], hide_parameters=True)
            try:
                for table in (
                    "operator_queue_fact",
                    "operator_queue_generation",
                    "operator_queue_vk",
                    "operator_model_fact",
                ):
                    async with f.engine.begin() as conn:
                        await conn.exec_driver_sql(
                            f"GRANT SELECT ON provider_observation.{table} TO {urls[1].username}"
                        )
                await f.sql(
                    """
                    INSERT INTO provider_observation.queue_projection_scope
                    VALUES (:scope,1,:occurrence,'one',:due)
                """,
                    scope=binding.scope,
                    occurrence=uuid4(),
                    due=f.due,
                )
                await f.sql(
                    "INSERT INTO provider_observation.model_projection_scope VALUES (:scope,1,:operation)",
                    scope=binding.scope,
                    operation=d.operation,
                )
                async with reader.connect() as conn:
                    stat = (
                        await conn.execute(
                            text(
                                "SELECT * FROM provider_observation.operator_queue_fact"
                            )
                        )
                    ).one()
                    assert (
                        stat.fact_epoch,
                        stat.authoritative_state,
                        stat.has_receipt,
                    ) == (1, "ready", False)
                    generation = (
                        await conn.execute(
                            text(
                                "SELECT * FROM provider_observation.operator_queue_generation"
                            )
                        )
                    ).all()
                    assert generation == []
                    models = (
                        await conn.execute(
                            text(
                                """
                        SELECT item,has_receipt,authoritative_state FROM provider_observation.operator_model_fact ORDER BY item
                    """
                            )
                        )
                    ).all()
                    assert [int(r[0]) for r in models if r[1]] == [0, 3, 6, 9]
                    assert [r[2] for r in models if r[1]] == ["accepted"] * 4
                    with pytest.raises(DBAPIError):
                        await conn.execute(
                            text("SELECT * FROM publication_f6.appointment")
                        )
                # Available but unassigned historical epoch must not become a current fact.
                await f.sql(
                    "UPDATE publication_f6.appointment SET epoch=NULL WHERE due=:due",
                    due=f.due,
                )
                async with reader.connect() as conn:
                    fact = (
                        await conn.execute(
                            text(
                                "SELECT * FROM provider_observation.operator_queue_fact"
                            )
                        )
                    ).one()
                    assert fact.appointment_epoch_unknown and fact.fact_epoch is None
                    assert fact.authoritative_state is None and fact.has_receipt is None
                await f.sql(
                    "UPDATE publication_f6.appointment SET epoch=1 WHERE due=:due",
                    due=f.due,
                )
                assert await business_snapshot(f.engine) == initial
            finally:
                await reader.dispose()
                await apply(f.engine, _RESTORE)
                await apply(f.engine, _REVERT)
            assert await business_snapshot(f.engine) == initial

        await scenario(cluster, check)

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["clean", "lost_ack", "rollback"])
def test_retire_install_commit_and_readback_sensitive_to_actual_domain_state(
    cluster, kind
):
    from contextlib import asynccontextmanager

    from f6_tests.test_retired_control import cleanup, replacement, seed
    from tools.catruler_queue_install import materialize, retire_control

    async def check(f):
        now, old, admin, worker = await seed(f, cluster)
        spec, trace = context(old.control)

        class AckFault:
            def connect(self):
                return f.observer.connect()

            @asynccontextmanager
            async def begin(self):
                async with f.engine.begin() as conn:
                    yield conn
                    if kind == "rollback":
                        raise TimeoutError("synthetic rollback before commit")
                raise TimeoutError("synthetic acknowledgement lost after commit")

        try:
            if kind == "rollback":
                with pytest.raises(TimeoutError):
                    await retire_control(AckFault(), admin, old, _observation=trace)
                assert (
                    await f.sql("SELECT count(*) FROM publication_f6.retired_control")
                ).scalar_one() == 0
                assert {r["signal"] for r in rows(trace)[0]} == {"unknown"}
                return
            assert (
                await retire_control(
                    AckFault() if kind == "lost_ack" else f.engine,
                    admin,
                    old,
                    _observation=trace,
                )
                == "retired"
            )
            result = [(r["stage"], r["signal"], r["reason"]) for r in rows(trace)[0]]
            assert result == (
                [
                    ("retire", "unknown", "ack_unknown"),
                    ("retire", "known_durable_receipt", None),
                ]
                if kind == "lost_ack"
                else [("retire", "durable_commit_ack", None)]
            )
            assert (
                (
                    await f.sql(
                        """
                SELECT occurrence FROM publication_f6.retired_control_valid
            """
                    )
                ).scalar_one()
                == spec.occurrence
            )
            new, _ = replacement(spec, now)
            _, fresh = context(new.control)
            assert (
                await materialize(f.engine, admin, new, _observation=fresh)
                == "materialized"
            )
            assert (
                await materialize(f.engine, admin, new, _observation=fresh)
                == "already_materialized"
            )
            assert [r["signal"] for r in rows(fresh)[0]] == [
                "durable_commit_ack",
                "known_durable_receipt",
            ]
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.runtime_arm WHERE enabled"
                )
            ).scalar_one() == 1
            assert not f.calls
        finally:
            await cleanup(f, worker)

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("row_epoch, reason", [(1, "stale"), (None, "unresolved")])
def test_actual_scope_epoch_two_sweep_does_not_confirm_historical_row(
    cluster, row_epoch, reason
):
    async def check(f):
        calls = []

        async def physical(req):
            calls.append(req.method)
            pytest.fail("expired legacy sweep must never touch a provider")

        runtime = await provision(f, physical)
        due = (
            await f.sql("SELECT clock_timestamp()-interval '10 minutes'")
        ).scalar_one()
        spec = replace(
            runtime.spec, epoch=2, due=due, deadline=due + timedelta(minutes=1)
        )
        runtime.spec = spec
        await f.sql("UPDATE publication_f6.target SET epoch=2 WHERE name='one'")
        await f.sql(
            "INSERT INTO publication_f6.runtime_arm VALUES('one',:due,:hash,true)",
            due=spec.due,
            hash=spec.plan_hash(),
        )
        await f.sql(
            """
            INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,epoch)
            VALUES ('one',:due,:prepare,:deadline,'pending',:old_epoch)
        """,
            due=spec.due,
            prepare=spec.prepare_at,
            deadline=spec.deadline,
            old_epoch=row_epoch,
        )
        _, trace = context(spec)
        runtime._observation = trace
        assert await runtime.once() == "closed"
        assert not calls
        assert (
            await f.sql(
                "SELECT state,epoch FROM publication_f6.appointment WHERE due=:due",
                due=spec.due,
            )
        ).one() == ("missed", row_epoch)
        assert not runtime.roles.provider.await_count
        events, drops = rows(trace)
        assert not drops
        assert [
            (r["signal"], r["reason"]) for r in events if r["stage"] == "sweep"
        ] == [("unknown", reason)]
        assert all(r["signal"] != "durable_commit_ack" for r in events)

    asyncio.run(scenario(cluster, check))


def test_old_generation_row_not_visible_to_current_exact_epoch_projection(cluster):
    from datetime import UTC

    async def run():
        model_engine, _ = await ranked(cluster)
        await model_engine.dispose()

        async def check(f):
            # Populate actual epoch-1 data through the unchanged native trigger.
            owner = uuid4()
            immutable = (
                "one",
                f.due,
                0,
                "a" * 64,
                "x",
                "synthetic-private-old-body",
                "fixture",
                "fixture",
                None,
            )
            inserted = (
                await f.sql(
                    """
                    INSERT INTO publication_f6.generation_item
                        (target,due,ordinal,recipe_hash,account,prompt,route,model,status)
                    VALUES ('one',:due,0,repeat('a',64),'x','synthetic-private-old-body',
                            'fixture','fixture','planned')
                    RETURNING target,due,ordinal,status,reserved_at,utc_day,reserved_owner
                """,
                    due=f.due,
                )
            ).one()
            assert tuple(inserted) == (*immutable[:3], "planned", None, None, None)

            async def authoritative_row():
                return (
                    await f.sql(
                        """
                        SELECT a.epoch,g.target,g.due,g.ordinal,g.recipe_hash,g.account,g.prompt,
                               g.route,g.model,g.seed,g.status,g.reserved_at,g.utc_day,g.reserved_owner
                        FROM publication_f6.appointment a
                        JOIN publication_f6.generation_item g USING(target,due)
                        WHERE (a.target,a.due,g.ordinal)=('one',:due,0)
                    """,
                        due=f.due,
                    )
                ).one()

            assert tuple(await authoritative_row()) == (
                1,
                *immutable,
                "planned",
                None,
                None,
                None,
            )
            reserved = (
                await f.sql(
                    """
                    UPDATE publication_f6.generation_item
                    SET status='reserved',reserved_at=statement_timestamp(),
                        utc_day=(statement_timestamp() AT TIME ZONE 'UTC')::date,
                        reserved_owner=:owner
                    WHERE (target,due,ordinal)=('one',:due,0)
                      AND status='planned' AND reserved_at IS NULL AND utc_day IS NULL AND reserved_owner IS NULL
                      AND recipe_hash=repeat('a',64) AND account='x' AND prompt='synthetic-private-old-body'
                      AND route='fixture' AND model='fixture' AND seed IS NULL
                      AND EXISTS (SELECT 1 FROM publication_f6.appointment a
                                  WHERE (a.target,a.due)=('one',:due) AND a.epoch=1)
                    RETURNING target,due,ordinal,recipe_hash,account,prompt,route,model,seed,
                              status,reserved_at,utc_day,reserved_owner
                """,
                    due=f.due,
                    owner=owner,
                )
            ).one()
            assert tuple(reserved[:10]) == (*immutable, "reserved")
            assert reserved.reserved_owner == owner
            assert reserved.utc_day == reserved.reserved_at.astimezone(UTC).date()
            before = tuple(await authoritative_row())
            assert before == (1, *tuple(reserved))
            await f.sql("UPDATE publication_f6.target SET epoch=2")
            await f.sql(
                "UPDATE publication_f6.appointment SET epoch=2 WHERE due=:due",
                due=f.due,
            )
            binding, urls = await setup(f.engine, cluster[0], epoch=2)
            await apply(f.engine, _PROJECT)
            reader = create_async_engine(urls[1], hide_parameters=True)
            try:
                async with f.engine.begin() as conn:
                    for table in ("operator_queue_fact", "operator_queue_generation"):
                        await conn.exec_driver_sql(
                            f"GRANT SELECT ON provider_observation.{table} TO {urls[1].username}"
                        )
                await f.sql(
                    """
                    INSERT INTO provider_observation.queue_projection_scope
                    VALUES (:scope,2,:occurrence,'one',:due)
                """,
                    scope=binding.scope,
                    occurrence=uuid4(),
                    due=f.due,
                )
                async with reader.connect() as conn:
                    actual = (
                        await conn.execute(
                            text(
                                """
                        SELECT fact_epoch,authoritative_state FROM provider_observation.operator_queue_fact
                    """
                            )
                        )
                    ).one()
                    visible = (
                        await conn.execute(
                            text(
                                """
                        SELECT ordinal,authoritative_status FROM provider_observation.operator_queue_generation
                    """
                            )
                        )
                    ).all()
                assert actual == (2, "ready") and visible == []
                assert tuple(await authoritative_row()) == (2, *before[1:])
                assert (
                    await f.sql(
                        "SELECT count(*) FROM publication_f6.generation_item WHERE target='one' AND due=:due",
                        due=f.due,
                    )
                ).scalar_one() == 1
            finally:
                await reader.dispose()
                await apply(f.engine, _RESTORE)
                await apply(f.engine, _REVERT)

        await scenario(cluster, check)

    asyncio.run(run())
