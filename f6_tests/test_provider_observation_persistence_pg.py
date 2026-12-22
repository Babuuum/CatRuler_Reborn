"""A/B sidecar checks on the rootless disposable PG16 fixture only."""

import asyncio
import hashlib
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.observation_lane import Binding, Lane, Store, _decode
from f6_tests.test_modelscope_ranked_durable import fixture as existing_provider
from f6_tests.test_provider_observation_pg import generator
from f6_tests.test_vk_durable import cluster as source_cluster
from offline_tests.additional_generation_routes.test_observation_lane import (
    event_channel,
)

cluster = source_cluster
_RELEASE = "f293cd8692163e22f386d3f28ab1938ffd522d93"
_PATH = Path("deploy/provider-observation")
_SCHEMA = _PATH / "schema.sql"
_REVERT = _PATH / "revert.sql"
_STATES = (
    "pending",
    "preparing",
    "ready",
    "uploading",
    "intent",
    "accepted",
    "confirmed",
    "unknown",
    "rejected",
    "missed",
    "prep_unknown",
    "upload_unknown",
)
_SIG = (
    "uuid,integer,uuid,bigint,bigint,bigint,uuid,uuid,uuid,"
    "smallint,smallint,text,text,text,text,text,text,text,smallint,integer,text,text"
)


async def apply(engine, path):
    async with engine.connect() as conn:
        raw = await conn.get_raw_connection()
        try:
            await raw.driver_connection.execute(path.read_text())
        except Exception:
            await raw.driver_connection.execute("ROLLBACK")
            raise


async def latest(engine, binding):
    async with engine.connect() as conn:
        return (
            await conn.execute(
                text(
                    """
            SELECT seq,signal,mode,gap_count FROM provider_observation.operator_entries
            WHERE scope_id=:scope AND epoch=:epoch ORDER BY received,seq
        """
                ),
                dict(scope=binding.scope, epoch=binding.epoch),
            )
        ).all()


async def setup(
    engine, url, *, capacity=16, sessions=16, epoch=1, install=True, roles=None
):
    if install:
        async with engine.connect() as conn:
            old = (
                await conn.execute(
                    text("SELECT to_regnamespace('provider_observation') IS NOT NULL")
                )
            ).scalar_one()
        if old:
            # Owned disposable database only; exact narrow revert, not CASCADE.
            await apply(engine, _REVERT)
        await apply(engine, _SCHEMA)
    binding = Binding(uuid4(), epoch, _RELEASE)
    if roles is None:
        roles = tuple(f"obs_fixture_{uuid4().hex[:12]}" for _ in range(4))
        password = uuid4().hex
        async with engine.begin() as conn:
            for role in roles:
                await conn.exec_driver_sql(
                    f"CREATE ROLE {role} LOGIN PASSWORD '{password}'"
                )
                await conn.exec_driver_sql(
                    f"GRANT USAGE ON SCHEMA provider_observation TO {role}"
                )
            writer, reader, pruner, impostor = roles
            await conn.exec_driver_sql(
                f"GRANT EXECUTE ON FUNCTION provider_observation.offer({_SIG}) TO {writer}"
            )
            await conn.exec_driver_sql(
                f"GRANT SELECT ON provider_observation.operator_entries TO {reader}"
            )
            await conn.exec_driver_sql(
                f"GRANT EXECUTE ON FUNCTION provider_observation.trim(uuid,integer) TO {pruner}"
            )
            await conn.exec_driver_sql(f"GRANT {writer} TO {impostor}")
        role_urls = tuple(url.set(username=role, password=password) for role in roles)
    else:
        role_urls, roles = roles, tuple(x.username for x in roles)
        writer, reader, pruner, _ = roles
    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
            INSERT INTO provider_observation.scope
              (scope_id,epoch,writer,reader,pruner,release_sha,enabled,max_rows,max_sessions)
            VALUES (:scope,:epoch,:writer,:reader,:pruner,:sha,true,:maxrows,:sessions)
        """
            ),
            dict(
                scope=binding.scope,
                epoch=binding.epoch,
                writer=writer,
                reader=reader,
                pruner=pruner,
                sha=_RELEASE,
                maxrows=capacity,
                sessions=sessions,
            ),
        )
    return binding, role_urls


def record(binding, count=1):
    channel = event_channel(binding, n=count)
    raw, gaps = channel.drain()
    assert gaps == 0
    decoded = tuple(_decode(item, channel.storage_scope, binding) for item in raw)
    assert all(decoded)
    return decoded


async def business_snapshot(engine):
    """Fixture-only digests of every application table and binding ACL/DDL."""
    async with engine.connect() as conn:
        relations = (
            await conn.execute(
                text(
                    """
            SELECT n.nspname,c.relname,c.relkind,COALESCE(c.relacl::text,''),c.relowner::regrole::text,
                   COALESCE(pg_get_viewdef(c.oid,true),'')
            FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
            WHERE n.nspname IN ('publication_f6','modelscope_durable')
            ORDER BY n.nspname,c.relname
        """
                )
            )
        ).all()
        constraints = (
            await conn.execute(
                text(
                    """
            SELECT n.nspname,c.conname,pg_get_constraintdef(c.oid,true)
            FROM pg_constraint c JOIN pg_namespace n ON c.connamespace=n.oid
            WHERE n.nspname IN ('publication_f6','modelscope_durable')
            ORDER BY n.nspname,c.conname
        """
                )
            )
        ).all()
        triggers = (
            await conn.execute(
                text(
                    """
            SELECT n.nspname,t.tgname,pg_get_triggerdef(t.oid,true)
            FROM pg_trigger t JOIN pg_class c ON t.tgrelid=c.oid
            JOIN pg_namespace n ON c.relnamespace=n.oid
            WHERE NOT t.tgisinternal AND n.nspname IN ('publication_f6','modelscope_durable')
            ORDER BY n.nspname,t.tgname
        """
                )
            )
        ).all()
        rows = []
        for schema, table, kind, *_ in relations:
            if kind == "r":
                assert schema in {"publication_f6", "modelscope_durable"}
                assert table.isascii() and all(
                    c.islower() or c == "_" or c.isdigit() for c in table
                )
                count, digest = (
                    await conn.exec_driver_sql(
                        f"""
                    SELECT count(*),encode(sha256(convert_to(
                        coalesce(string_agg(to_jsonb(t)::text,chr(10) ORDER BY to_jsonb(t)::text),''),
                        'UTF8')),'hex') FROM {schema}.{table} AS t
                """
                    )
                ).one()
                rows.append((schema, table, count, digest))
    return hashlib.sha256(
        repr((relations, constraints, triggers, rows)).encode()
    ).hexdigest()


@pytest.mark.asyncio
async def test_populated_migration_and_restrict_revert_preserve_authority(cluster):
    from f6_tests.test_modelscope_ranked_durable import ranked

    engine, (model_op,) = await ranked(cluster)
    try:
        # FIRST provider operation: existing historical accepted ranked state.
        from f6_tests.test_modelscope_ranked_durable import PROMPT, provider, wire

        _, _, factory = wire()
        assert (
            await generator().generate_ranked_images(
                PROMPT, dispatch=model_op, provider=provider(engine, factory)
            )
        ).ready
        async with engine.begin() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(
                "DROP SCHEMA IF EXISTS publication_f6 CASCADE"
            )
            await raw.driver_connection.execute(
                Path("app/publication_queue/schema.sql").read_text()
            )
            await conn.execute(
                text("INSERT INTO publication_f6.free_policy VALUES ('fixture', 5)")
            )
            await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.target(name,epoch,free_account,free_model,wall_group_id)
                VALUES ('fixture-publication',1,'fixture','synthetic',1)
            """
                )
            )
            for serial, state in enumerate(_STATES, 1):
                await conn.execute(
                    text(
                        """
                WITH v AS (SELECT clock_timestamp()+make_interval(mins=>:i) AS at,
                    ARRAY[decode('01','hex'),decode('02','hex'),decode('03','hex'),decode('04','hex')] AS f)
                INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,caption,frames,frame_hashes,
                    wall_group_id,accepted_at,post_id)
                SELECT 'fixture-publication',at,at-interval '10 minutes',at+interval '2 minutes',:state,
                    'synthetic-only-private-body',f,
                    ARRAY[encode(sha256(f[1]),'hex'),encode(sha256(f[2]),'hex'),
                          encode(sha256(f[3]),'hex'),encode(sha256(f[4]),'hex')],
                    1,at,:i FROM v
                """
                    ),
                    dict(i=serial, state=state),
                )
            await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.event(target,due,at,kind)
                SELECT target,due,due,'scheduled' FROM publication_f6.appointment
            """
                )
            )
        before = await business_snapshot(engine)
        binding, urls = await setup(engine, cluster[0])
        store = Store.open(urls[0], binding)
        try:
            assert await store._append(record(binding)) == ("accepted",)
        finally:
            await store.close()
        assert await business_snapshot(engine) == before
        # A foreign dependency may not be dropped by revert.
        async with engine.begin() as conn:
            await conn.exec_driver_sql(
                "CREATE VIEW public.obs_fixture_external_dependency AS "
                "SELECT seq FROM provider_observation.operator_entries"
            )
        with pytest.raises(Exception) as failed_revert:
            await apply(engine, _REVERT)
        assert getattr(failed_revert.value, "sqlstate", None) == "2BP01"
        assert await business_snapshot(engine) == before
        async with engine.begin() as conn:
            await conn.exec_driver_sql(
                "DROP VIEW public.obs_fixture_external_dependency"
            )
        await apply(engine, _REVERT)
        assert await business_snapshot(engine) == before
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_exact_login_acl_epoch_caps_and_cross_scope(cluster):
    engine = await existing_provider(cluster)
    try:
        binding, urls = await setup(engine, cluster[0], capacity=2, sessions=1)
        other, other_urls = await setup(engine, cluster[0], install=False, epoch=2)
        writer, reader = Store.open(urls[0], binding), create_async_engine(
            urls[1], hide_parameters=True
        )
        cross = Store.open(urls[0], Binding(binding.scope, 2, _RELEASE))
        inherited = Store.open(urls[3], binding)
        other_writer = Store.open(other_urls[0], other)
        wrong_target = Store.open(urls[0], other)
        pruner = create_async_engine(urls[2], hide_parameters=True)
        try:
            first, second, third = record(binding, 3)
            assert await writer._append((first, second, third)) == (
                "accepted",
                "accepted",
                "capacity",
            )
            assert await writer._append((first,)) == ("duplicate",)
            assert await cross._append((first,)) == ("denied",)
            assert await inherited._append((first,)) == ("denied",)
            victim = record(other)
            assert await other_writer._append(victim) == ("accepted",)
            assert await wrong_target._append(victim) == ("denied",)
            assert (
                len(await latest(reader, binding)) == 2
                and await latest(reader, other) == []
            )
            for statement in (
                "SELECT * FROM provider_observation.entry",
                "UPDATE provider_observation.entry SET stage='submit'",
                "DELETE FROM provider_observation.entry",
                "SELECT * FROM modelscope_durable.budget",
            ):
                async with writer._engine.connect() as conn:
                    with pytest.raises(DBAPIError):
                        await conn.exec_driver_sql(statement)
            async with reader.connect() as conn:
                with pytest.raises(DBAPIError):
                    await conn.exec_driver_sql(
                        "SELECT * FROM provider_observation.scope"
                    )
            async with pruner.connect() as conn:
                assert (
                    await conn.execute(
                        text("SELECT provider_observation.trim(:scope,:epoch)"),
                        dict(scope=binding.scope, epoch=2),
                    )
                ).scalar_one() == 0
        finally:
            await writer.close()
            await cross.close()
            await inherited.close()
            await other_writer.close()
            await wrong_target.close()
            await reader.dispose()
            await pruner.dispose()
        await apply(engine, _REVERT)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_exact_replay_pruning_keeps_watermark_and_clock_sessions(cluster):
    from dataclasses import replace

    engine = await existing_provider(cluster)
    try:
        binding, urls = await setup(engine, cluster[0], capacity=4, sessions=2)
        writer = Store.open(urls[0], binding)
        reader, pruner = (
            create_async_engine(url, hide_parameters=True) for url in urls[1:3]
        )
        try:
            first, second, third = record(binding, 3)
            # A device wall clock can move backward without rewriting history or changing received order.
            second = replace(second, utc=first.utc - 500)
            assert await writer._append((first, second)) == ("accepted", "accepted")
            assert await writer._append((replace(first, utc=first.utc + 1),)) == (
                "conflict",
            )
            assert await writer._append(
                (replace(first, seq=1, session=uuid4(), elapsed=None),)
            ) == ("accepted",)
            assert await writer._append((replace(first, session=uuid4()),)) == (
                "capacity",
            )
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE provider_observation.entry SET received=clock_timestamp()-interval '8 days'"
                    )
                )
            async with pruner.begin() as conn:
                assert (
                    await conn.execute(
                        text("SELECT provider_observation.trim(:scope,:epoch)"),
                        dict(scope=binding.scope, epoch=binding.epoch),
                    )
                ).scalar_one() == 3
            assert not await latest(reader, binding)
            assert await writer._append((first, second, third)) == (
                "stale",
                "stale",
                "accepted",
            )
            assert len(await latest(reader, binding)) == 1
        finally:
            await writer.close()
            await reader.dispose()
            await pruner.dispose()
        await apply(engine, _REVERT)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_detached_lane_ack_retry_loss_and_protected_parameters(
    cluster, monkeypatch
):
    engine = await existing_provider(cluster)
    try:
        binding, urls = await setup(engine, cluster[0])
        writer = Store.open(urls[0], binding)
        reader = create_async_engine(urls[1], hide_parameters=True)
        try:
            clock = [1.0]
            lane = Lane(writer, binding, capacity=2, batch=3, clock=lambda: clock[0])
            assert lane.capture(event_channel(binding, n=4)) == 2
            original = writer._append
            attempted = []

            async def lost_once(entries):
                attempted.append(entries)
                statuses = await original(entries)
                if len(attempted) == 1:
                    assert statuses == ("accepted", "accepted", "accepted")
                    raise OSError(
                        "synthetic transport loss after successful telemetry commit"
                    )
                assert statuses == ("duplicate", "duplicate", "duplicate")
                return statuses

            monkeypatch.setattr(writer, "_append", lost_once)
            assert await lane.flush_once() == "observation_unknown"
            assert len(await latest(reader, binding)) == 3
            assert await lane.flush_once() == "idle"
            clock[0] += 1
            assert await lane.flush_once() == "observations_flushed"
            assert attempted[0] == attempted[1]
            rows = await latest(reader, binding)
            assert sorted((item[1], item[3]) for item in rows) == [
                ("gap", 2),
                ("started", None),
                ("started", None),
            ]
            assert lane.pending_summary() == (0, 0, 0)
            assert (
                not writer._engine.echo and writer._engine.sync_engine.hide_parameters
            )
        finally:
            await writer.close()
            await reader.dispose()
        await apply(engine, _REVERT)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_optional_lane_cancelled_sink_has_bounded_inflight_and_retains_batch(
    cluster, monkeypatch
):
    engine = await existing_provider(cluster)
    try:
        binding, urls = await setup(engine, cluster[0])
        writer = Store.open(urls[0], binding)
        try:
            clock, entered, release = [1.0], asyncio.Event(), asyncio.Event()
            lane = Lane(writer, binding, capacity=2, batch=2, clock=lambda: clock[0])
            assert lane.capture(event_channel(binding, n=2)) == 2
            original = writer._append
            calls = []

            async def blocked(entries):
                calls.append(entries)
                if len(calls) == 1:
                    entered.set()
                    await release.wait()
                return await original(entries)

            monkeypatch.setattr(writer, "_append", blocked)
            pending = asyncio.create_task(lane.flush_once())
            await asyncio.wait_for(entered.wait(), 1)
            clock[0] += 1
            assert lane.capture(event_channel(binding, n=3)) == 2
            assert lane.pending_summary() == (2, 2, 1)
            assert await lane.flush_once() == "idle"
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert await lane.flush_once() == "observations_flushed"
            assert calls[0] == calls[1]
        finally:
            await writer.close()
        await apply(engine, _REVERT)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_matching_source_writes_once_and_other_scope_neither_drains_nor_writes(
    cluster,
):
    engine = await existing_provider(cluster)
    try:
        left, urls_a = await setup(engine, cluster[0])
        right, urls_b = await setup(engine, cluster[0], install=False)
        assert left.scope != right.scope and (left.epoch, left.release, left.oci) == (
            right.epoch,
            right.release,
            right.oci,
        )
        a, b = Store.open(urls_a[0], left), Store.open(urls_b[0], right)
        read_a, read_b = (
            create_async_engine(url, hide_parameters=True)
            for url in (urls_a[1], urls_b[1])
        )
        attempts = []

        @event.listens_for(b._engine.sync_engine, "before_cursor_execute")
        def count_wrong_sql(*args):
            attempts.append(1)

        try:
            channel = event_channel(left)
            rhs, lhs = Lane(b, right), Lane(a, left)
            assert rhs.capture(channel) == 0 and await rhs.flush_once() == "idle"
            assert await b._append(record(left)) == ("denied",) and not attempts
            assert (
                lhs.capture(channel) == 1
                and await lhs.flush_once() == "observations_flushed"
            )
            assert len(await latest(read_a, left)) == 1
            assert await latest(read_b, right) == []
            assert channel.drain() == ((), 0)
        finally:
            await a.close()
            await b.close()
            await read_a.dispose()
            await read_b.dispose()
        await apply(engine, _REVERT)
    finally:
        await engine.dispose()
