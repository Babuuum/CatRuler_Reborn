"""Branch-local OBS A/B PostgreSQL proof. No provider and no domain send."""

import asyncio
import hashlib
import re
import socket
from contextlib import asynccontextmanager
from pathlib import Path
from secrets import token_hex
from uuid import uuid4

import pytest
from asyncpg import exceptions as pg
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.generation import observation as codec
from app.publication_queue import observation_lane as sidecar
from f6_tests.test_vk_durable import cluster as source_cluster
from f6_tests.test_vk_durable import scenario

cluster = source_cluster
ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "deploy/catruler-queue/observation"
SIG = (
    "uuid,integer,uuid,bigint,bigint,bigint,uuid,uuid,uuid,smallint,"
    "smallint,text,text,text,text,text,text,text,smallint,integer,text,text"
)
SHA = "1" * 40
OCI = "sha256:" + "2" * 64
CANARY = "PRIVATE pilot OBS invalid route/password/payload"
_I = int
_S = str


@asynccontextmanager
async def owned(cluster_config):
    url, marker = cluster_config
    # This dedicated test mode is only eligible on the existing owned runner's
    # rootless loopback fixture; no DSN/ambient or Unix local fallback here.
    assert (
        url.host == "127.0.0.1"
        and type(url.port) is _I
        and 1024 <= url.port <= 65535
        and url.database == "vk_test"
        and url.username == "vk_owner"
        and type(marker) is _S
        and re.fullmatch(r"[a-f0-9]{48}", marker)
    )
    allowed = (url.host, url.port)
    old = socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo

    def guard(entry):
        def restricted(sock, address):
            assert address == allowed
            return entry(sock, address)

        return restricted

    def dns(host, port, *a, **kw):
        assert (host, int(port)) == allowed
        return old[2](host, port, *a, **kw)

    socket.socket.connect, socket.socket.connect_ex = guard(old[0]), guard(old[1])
    socket.getaddrinfo = dns
    engine = create_async_engine(url, hide_parameters=True, connect_args={"timeout": 3})
    try:
        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        """
                        SELECT current_user,session_user,current_database(),
                            current_setting('server_version_num')::int / 10000,
                            shobj_description(d.oid,'pg_database')
                        FROM pg_database d WHERE d.datname=current_database()
                    """
                    )
                )
            ).one()
            assert tuple(row) == ("vk_owner", "vk_owner", "vk_test", 16, marker)
        yield engine, url
    finally:
        try:
            await engine.dispose()
        finally:
            socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo = old


async def apply(engine, path):
    async with engine.connect() as conn:
        raw = await conn.get_raw_connection()
        driver = raw.driver_connection
        try:
            await driver.execute(path.read_text())
        except Exception:
            await driver.execute("ROLLBACK")
            raise


async def one(engine, query, **params):
    async with engine.connect() as conn:
        return (await conn.execute(text(query), params)).scalar_one()


async def migration_exists(engine):
    return await one(engine, "SELECT to_regnamespace('pilot_observation') IS NOT NULL")


async def snapshot(engine):
    digest = hashlib.sha256()
    async with engine.connect() as conn:
        relations = (
            await conn.execute(
                text(
                    """
                SELECT c.relname,c.relacl::text,c.relkind::text
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='publication_f6' ORDER BY c.relname
                """
                )
            )
        ).all()
        functions = (
            await conn.execute(
                text(
                    """
                SELECT p.proname,p.proacl::text,pg_get_functiondef(p.oid)
                FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
                WHERE n.nspname='publication_f6' ORDER BY p.proname,p.oid
                """
                )
            )
        ).all()
        digest.update(repr((relations, functions)).encode())
        for table, _, kind in relations:
            if kind not in ("r", "p"):
                continue
            assert re.fullmatch(r"[a-z0-9_]+", table)
            data = (
                (
                    await conn.execute(
                        text(
                            f"SELECT row_to_json(t)::text FROM publication_f6.{table} t"
                        )
                    )
                )
                .scalars()
                .all()
            )
            digest.update(repr((table, sorted(data))).encode())
    return digest.hexdigest()


def binding(epoch=5, oci=None):
    return sidecar.Binding(uuid4(), epoch, SHA, oci)


def evidence(bind, *, scope=None, count=1, mode=None):
    source = codec.StorageScope(bind.scope if scope is None else scope, bind.epoch)
    channel = codec.Channel(bind.release, installed_oci=bind.oci, storage_scope=source)
    active = codec.Scope(
        uuid4(), bind.epoch, occurrence=uuid4(), attempt=uuid4(), frame=1
    )
    view = codec.Observer(
        channel, active, codec.Route.CF_IMAGE, codec.Model.CF_IMAGE, mode
    )
    for _ in range(count):
        codec.emit(view, codec.Stage.FORMAT, codec.Signal.PROOF_CHECKED)
    return channel


def encoded(bind, *, count=1):
    channel = evidence(bind, count=count)
    raw, drops = channel.drain()
    assert not drops
    rows = tuple(sidecar._decode(row, channel.storage_scope, bind) for row in raw)
    assert all(type(row) is sidecar._Record for row in rows)
    return rows


@asynccontextmanager
async def roles(engine, url):
    suffix = token_hex(4)
    names = {
        role: f"obs_{role}_{suffix}"
        for role in ("writer", "reader", "pruner", "impostor", "other")
    }
    keys = {role: token_hex(24) for role in names}
    engines = {}
    async with engine.begin() as conn:
        for role, name in names.items():
            await conn.exec_driver_sql(
                f"CREATE ROLE {name} LOGIN PASSWORD '{keys[role]}'"
            )
        for role in ("writer", "reader", "pruner", "other"):
            await conn.exec_driver_sql(
                f"GRANT USAGE ON SCHEMA pilot_observation TO {names[role]}"
            )
        await conn.exec_driver_sql(
            f"GRANT EXECUTE ON FUNCTION pilot_observation.offer({SIG}) TO {names['writer']}"
        )
        await conn.exec_driver_sql(
            f"GRANT SELECT ON pilot_observation.operator_entries TO {names['reader']}"
        )
        await conn.exec_driver_sql(
            f"GRANT SELECT ON pilot_observation.operator_entries TO {names['other']}"
        )
        await conn.exec_driver_sql(
            f"GRANT EXECUTE ON FUNCTION pilot_observation.trim(uuid,integer) TO {names['pruner']}"
        )
        await conn.exec_driver_sql(f"GRANT {names['writer']} TO {names['impostor']}")
    try:
        for role, name in names.items():
            engines[role] = create_async_engine(
                url.set(username=name, password=keys[role]),
                hide_parameters=True,
                echo=False,
                pool_size=1,
                max_overflow=0,
                connect_args={"timeout": 3},
            )
            assert await one(engines[role], "SELECT session_user::text") == name
        yield names, engines
    finally:
        for local in engines.values():
            await local.dispose()
        async with engine.begin() as conn:
            # Drop only fixture-created synthetic dependencies and roles.
            if (
                await conn.execute(
                    text("SELECT to_regnamespace('pilot_observation') IS NOT NULL")
                )
            ).scalar_one():
                await conn.execute(text("DELETE FROM pilot_observation.entry"))
                await conn.execute(text("DELETE FROM pilot_observation.watermark"))
                await conn.execute(text("DELETE FROM pilot_observation.scope"))
            for name in names.values():
                await conn.exec_driver_sql(f"DROP OWNED BY {name}")
            for name in reversed(tuple(names.values())):
                await conn.exec_driver_sql(f"DROP ROLE {name}")


async def register(
    engine, names, bind, *, enabled=True, rows=8, sessions=4, real=False
):
    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
            INSERT INTO pilot_observation.scope
            (scope_id,epoch,writer,reader,pruner,release_sha,installed_oci,allow_real,enabled,max_rows,max_sessions)
            VALUES (:scope,:epoch,:writer,:reader,:pruner,:release,:oci,:real,:enabled,:rows,:sessions)
            """
            ),
            dict(
                scope=bind.scope,
                epoch=bind.epoch,
                release=bind.release,
                oci=bind.oci,
                enabled=enabled,
                rows=rows,
                sessions=sessions,
                real=real,
                **{role: names[role] for role in ("writer", "reader", "pruner")},
            ),
        )


@pytest.mark.parametrize("populated", [False, True])
def test_additive_schema_restrict_revert_and_current_domain_snapshot(
    cluster, populated
):  # noqa: F811
    async def verify():
        async with owned(cluster) as (engine, _url):
            before = await snapshot(engine)
            if populated:
                assert (
                    await one(engine, "SELECT count(*) FROM publication_f6.appointment")
                    > 0
                )
            else:
                assert await one(
                    engine, "SELECT to_regnamespace('publication_f6') IS NULL"
                )
            await apply(engine, SQL / "schema.sql")
            try:
                assert (
                    await migration_exists(engine) and await snapshot(engine) == before
                )
                async with engine.begin() as conn:
                    await conn.execute(
                        text(
                            """
                    CREATE VIEW public.pilot_obs_test_dependency AS
                    SELECT scope_id FROM pilot_observation.operator_entries
                    """
                        )
                    )
                try:
                    with pytest.raises(pg.DependentObjectsStillExistError) as rejected:
                        await apply(engine, SQL / "revert.sql")
                    assert rejected.type is pg.DependentObjectsStillExistError
                    assert (
                        await migration_exists(engine)
                        and await snapshot(engine) == before
                    )
                finally:
                    async with engine.begin() as conn:
                        await conn.execute(
                            text("DROP VIEW public.pilot_obs_test_dependency")
                        )
            finally:
                await apply(engine, SQL / "revert.sql")
            assert (
                not await migration_exists(engine) and await snapshot(engine) == before
            )

    if populated:

        async def run(_):
            await verify()

        asyncio.run(scenario(cluster, run))
    else:
        asyncio.run(verify())


def test_named_default_privilege_aborts_atomic_install(cluster):  # noqa: F811
    async def run():
        async with owned(cluster) as (engine, _url):
            name = "obs_default_" + token_hex(4)
            before = await snapshot(engine)
            async with engine.begin() as conn:
                await conn.exec_driver_sql(f"CREATE ROLE {name} NOLOGIN")
                await conn.exec_driver_sql(
                    f"ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO {name}"
                )
            try:
                with pytest.raises(pg.RaiseError) as rejected:
                    await apply(engine, SQL / "schema.sql")
                assert rejected.type is pg.RaiseError
                assert (
                    not await migration_exists(engine)
                    and await snapshot(engine) == before
                )
            finally:
                async with engine.begin() as conn:
                    await conn.exec_driver_sql(
                        f"ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM {name}"
                    )
                    await conn.exec_driver_sql(f"DROP ROLE {name}")

    asyncio.run(run())


def test_effective_role_isolation_source_epoch_and_optional_real_policy(
    cluster,
):  # noqa: F811
    async def run():
        async with owned(cluster) as (engine, url):
            before = await snapshot(engine)
            await apply(engine, SQL / "schema.sql")
            try:
                async with roles(engine, url) as (names, db):
                    arm = binding(oci=OCI)
                    same = sidecar.Binding(
                        arm.scope, arm.epoch + 1, arm.release, arm.oci
                    )
                    await register(engine, names, arm)
                    with pytest.raises(DBAPIError):
                        await register(
                            engine, names, same
                        )  # two enabled epochs impossible
                    await register(engine, names, same, enabled=False)
                    entries = encoded(arm)
                    writer = sidecar.Store(db["writer"], arm)
                    assert await writer._append(entries) == ("accepted",)
                    assert await sidecar.Store(db["impostor"], arm)._append(
                        entries
                    ) == ("denied",)
                    async with db["impostor"].begin() as impersonation:
                        await impersonation.exec_driver_sql(
                            f"SET LOCAL ROLE {names['writer']}"
                        )
                        assert (
                            await impersonation.execute(
                                sidecar._INSERT, entries[0].params()
                            )
                        ).scalar_one() == "denied"
                    assert (
                        await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )
                        == 1
                    )
                    for actor, query in (
                        ("reader", "SELECT count(*) FROM pilot_observation.entry"),
                        ("writer", "SELECT count(*) FROM pilot_observation.scope"),
                        ("writer", "UPDATE pilot_observation.entry SET utc_ms=1"),
                        (
                            "reader",
                            "SELECT pilot_observation.trim(gen_random_uuid(),1)",
                        ),
                        (
                            "pruner",
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        ),
                        ("writer", "SELECT count(*) FROM publication_f6.appointment"),
                    ):
                        with pytest.raises(DBAPIError):
                            await one(db[actor], query)
                    bound_real = sidecar.Lane(writer, arm)
                    assert (
                        bound_real.capture(evidence(arm, mode=codec.Mode.RUNTIME_REAL))
                        == 1
                    )
                    assert await bound_real.flush_once() == "observations_flushed"
                    assert bound_real.pending_summary() == (0, 0, 1)
                    assert (
                        await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )
                        == 1
                    )
                    async with engine.begin() as conn:
                        for epoch, enabled in ((arm.epoch, False), (same.epoch, True)):
                            await conn.execute(
                                text(
                                    "UPDATE pilot_observation.scope SET enabled=:enabled WHERE scope_id=:scope AND epoch=:epoch"
                                ),
                                dict(enabled=enabled, scope=arm.scope, epoch=epoch),
                            )
                    assert await writer._append(entries) == ("denied",)
                    assert (
                        await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )
                        == 0
                    )
                    assert await sidecar.Store(db["writer"], same)._append(
                        encoded(same)
                    ) == ("accepted",)
                    assert await snapshot(engine) == before
            finally:
                await apply(engine, SQL / "revert.sql")

    async def checked(_):
        await run()

    asyncio.run(scenario(cluster, checked))


def test_two_legitimate_same_epoch_scopes_never_relabel_or_drain(cluster):  # noqa: F811
    async def run():
        async with owned(cluster) as (engine, url):
            await apply(engine, SQL / "schema.sql")
            try:
                async with roles(engine, url) as (names, db):
                    a, b = binding(), binding()
                    await register(engine, names, a, rows=1, sessions=1)
                    names_b = dict(names, reader=names["other"])
                    await register(engine, names_b, b, rows=1, sessions=1)
                    ch_a, ch_b = evidence(a), evidence(b)
                    st_a, st_b = sidecar.Store(db["writer"], a), sidecar.Store(
                        db["writer"], b
                    )
                    lane_a, lane_b = sidecar.Lane(st_a, a), sidecar.Lane(st_b, b)
                    assert lane_b.capture(ch_a) == 0 and lane_a.capture(ch_b) == 0
                    assert (
                        await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )
                        == 0
                    )
                    assert lane_a.capture(ch_a) == 1 and lane_b.capture(ch_b) == 1
                    assert (
                        await lane_a.flush_once()
                        == await lane_b.flush_once()
                        == "observations_flushed"
                    )
                    assert await st_a._append(encoded(b)) == ("denied",)
                    assert await st_b._append(encoded(a)) == ("denied",)
                    assert await st_a._append(encoded(a)) == ("capacity",)
                    for role in ("reader", "other"):
                        assert (
                            await one(
                                db[role],
                                "SELECT count(*) FROM pilot_observation.operator_entries",
                            )
                            == 1
                        )
                    assert (
                        await one(
                            engine, "SELECT count(*) FROM pilot_observation.entry"
                        )
                        == 2
                    )
            finally:
                await apply(engine, SQL / "revert.sql")

    asyncio.run(run())


def test_actual_commit_then_ack_loss_same_ids_and_pruned_no_replay(
    cluster, monkeypatch
):  # noqa: F811
    async def run():
        async with owned(cluster) as (engine, url):
            await apply(engine, SQL / "schema.sql")
            try:
                async with roles(engine, url) as (names, db):
                    subject = binding()
                    await register(engine, names, subject)
                    writer = sidecar.Store(db["writer"], subject)
                    clock = [1.0]
                    lane = sidecar.Lane(writer, subject, clock=lambda: clock[0])
                    assert lane.capture(evidence(subject)) == 1
                    calls, native = [], sidecar.Store._append

                    async def lost_then_repeat(store, records):
                        outcome = await native(store, records)
                        calls.append((records, outcome))
                        if len(calls) == 1:
                            assert outcome == ("accepted",)
                            raise TimeoutError(CANARY)
                        return outcome

                    with monkeypatch.context() as patch:
                        patch.setattr(sidecar.Store, "_append", lost_then_repeat)
                        assert await lane.flush_once() == "observation_unknown"
                        assert (
                            await one(
                                db["reader"],
                                "SELECT count(*) FROM pilot_observation.operator_entries",
                            )
                            == 1
                        )
                        assert lane.pending_summary() == (0, 1, 0)
                        clock[0] += 1
                        assert await lane.flush_once() == "observations_flushed"
                    assert calls[0][0] is calls[1][0] and calls[1][1] == ("duplicate",)
                    rows = calls[0][0]
                    from dataclasses import replace

                    assert await writer._append(
                        (replace(rows[0], utc=rows[0].utc + 1),)
                    ) == ("conflict",)
                    async with engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE pilot_observation.entry SET received=clock_timestamp()-interval '8 days'"
                            )
                        )

                    async def retained_state():
                        async with engine.connect() as observer:
                            result = await observer.execute(
                                text(
                                    """
                                SELECT s.scope_id,s.epoch,w.session_id,w.max_seq,s.live_rows
                                FROM pilot_observation.scope s
                                JOIN pilot_observation.watermark w USING(scope_id,epoch)
                                WHERE s.scope_id=:scope AND s.epoch=:epoch
                                """
                                ),
                                dict(scope=subject.scope, epoch=subject.epoch),
                            )
                            return tuple(result.one())

                    async def visible():
                        return await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )

                    watermark = (
                        subject.scope,
                        subject.epoch,
                        rows[0].session,
                        rows[0].seq,
                    )
                    assert await retained_state() == (*watermark, 1)
                    assert await visible() == 1
                    trim = text("SELECT pilot_observation.trim(:scope,:epoch)")
                    params = dict(scope=subject.scope, epoch=subject.epoch)
                    # A returned count does not prove a committed deletion.
                    async with db["pruner"].connect() as pruner:
                        assert (await pruner.execute(trim, params)).scalar_one() == 1
                    assert await visible() == 1
                    assert await retained_state() == (*watermark, 1)
                    assert await writer._append(rows) == ("duplicate",)

                    async with db["pruner"].begin() as pruner:
                        assert (await pruner.execute(trim, params)).scalar_one() == 1
                    assert await visible() == 0
                    assert await retained_state() == (*watermark, 0)
                    assert await writer._append(rows) == ("stale",)
                    assert await visible() == 0
                    assert await retained_state() == (*watermark, 0)
            finally:
                await apply(engine, SQL / "revert.sql")

    asyncio.run(run())


def test_actual_sidecar_lock_timeout_and_cancel_keep_bounded_pending(
    cluster, monkeypatch
):  # noqa: F811
    async def run():
        async with owned(cluster) as (engine, url):
            await apply(engine, SQL / "schema.sql")
            try:
                async with roles(engine, url) as (names, db):
                    subject = binding()
                    await register(engine, names, subject)
                    clock = [1.0]
                    writer = sidecar.Store(db["writer"], subject)
                    lane = sidecar.Lane(
                        writer, subject, capacity=2, batch=1, clock=lambda: clock[0]
                    )
                    assert lane.capture(evidence(subject, count=3)) == 2
                    async with engine.begin() as conn:
                        await conn.execute(
                            text(
                                "SELECT scope_id FROM pilot_observation.scope FOR UPDATE"
                            )
                        )
                        assert await lane.flush_once() == "observation_unknown"
                        assert lane.pending_summary() == (1, 1, 1)
                        assert await lane.flush_once() == "idle"
                    clock[0] += 1
                    assert await lane.flush_once() == "observations_flushed"
                    assert (
                        await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )
                        == 1
                    )
                    clock[0] += 1
                    entered = asyncio.Event()
                    release = asyncio.Event()

                    async def stalled(_store, _rows):
                        entered.set()
                        await release.wait()

                    with monkeypatch.context() as patch:
                        patch.setattr(sidecar.Store, "_append", stalled)
                        task = asyncio.create_task(lane.flush_once())
                        await asyncio.wait_for(entered.wait(), timeout=3)
                        assert await lane.flush_once() == "idle"
                        task.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await task
                        assert lane.pending_summary() == (0, 1, 1)
                    clock[0] += 1
                    assert await lane.flush_once() == "observations_flushed"
                    assert (
                        await one(
                            db["reader"],
                            "SELECT count(*) FROM pilot_observation.operator_entries",
                        )
                        == 2
                    )
            finally:
                await apply(engine, SQL / "revert.sql")

    asyncio.run(run())
