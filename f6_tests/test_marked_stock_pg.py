"""S2–S8 committed evidence on an isolated PG16 Unix socket fixture."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.posters.poster import Platform, VKAdapter
from app.publication_queue.domain import Evidence, digest
from app.publication_queue.generation_adapter import (
    GenerationObservation,
    Recipe,
    image_fingerprint,
)
from app.publication_queue.prep_worker import PrepBlockedError
from app.publication_queue.repository import Queue
from app.publication_queue.runtime_vk import BoundVKTransport, WallRead
from app.publication_queue.stock_authority import (
    StockPermit,
    canonical,
    grant_fields,
    request_profile,
)
from app.publication_queue.stock_repository import StockAttempt, StockRepository
from app.publication_queue.vk_queue import (
    VKQueue,
    retention_catalog_sha,
    retention_identity_ready,
)
from app.publication_queue.vk_worker import VKWorker
from f6_tests.test_marked_stock_scheduler import ACCOUNT, frame, stock_spec
from f6_tests.test_vk_durable import cluster  # noqa: F401
from tools import catruler_photo_retention as photo_retention
from tools.catruler_queue_install import Plan, materialize

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "deploy/catruler-queue/stock-image-attempt-v1.sql"
SCHEMA = ROOT / "app/publication_queue/schema.sql"
CAPTION = "Кот выбирает маршрут.".encode()
GRANT = "d" * 64
PLANNER_LIMITS = text(
    "SELECT current_setting('join_collapse_limit'), "
    "current_setting('from_collapse_limit')"
)


@pytest.fixture
def local_cluster(request):
    if any(
        key in os.environ
        for key in ("VK_FIXTURE_PORT", "VK_FIXTURE_PASSWORD", "VK_FIXTURE_MARKER")
    ):
        pytest.fail("marked tests require F6_PG16_BIN and a private Unix socket")
    url, marker = request.getfixturevalue("cluster")
    assert marker is None and url.host is None and url.query["host"].startswith("/tmp/")
    return url


async def script(conn, sql):
    raw = await conn.get_raw_connection()
    await raw.driver_connection.execute(sql)


@asynccontextmanager
async def database(
    url,
    *,
    fresh=True,
    install_stock=True,
    continuation_installed=True,
    daily_installed=True,
    ready_transfer_installed=False,
    accepted_incident_installed=False,
):
    def engine(role):
        return create_async_engine(
            url.set(username=role),
            hide_parameters=True,
            connect_args={"ssl": False, "timeout": 3, "password": ""},
        )

    owner, worker, observer = (
        engine(role) for role in ("vk_owner", "catruler_queue_worker", "stock_observer")
    )
    try:
        ddl = SQL.read_text()
        schema, daily = SCHEMA.read_text().split(
            "\n-- BEGIN MARKED QUARANTINE V2 CANDIDATE", 1
        )
        daily = "\n-- BEGIN MARKED QUARANTINE V2 CANDIDATE" + daily
        ready_marker = "\n-- BEGIN STOCK READY TRANSFER V1"
        daily, ready = daily.split(ready_marker, 1)
        ready = ready_marker + ready
        incident_marker = "\n-- BEGIN ACCEPTED INCIDENT ARCHIVE V1"
        ready, incident = ready.split(incident_marker, 1)
        incident = incident_marker + incident
        # The v3 migration is exercised explicitly against a populated v2
        # database. Existing fixture lanes keep their original schema version.
        unstarted_marker = "\n-- BEGIN STOCK UNSTARTED REGRANT V3"
        incident, _ = incident.split(unstarted_marker, 1)
        assert not accepted_incident_installed or ready_transfer_installed
        if accepted_incident_installed:
            ready += incident
        migration = (SQL.parent / "stock-allowance-continuation-v1.sql").read_text()
        start = "\n-- BEGIN STOCK CONTINUATION V1"
        end = "-- END STOCK CONTINUATION V1\n"
        continuation = start + migration.split(start)[1].split(end)[0] + end
        assert schema.endswith(ddl + continuation)
        if not continuation_installed:
            schema = schema.removesuffix(continuation)
        else:
            ddl += continuation
        if daily_installed and install_stock and continuation_installed:
            schema += daily
            ddl += daily
            if ready_transfer_installed:
                schema += ready
                ddl += ready
        else:
            assert not ready_transfer_installed
        async with owner.begin() as conn:
            ident = (
                await conn.execute(
                    text(
                        """
                SELECT current_user,current_database(),inet_server_addr(),
                       current_setting('server_version_num')::integer / 10000
            """
                    )
                )
            ).one()
            assert ident == ("vk_owner", "vk_test", None, 16)
            await script(
                conn,
                """
                COMMENT ON DATABASE vk_test IS 'synthetic-stock-fixture';
                CREATE ROLE catruler_queue_worker LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
                CREATE ROLE stock_observer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
            """,
            )
            await script(
                conn, schema if fresh and install_stock else schema.removesuffix(ddl)
            )
            await script(
                conn,
                """
                GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker,stock_observer;
                GRANT SELECT ON publication_f6.target,publication_f6.runtime_arm,
                    publication_f6.appointment,publication_f6.event,publication_f6.generation_item,
                    publication_f6.caption_attempt,publication_f6.vk_run,publication_f6.vk_intent,
                    publication_f6.vk_identity_policy,
                    publication_f6.vk_identity_confirmed,publication_f6.vk_identity_observation,
                    publication_f6.vk_identity_read_lifecycle TO catruler_queue_worker;
                GRANT SELECT ON publication_f6.retired_control,publication_f6.retired_control_valid
                    TO catruler_queue_worker;
                GRANT UPDATE(state,owner,epoch,wall_group_id,lease_until,prep_attempts,prepare_started,
                             caption,frames,frame_hashes) ON publication_f6.appointment TO catruler_queue_worker;
                GRANT INSERT ON publication_f6.event,publication_f6.generation_item TO catruler_queue_worker;
                GRANT UPDATE(status,reserved_at,utc_day,reserved_owner,payload,payload_hash)
                    ON publication_f6.generation_item TO catruler_queue_worker;
                GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO catruler_queue_worker;
                GRANT EXECUTE ON FUNCTION publication_f6.photo_retention_archived_valid(text,timestamptz) TO catruler_queue_worker;
                GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text)
                    TO catruler_queue_worker;
                INSERT INTO publication_f6.free_policy VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',20);
                INSERT INTO publication_f6.target
                  (name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id)
                  VALUES ('untouched',1,true,true,true,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','cf_flux_klein',900);
                INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                  VALUES ('untouched','2030-01-01 10:00+00','2030-01-01 09:50+00','2030-01-01 10:03+00');
                INSERT INTO publication_f6.prep_budget VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','2030-01-01',6);
            """,
            )
            before = (
                await conn.execute(
                    text(
                        """
                SELECT row_to_json(a)::text FROM publication_f6.appointment a WHERE target='untouched'
            """
                    )
                )
            ).scalar_one()
            if not fresh and install_stock:
                await script(conn, ddl)
            await script(
                conn,
                "GRANT SELECT ON ALL TABLES IN SCHEMA publication_f6 TO stock_observer",
            )
        yield Fixture(owner, worker, observer, before)
    finally:
        await worker.dispose()
        await observer.dispose()
        async with owner.begin() as conn:
            await script(
                conn,
                """
                DROP SCHEMA IF EXISTS catruler_admin_prep CASCADE;
                DROP SCHEMA IF EXISTS publication_f6 CASCADE;
                DROP ROLE IF EXISTS catruler_queue_worker,stock_observer;
            """,
            )
        await owner.dispose()


class Fixture:
    def __init__(self, owner, worker, observer, before):
        self.owner, self.worker, self.observer, self.before = (
            owner,
            worker,
            observer,
            before,
        )

    async def seen(self, sql, **p):
        async with self.observer.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            return (await conn.execute(text(sql), p)).all()

    async def materialize(
        self,
        *,
        id=1,
        balance=100,
        allocation=True,
        archive=False,
        publish_at=None,
        resume=False,
        host=None,
        album_id=None,
        deadline_seconds=None,
    ):
        # T is comfortably in the future at provisioning. The fixture
        # repository moves its PG-observed clock there without waiting 90s.
        tomorrow = datetime.now(UTC).date() + timedelta(days=1)
        start = datetime.combine(tomorrow, time(hour=12), UTC)
        if publish_at is not None:
            start = publish_at - timedelta(seconds=1320)
        spec = stock_spec(
            start + timedelta(seconds=1320), target=f"stock-{id}", group=id
        )
        if host is not None:
            spec = replace(spec, host=host)
        if album_id is not None:
            spec = replace(spec, photo_album_id=album_id)
        if deadline_seconds is not None:
            spec = replace(
                spec, deadline=spec.due + timedelta(seconds=deadline_seconds)
            )
        p = dict(
            target=spec.target,
            due=spec.due,
            prep=spec.prepare_at,
            deadline=spec.deadline,
            plan=spec.plan_hash(),
            tree=spec.identity_source_tree,
            source=spec.source,
            image=spec.image,
            occ=spec.occurrence,
            group=id,
            account=ACCOUNT,
            day=start.date(),
            profile=request_profile(spec),
            balance=balance,
            grant=GRANT,
            observed=start - timedelta(seconds=10),
            expiry=start + timedelta(minutes=30),
        )
        p.update(caption_cost=2, image_cost=5)
        if resume:
            p.update(caption_cost=730, image_cost=420, expiry=spec.deadline)
            old_scope = SimpleNamespace(
                pool="fixture-pool",
                utc_day=p["day"],
                units="native",
                allocation_digest="b" * 64,
                coverage="isolated",
                balance=balance,
                image_cost=420,
                caption_cost=730,
                observed_at=p["observed"],
                allocation_expires=p["expiry"],
                grant_expires=p["expiry"],
            )
            self.old_grant = grant_fields(spec, old_scope)
            p["grant"] = digest(canonical(self.old_grant))
        async with self.owner.begin() as conn:
            await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id)
                VALUES(:target,1,true,true,true,:account,'cf_flux_klein',:group)
            """
                ),
                p,
            )

        if publish_at is not None:
            # Seed the roster as though it was installed before T. The real
            # send/read routines use PG's live clock and need a due slot.
            async with self.owner.begin() as conn:
                await script(
                    conn,
                    """
                    ALTER TABLE publication_f6.vk_identity_policy DISABLE TRIGGER vk_identity_policy_new_only;
                    ALTER TABLE publication_f6.stock_plan DISABLE TRIGGER stock_plan_new;
                """,
                )
                for sql in (
                    """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                       VALUES(:target,:due,:prep,:deadline)""",
                    """INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled)
                       VALUES(:target,:due,:plan,true)""",
                    """INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
                       VALUES(:target,:due,:prep,:deadline,:plan,1,:occ)""",
                    """INSERT INTO publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,
                             policy_version,source_sha,source_tree,installed_oci)
                       VALUES(:target,:due,:plan,:occ,1,:source,:tree,:image)""",
                    """INSERT INTO publication_f6.stock_plan(target,due,plan_hash)
                       VALUES(:target,:due,:plan)""",
                ):
                    await conn.execute(text(sql), p)
                if resume:
                    await conn.execute(
                        text(
                            """INSERT INTO publication_f6.event(target,due,at,kind)
                        VALUES(:target,:due,:prep,'scheduled')"""
                        ),
                        p,
                    )
                await script(
                    conn,
                    """
                    ALTER TABLE publication_f6.vk_identity_policy ENABLE TRIGGER vk_identity_policy_new_only;
                    ALTER TABLE publication_f6.stock_plan ENABLE TRIGGER stock_plan_new;
                """,
                )
        else:
            assert (
                await materialize(
                    self.owner,
                    dict(
                        database="vk_test",
                        role="vk_owner",
                        marker="synthetic-stock-fixture",
                    ),
                    Plan(spec, ()),
                )
                == "materialized"
            )
        async with self.owner.begin() as conn:
            if archive:
                # This legacy row is only a preservation fixture. Seed it after
                # marked admission because it has no VK identity proof.
                from sqlalchemy import LargeBinary, String, bindparam
                from sqlalchemy.dialects.postgresql import ARRAY

                older = spec.due - timedelta(days=2)
                frames = [frame(n) for n in range(11, 15)]
                params = p | dict(
                    older=older,
                    caption=CAPTION.decode(),
                    frames=frames,
                    hashes=[digest(item) for item in frames],
                )
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.appointment
                       (target,due,prepare_at,deadline,state,wall_group_id,epoch,caption,frames,frame_hashes,
                        prepare_started,dispatch_started,post_id,accepted_at)
                    VALUES(:target,:older,CAST(:older AS TIMESTAMPTZ) - interval '10 minutes',
                           CAST(:older AS TIMESTAMPTZ) + interval '3 minutes',
                           'confirmed',:group,1,:caption,:frames,:hashes,true,true,304,:older)
                """
                    ).bindparams(
                        bindparam("frames", type_=ARRAY(LargeBinary)),
                        bindparam("hashes", type_=ARRAY(String)),
                    ),
                    params,
                )
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.runtime_arm VALUES(:target,:older,repeat('e',64),true)
                """
                    ),
                    params,
                )

            if allocation:
                if publish_at is not None:
                    await script(
                        conn,
                        """
                        ALTER TABLE publication_f6.stock_scope DISABLE TRIGGER stock_scope_new
                    """,
                    )
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.stock_allowance(provider,account,pool,utc_day,units,balance,
                        caption_cost,image_cost,profile,allocation_digest,coverage,observed_at,expires_at)
                    VALUES('cloudflare',:account,'fixture-pool',:day,'native',:balance,:caption_cost,:image_cost,:profile,
                           repeat('b',64),'isolated',:observed,:expiry) ON CONFLICT DO NOTHING
                """
                    ),
                    p,
                )
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.stock_scope(target,due,plan_hash,occurrence,source_tree,
                        installed_oci,provider,account,pool,utc_day,units,profile,allocation_digest,grant_digest,grant_expires)
                    VALUES(:target,:due,:plan,:occ,:tree,:image,'cloudflare',:account,'fixture-pool',:day,
                           'native',:profile,repeat('b',64),:grant,:expiry)
                """
                    ),
                    p,
                )
                if publish_at is not None:
                    await script(
                        conn,
                        """
                        ALTER TABLE publication_f6.stock_scope ENABLE TRIGGER stock_scope_new
                    """,
                    )
        return Appointment(self.worker, spec, start, grant=p["grant"])


class Appointment:
    def __init__(self, engine, spec, at, grant=GRANT):
        self.grant = grant
        self.now, self.spec = at, spec
        self.repo = StockRepository(engine, spec)
        self.repo.fixture_clock = lambda: self.now
        self.recipe = Recipe.from_due(ACCOUNT, spec.due, caption_version=2)
        self.run = uuid4()
        self.ticket = None
        self.calls = []

    def permit(self, phase, a=None):
        return StockPermit(
            phase,
            self.ticket.owner if self.ticket else None,
            a.attempt if a else None,
            self.grant,
            self.spec.prepare_at.date(),
            self.now + timedelta(seconds=5),
        )

    async def start(self):
        self.ticket = await self.repo.claim(self.permit("claim"))
        await self.repo.start(
            self.ticket, self.run, self.recipe, self.permit("bootstrap")
        )

    async def reserve(self, a):
        await self.repo.reserve(
            self.ticket, self.run, a, self.recipe, self.permit("reserve", a)
        )

    async def wire(self, a):
        wire = await self.repo.fence(
            self.ticket,
            self.run,
            a,
            digest(str(a.attempt).encode()),
            self.permit("wire", a),
        )
        self.calls.append((a.ordinal, a.number, a.attempt))
        return wire

    async def finish(self, wire, data, fate="winner", reason="complete"):
        pixel = (
            image_fingerprint(data)
            if data is not None and wire.attempt.ordinal
            else None
        )
        obs = GenerationObservation(
            handler_entered=True,
            http_status=200,
            body_complete=True,
            response_closed=True,
        )
        return await self.repo.finish(
            self.ticket,
            self.run,
            wire,
            fate,
            reason,
            obs,
            data,
            pixel,
            entered_at=wire.at,
        )

    async def attempt(self, ordinal, number=1):
        a = StockAttempt(ordinal, number, uuid4(), uuid4())
        await self.reserve(a)
        return await self.wire(a)

    async def caption(self):
        assert await self.finish(await self.attempt(0), CAPTION) == "winner"


@pytest.mark.parametrize("fresh", [True, False])
def test_s2_s6_s8_out_of_order_pixels_retry_and_seal(local_cluster, fresh):
    async def scenario():
        async with database(local_cluster, fresh=fresh) as db:
            job = await db.materialize(archive=True)
            historical = await db.seen(
                """
                SELECT row_to_json(a)::text,row_to_json(r)::text
                FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
                WHERE a.post_id=304
            """
            )
            assert len(historical) == 1
            assert await db.seen("SELECT count(*) FROM publication_f6.stock_scope") == [
                (1,)
            ]
            await job.start()
            await job.caption()
            one = await job.attempt(1)
            two = await job.attempt(2)
            frame3 = await job.attempt(3)
            assert await job.finish(frame3, frame(3)) == "winner"
            assert (
                await db.seen(
                    """
                SELECT ordinal,payload FROM publication_f6.generation_item
                WHERE target='stock-1' AND status='ready' ORDER BY ordinal
            """
                )
                == [(0, CAPTION), (3, frame(3))]
            )
            with pytest.raises(PrepBlockedError):
                await job.repo.seal(job.ticket, job.run, job.recipe)
            results = await asyncio.gather(
                job.finish(one, frame(1)), job.finish(two, frame(1, compress_level=0))
            )
            assert sorted(results) == ["definitive", "winner"]
            lost = 1 if results[0] == "definitive" else 2
            with pytest.raises(PrepBlockedError):
                await job.reserve(StockAttempt(lost, 3, uuid4(), uuid4()))
            retry = await job.attempt(lost, 2)
            assert await job.finish(retry, frame(2)) == "winner"
            assert await job.finish(await job.attempt(4), frame(4)) == "winner"
            assert await job.repo.seal(job.ticket, job.run, job.recipe)
            expected = (
                [frame(2), frame(1, compress_level=0), frame(3), frame(4)]
                if lost == 1
                else [frame(n) for n in range(1, 5)]
            )
            assert await db.seen(
                "SELECT caption,frames FROM publication_f6.appointment WHERE target='stock-1' AND due=:due",
                due=job.spec.due,
            ) == [(CAPTION.decode(), expected)]
            assert await db.seen("SELECT count(*) FROM publication_f6.vk_run") == [(0,)]
            assert await db.seen(
                "SELECT spent FROM publication_f6.stock_allowance"
            ) == [(27,)]
            assert await db.seen(
                "SELECT row_to_json(a)::text FROM publication_f6.appointment a WHERE target='untouched'"
            ) == [(db.before,)]
            assert await db.seen("SELECT used FROM publication_f6.prep_budget") == [
                (6,)
            ]
            assert (
                await db.seen(
                    """
                SELECT row_to_json(a)::text,row_to_json(r)::text
                FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
                WHERE a.post_id=304
            """
                )
                == historical
            )

    asyncio.run(scenario())


class UnacknowledgedCommitError(OSError):
    pass


class CutEngine:
    def __init__(self, engine, *, committed):
        self.engine, self.committed = engine, committed
        self.echo, self.sync_engine = engine.echo, engine.sync_engine

    @asynccontextmanager
    async def begin(self):
        async with self.engine.begin() as conn:
            yield conn
            if not self.committed:
                raise UnacknowledgedCommitError
        raise UnacknowledgedCommitError


@pytest.mark.parametrize("phase", ["reserve", "wire", "finish"])
@pytest.mark.parametrize("committed", [True, False])
def test_s3_pg_commit_ack_ambiguity_and_no_restart(local_cluster, phase, committed):
    async def scenario():
        async with database(local_cluster) as db:
            job = await db.materialize()
            await job.start()
            await job.caption()
            a = StockAttempt(1, 1, uuid4(), uuid4())
            if phase != "reserve":
                await job.reserve(a)
            if phase == "finish":
                wire = await job.wire(a)
            job.repo.engine = CutEngine(db.worker, committed=committed)
            with pytest.raises(UnacknowledgedCommitError):
                if phase == "reserve":
                    await job.reserve(a)
                elif phase == "wire":
                    await job.wire(a)
                else:
                    await job.finish(wire, frame(1))
            still = await db.seen(
                "SELECT fate FROM publication_f6.stock_attempt WHERE ordinal=1"
            )
            expected = {
                "reserve": ("reserved", None),
                "wire": ("wired", "reserved"),
                "finish": ("winner", "wired"),
            }
            fate = expected[phase][0 if committed else 1]
            assert still == ([(fate,)] if fate else [])
            assert len(job.calls) == (2 if phase == "finish" else 1)
            restart = StockRepository(db.worker, job.spec)
            restart.fixture_clock = lambda: job.now
            with pytest.raises(PrepBlockedError):
                await restart.verify(job.ticket)
            job.now = job.ticket.lease + timedelta(seconds=1)
            evidence = Evidence(
                job.spec.target,
                1,
                ACCOUNT,
                "cf_flux_klein",
                job.spec.deadline,
                True,
                True,
                job.spec.group,
            )
            assert (
                await restart.claim_prep(evidence, lease=timedelta(seconds=150)) is None
            )
            assert await db.seen(
                "SELECT spent FROM publication_f6.stock_allowance"
            ) == [(7 if still else 2,)]

    asyncio.run(scenario())


def test_s5_shared_pool_last_unit_and_rollover(local_cluster):
    async def scenario():
        async with database(local_cluster) as db:
            a = await db.materialize(id=1, balance=9)
            b = await db.materialize(id=2, balance=9)
            for job in (a, b):
                await job.start()
                await job.caption()
            choices = [StockAttempt(1, 1, uuid4(), uuid4()) for _ in range(2)]
            results = await asyncio.gather(
                *(
                    job.reserve(choice)
                    for job, choice in zip((a, b), choices, strict=True)
                ),
                return_exceptions=True,
            )
            assert sum(result is None for result in results) == 1
            index = results.index(None)
            job = (a, b)[index]
            assert await db.seen(
                "SELECT spent,balance FROM publication_f6.stock_allowance"
            ) == [(9, 9)]
            job.now += timedelta(days=1)
            with pytest.raises(PrepBlockedError):
                await job.wire(choices[index])
            assert await db.seen(
                "SELECT fate FROM publication_f6.stock_attempt WHERE ordinal=1"
            ) == [("reserved",)]
            assert len(job.calls) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "offset,allowed", [(-0.001, False), (0, True), (29.999, True), (30, False)]
)
def test_s7_pg_claim_aperture_and_single_owner(local_cluster, offset, allowed):
    async def scenario():
        async with database(local_cluster) as db:
            job = await db.materialize()
            job.now += timedelta(seconds=offset)
            second = StockRepository(db.worker, job.spec)
            second.fixture_clock = lambda: job.now
            results = await asyncio.gather(
                job.repo.claim(job.permit("claim")),
                second.claim(job.permit("claim")),
                return_exceptions=True,
            )
            tickets = [item for item in results if not isinstance(item, BaseException)]
            assert len(tickets) == int(allowed)
            if allowed:
                assert tickets[0].lease == job.spec.due - timedelta(seconds=10)
            assert await db.seen(
                "SELECT prep_attempts FROM publication_f6.appointment WHERE target='stock-1'"
            ) == [(int(allowed),)]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "case", ["missing", "wrong_grant", "no_full_deadline", "denied_while_reserved"]
)
def test_s5_absent_or_unusable_allocation_fails_closed(local_cluster, case):
    async def scenario():
        async with database(local_cluster) as db:
            job = await db.materialize(allocation=case != "missing")
            if case in ("missing", "wrong_grant"):
                permit = job.permit("claim")
                if case == "wrong_grant":
                    from dataclasses import replace

                    permit = replace(permit, grant="f" * 64)
                with pytest.raises(PrepBlockedError):
                    await job.repo.claim(permit)
                assert await db.seen(
                    "SELECT count(*) FROM publication_f6.stock_attempt"
                ) == [(0,)]
                assert not job.calls
                return
            await job.start()
            await job.caption()
            first = StockAttempt(1, 1, uuid4(), uuid4())
            if case == "no_full_deadline":
                job.now = job.spec.due - timedelta(seconds=359)
                with pytest.raises(PrepBlockedError):
                    await job.reserve(first)
                assert await db.seen(
                    "SELECT spent FROM publication_f6.stock_allowance"
                ) == [(2,)]
            else:
                await job.reserve(first)
                second = await job.attempt(2)
                obs = GenerationObservation(
                    handler_entered=True,
                    http_status=429,
                    body_complete=True,
                    response_closed=True,
                )
                assert (
                    await job.repo.finish(
                        job.ticket,
                        job.run,
                        second,
                        "pool_denied",
                        "free_cap_exhausted",
                        obs,
                        entered_at=second.at,
                    )
                    == "pool_denied"
                )
                with pytest.raises(PrepBlockedError):
                    await job.wire(first)
                assert await db.seen(
                    "SELECT spent,denied FROM publication_f6.stock_allowance"
                ) == [(12, True)]
                assert await db.seen(
                    "SELECT fate FROM publication_f6.stock_attempt WHERE ordinal=1"
                ) == [("reserved",)]

    asyncio.run(scenario())


def test_s4_positive_wire_ack_can_settle_after_short_proof_expires(local_cluster):
    async def scenario():
        async with database(local_cluster) as db:
            job = await db.materialize()
            await job.start()
            await job.caption()
            wire = await job.attempt(1)
            job.now += timedelta(seconds=60)
            assert await job.finish(wire, frame(1)) == "winner"
            original = await db.seen(
                "SELECT row_to_json(t)::text FROM publication_f6.stock_attempt t WHERE ordinal=1"
            )
            assert await job.finish(wire, frame(1)) == "winner"
            assert (
                await db.seen(
                    "SELECT row_to_json(t)::text FROM publication_f6.stock_attempt t WHERE ordinal=1"
                )
                == original
            )
            assert await job.finish(wire, frame(2)) == "hold"
            assert await db.seen("SELECT held FROM publication_f6.stock_scope") == [
                (True,)
            ]
            assert await db.seen("SELECT count(*) FROM publication_f6.stock_probe") == [
                (0,)
            ]
            assert len(job.calls) == 2

    asyncio.run(scenario())


@pytest.mark.parametrize("admin", [False, True])
def test_s7_retention_baseline_and_exact_stock_leaf(local_cluster, admin):
    async def scenario():
        async with database(local_cluster, install_stock=False) as db:
            if admin:
                for path in (
                    ROOT / "deploy/catruler-queue/admin-prep/v1.sql",
                    ROOT / "deploy/catruler-queue/photo-retention-admin-compat-v1.sql",
                ):
                    async with db.owner.begin() as conn:
                        await script(
                            conn,
                            "\n".join(
                                line
                                for line in path.read_text().splitlines()
                                if line not in {"BEGIN;", "COMMIT;"}
                            ),
                        )

            expected = (
                "756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49"
                if admin
                else "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
            )

            async def allowed(*, stock, ready=True):
                async with db.worker.begin() as conn:
                    assert (await retention_catalog_sha(conn) == expected) == (
                        not stock and ready
                    )
                    catalog = await retention_catalog_sha(conn, normalize_stock=True)
                    assert (catalog == expected) is ready
                    assert (
                        await retention_identity_ready(conn, require_writer=True)
                        is ready
                    )

            await allowed(stock=False)
            old_drift = "ALTER TABLE publication_f6.appointment DISABLE TRIGGER appointment_sealed_manifest"
            async with db.owner.begin() as conn:
                await script(conn, old_drift)
            await allowed(stock=False, ready=False)
            async with db.owner.begin() as conn:
                await script(conn, old_drift.replace("DISABLE", "ENABLE"))
                await script(conn, SQL.read_text())
            await allowed(stock=True)

            if admin:
                async with db.owner.begin() as conn:
                    await script(
                        conn,
                        """
                        GRANT EXECUTE ON FUNCTION catruler_admin_prep.appointment_fence_v1() TO PUBLIC
                    """,
                    )
                async with db.worker.begin() as conn:
                    assert (
                        await retention_catalog_sha(conn, normalize_stock=True)
                        == expected
                    )
                    assert not await retention_identity_ready(conn, require_writer=True)
                async with db.owner.begin() as conn:
                    await script(
                        conn,
                        """
                        REVOKE EXECUTE ON FUNCTION catruler_admin_prep.appointment_fence_v1() FROM PUBLIC
                    """,
                    )
                await allowed(stock=True)

            for change_sql, restore_sql in (
                (old_drift, old_drift.replace("DISABLE", "ENABLE")),
                (
                    "ALTER TABLE publication_f6.appointment DISABLE TRIGGER stock_check_ordered_seal",
                    "ALTER TABLE publication_f6.appointment ENABLE TRIGGER stock_check_ordered_seal",
                ),
                (
                    "ALTER FUNCTION publication_f6.stock_seal_guard_v1() SECURITY INVOKER",
                    "ALTER FUNCTION publication_f6.stock_seal_guard_v1() SECURITY DEFINER",
                ),
                (
                    "GRANT EXECUTE ON FUNCTION publication_f6.stock_seal_guard_v1() TO PUBLIC",
                    "REVOKE EXECUTE ON FUNCTION publication_f6.stock_seal_guard_v1() FROM PUBLIC",
                ),
            ):
                async with db.owner.begin() as conn:
                    await script(conn, change_sql)
                await allowed(stock=True, ready=False)
                async with db.owner.begin() as conn:
                    await script(conn, restore_sql)
                await allowed(stock=True)

            async with db.owner.begin() as conn:
                await script(
                    conn,
                    "DROP TRIGGER stock_check_ordered_seal ON publication_f6.appointment",
                )
            # The raw remainder has the old pin, but stock without its seal must hold.
            async with db.worker.begin() as conn:
                assert await retention_catalog_sha(conn) == expected
                assert not await retention_identity_ready(conn, require_writer=True)

    asyncio.run(scenario())


@pytest.mark.parametrize("admin", [False, True])
def test_photo_retention_runner_catalog_guard(local_cluster, admin):
    async def scenario():
        deploy = ROOT / "deploy/catruler-queue"
        cfg = {
            "host": local_cluster.query["host"],
            "port": int(local_cluster.query["port"]),
            "database": local_cluster.database,
            "marker": "synthetic-stock-fixture",
            "password": "",
        }
        async with database(local_cluster, install_stock=False) as db:

            async def apply(sql):
                async with db.owner.begin() as conn:
                    await script(conn, sql)

            async def install(path):
                await apply(
                    "\n".join(
                        line
                        for line in (deploy / path).read_text().splitlines()
                        if line not in {"BEGIN;", "COMMIT;"}
                    )
                )

            async def admitted():
                session = await photo_retention.connect_local(cfg)
                await session.close()

            await install("photo-retention-acl-v1.sql")
            try:
                if admin:
                    await install("admin-prep/v1.sql")
                    await install("photo-retention-admin-compat-v1.sql")
                await admitted()
                await apply(SQL.read_text())
                await admitted()

                await apply(
                    "ALTER TABLE publication_f6.appointment DISABLE TRIGGER stock_check_ordered_seal"
                )
                with pytest.raises(
                    photo_retention.HoldError, match="^catalog_identity$"
                ):
                    await admitted()
                await apply(
                    "DROP TRIGGER stock_check_ordered_seal ON publication_f6.appointment"
                )
                async with db.worker.begin() as conn:
                    assert await retention_catalog_sha(conn) == (
                        photo_retention.ADMIN_CATALOG_SHA_V1
                        if admin
                        else photo_retention.CATALOG_SHA_V1
                    )
                with pytest.raises(
                    photo_retention.HoldError, match="^catalog_identity$"
                ):
                    await admitted()
            finally:
                await apply(
                    """
                    DROP OWNED BY catruler_photo_retention_runner,catruler_photo_retention_owner CASCADE;
                    DROP ROLE IF EXISTS catruler_photo_retention_runner,catruler_photo_retention_owner;
                    """
                )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "reply",
    [
        "exact",
        "album_exact",
        "album_blank",
        "album_retry",
        "permuted",
        "lost_ack",
        pytest.param(
            "daily_exact",
            marks=pytest.mark.skipif(
                os.getenv("CATRULER_DAILY_V3_LONG_SMOKE") != "1",
                reason="opt-in real PG clock, 23-minute publication aperture",
            ),
        ),
    ],
)
def test_s8_marked_ready_only_exact_strict_worker_can_publish(local_cluster, reply):
    from app.publication_queue.runtime import RuntimeDeniedError, _GatedTransport
    from app.publication_queue.vk_queue import (
        _FINISH_UNKNOWN_IDENTITY,
        _READ_AVAILABLE,
        _RECORD_IDENTITY,
        _RESERVE_IDENTITY,
    )
    from f6_tests.test_vk_temp_blank_v5 import Stream

    async def scenario():
        album_id = (
            23 if reply in ("album_exact", "album_blank", "album_retry") else None
        )
        async with database(
            local_cluster,
            ready_transfer_installed=album_id is not None,
            accepted_incident_installed=album_id is not None,
        ) as db:
            daily = reply == "daily_exact"
            if reply == "album_retry":
                from asyncpg.exceptions import (
                    CheckViolationError,
                    InsufficientPrivilegeError,
                )

                from app.publication_queue.vk_queue import (
                    _ALBUM_BLANK_DIAGNOSTIC_CATALOG_SHA,
                    _POST_IDENTITY_DIAGNOSTIC_CATALOG_SHA,
                    diagnostic_catalog_sha,
                    diagnostic_schema_ready,
                )

                migration = (SQL.parent / "vk-album-blank-retry-v6.sql").read_text()

                async def history(conn):
                    return (
                        await conn.execute(
                            text(
                                "SELECT to_jsonb(a) FROM publication_f6.appointment a ORDER BY target,due"
                            )
                        )
                    ).all()

                async with db.worker.connect() as conn:
                    assert not await diagnostic_schema_ready(conn, album=True)
                    await conn.rollback()
                    with pytest.raises(InsufficientPrivilegeError):
                        await script(conn, migration)
                    await script(conn, "ROLLBACK")
                async with db.owner.connect() as conn:
                    assert (
                        await diagnostic_catalog_sha(conn)
                        == _POST_IDENTITY_DIAGNOSTIC_CATALOG_SHA
                    )
                    before = await history(conn)
                    await conn.rollback()
                    await script(conn, migration)
                    assert (
                        await diagnostic_catalog_sha(conn)
                        == _ALBUM_BLANK_DIAGNOSTIC_CATALOG_SHA
                    )
                    assert await history(conn) == before
                    await conn.rollback()
                    with pytest.raises(CheckViolationError):
                        await script(conn, migration)
                    await script(conn, "ROLLBACK")
                    assert (
                        await diagnostic_catalog_sha(conn)
                        == _ALBUM_BLANK_DIAGNOSTIC_CATALOG_SHA
                    )
                    assert await history(conn) == before
                    await conn.rollback()
            grant_method = (
                "photos.getUploadServer" if album_id else "photos.getWallUploadServer"
            )
            save_method = "photos.save" if album_id else "photos.saveWallPhoto"
            if daily:
                from tools.catruler_queue_regrant import regrant

                job = await db.materialize(
                    id=209710041,
                    balance=9000,
                    resume=True,
                    publish_at=datetime.now(UTC) - timedelta(minutes=10),
                )
                await job.start()
                await job.caption()
                for ordinal in range(1, 5):
                    await job.finish(
                        await job.attempt(ordinal),
                        None,
                        fate="unknown",
                        reason="transport_error",
                    )
                old = job.spec
                due = datetime.now(UTC) + timedelta(minutes=23)
                spec = replace(
                    old,
                    due=due,
                    deadline=due + timedelta(minutes=3),
                    occurrence=uuid4(),
                )
                admin = dict(
                    database="vk_test",
                    role="vk_owner",
                    marker="synthetic-stock-fixture",
                )
                evidence_daily = dict(
                    provider="cloudflare",
                    account=ACCOUNT,
                    pool="fixture-pool",
                    day=old.due.date().isoformat(),
                    units="native",
                    balance=9000,
                    spent=2410,
                    coverage="isolated",
                    observed=datetime.now(UTC).isoformat(),
                    expires=spec.deadline.isoformat(),
                    absolute_ceiling=9000,
                    predecessor_mode="marked_quarantined",
                )
                receipt = await regrant(
                    db.owner,
                    admin,
                    Plan(old, ()),
                    Plan(spec, ()),
                    evidence_daily,
                    uuid4(),
                )
                job = Appointment(
                    db.worker,
                    spec,
                    spec.prepare_at,
                    grant=receipt["receipt"]["grant_digest"],
                )
            else:
                job = await db.materialize(
                    id=209710041,
                    publish_at=datetime.now(UTC) - timedelta(seconds=1),
                    album_id=album_id,
                    resume=reply == "album_blank",
                    balance=5770 if reply == "album_blank" else 100,
                    deadline_seconds=(
                        20
                        if reply == "album_blank"
                        else 180 if reply == "album_retry" else None
                    ),
                )
                spec = job.spec
            policy = spec.identity_policy()
            await job.start()
            await job.caption()
            for ordinal in range(1, 5):
                assert (
                    await job.finish(await job.attempt(ordinal), frame(ordinal))
                    == "winner"
                )
            assert await job.repo.seal(job.ticket, job.run, job.recipe)
            if daily:
                assert await db.seen(
                    "SELECT spent,balance FROM publication_f6.stock_allowance"
                ) == [(4820, 9000)]
                print(
                    "V3_PREPARED_WAITING_FOR_REAL_PG_CLOCK",
                    spec.due.isoformat(),
                    flush=True,
                )
                await asyncio.sleep(
                    max(0, (spec.due - datetime.now(UTC)).total_seconds()) + 0.1
                )

            async with db.owner.begin() as conn:
                await script(
                    conn,
                    """
                    GRANT SELECT ON publication_f6.vk_item TO catruler_queue_worker;
                    GRANT INSERT ON publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,
                        publication_f6.vk_verify_observation TO catruler_queue_worker;
                    GRANT UPDATE ON publication_f6.vk_item,publication_f6.vk_intent TO catruler_queue_worker;
                    GRANT UPDATE(dispatch_started,post_id,accepted_at)
                        ON publication_f6.appointment TO catruler_queue_worker;
                    REVOKE EXECUTE ON FUNCTION publication_f6.is_stock_key_v1(text,timestamptz)
                        FROM catruler_queue_worker;
                """,
                )
                await script(
                    conn,
                    f"""
                    GRANT EXECUTE ON FUNCTION {_READ_AVAILABLE},{_RESERVE_IDENTITY},
                        {_FINISH_UNKNOWN_IDENTITY},{_RECORD_IDENTITY} TO catruler_queue_worker
                """,
                )

            if reply == "album_retry":
                async with db.worker.begin() as conn:
                    assert await diagnostic_schema_ready(conn, album=True)

            async def evidence():
                return Evidence(
                    spec.target,
                    1,
                    ACCOUNT,
                    "cf_flux_klein",
                    spec.deadline,
                    True,
                    True,
                    spec.group,
                )

            generic = Queue(db.worker)
            assert await generic.claim_send(await evidence()) is None
            assert await VKQueue(db.worker, evidence).claim(spec.due) is None
            async with db.owner.begin() as conn:
                await script(
                    conn,
                    """
                    GRANT EXECUTE ON FUNCTION publication_f6.is_stock_key_v1(text,timestamptz)
                        TO catruler_queue_worker
                """,
                )
            for wrong in (
                None,
                replace(policy, occurrence=uuid4()),
                replace(policy, source_tree="f" * 40),
            ):
                assert (
                    await VKQueue(db.worker, evidence, identity_policy=wrong).claim(
                        spec.due
                    )
                    is None
                )
            assert await db.seen("SELECT count(*) FROM publication_f6.vk_run") == [(0,)]
            assert await db.seen(
                "SELECT state,dispatch_started FROM publication_f6.appointment WHERE target=:target AND due=:due",
                target=spec.target,
                due=spec.due,
            ) == [("ready", False)]

            calls = []
            refs = [dict(owner_id=-spec.group, id=100 + n) for n in range(1, 5)]

            async def serve(request):
                method = request.url.path.rsplit("/", 1)[-1]
                calls.append(method)
                if method == grant_method:
                    if album_id:
                        form = parse_qs((await request.aread()).decode())
                        assert form["album_id"] == [str(album_id)] and form[
                            "group_id"
                        ] == [str(spec.group)]
                    data = {
                        "response": {
                            "upload_url": f"https://upload.vk.com/image?ordinal={calls.count(method)}"
                        }
                    }
                    if album_id:
                        data["response"]["album_id"] = album_id
                        data["response"]["user_id"] = int(spec.photo_account)
                elif method == "image":
                    assert request.headers["Content-Type"].startswith(
                        "multipart/form-data; boundary="
                    )
                    raw = await request.aread()
                    assert frame(calls.count(save_method) + 1) in raw
                    if album_id:
                        assert b'name="file1"' in raw
                        data = {
                            "photos_list": (
                                ""
                                if reply == "album_blank"
                                or (reply == "album_retry" and calls.count(method) == 1)
                                else '[{"synthetic":1}]'
                            ),
                            "server": 1,
                            "hash": "synthetic",
                            "aid": album_id,
                            "gid": spec.group,
                        }
                    else:
                        data = {"photo": "synthetic", "server": 1, "hash": "synthetic"}
                elif method == save_method:
                    reference = refs[calls.count(method) - 1]
                    if album_id:
                        form = parse_qs((await request.aread()).decode())
                        assert (
                            form["album_id"] == [str(album_id)]
                            and "photos_list" in form
                            and "photo" not in form
                        )
                        reference = reference | {"album_id": album_id}
                    data = {"response": [reference]}
                elif method == "wall.post":
                    args = parse_qs((await request.aread()).decode())
                    assert args["owner_id"] == ["-209710041"] and args["message"] == [
                        CAPTION.decode()
                    ]
                    assert args["attachments"] == [
                        ",".join(f"photo{ref['owner_id']}_{ref['id']}" for ref in refs)
                    ]
                    if reply == "lost_ack":
                        raise httpx.ReadTimeout("synthetic acknowledgement lost")
                    data = {"response": {"post_id": 91}}
                else:
                    assert method == "wall.getById"
                    assert parse_qs((await request.aread()).decode())["posts"] == [
                        f"-{spec.group}_91"
                    ]
                    (started,) = await db.seen(
                        """SELECT phase,status,known_post FROM publication_f6.vk_identity_read_lifecycle
                           WHERE target=:target AND due=:due""",
                        target=spec.target,
                        due=spec.due,
                    )
                    assert started == ("START", "started", 91)
                    (wall,) = await db.seen(
                        """SELECT floor(extract(epoch FROM reserved_at))::bigint
                           FROM publication_f6.vk_intent WHERE target=:target AND due=:due AND stage='wall'""",
                        target=spec.target,
                        due=spec.due,
                    )
                    data = {
                        "response": [
                            dict(
                                owner_id=-spec.group,
                                id=91,
                                date=wall[0],
                                text=CAPTION.decode(),
                                attachments=[
                                    dict(type="photo", photo=ref)
                                    for ref in (
                                        refs[::-1] if reply == "permuted" else refs
                                    )
                                ],
                            )
                        ]
                    }
                if album_id and method == "wall.getById":
                    data = {
                        "response": {
                            "items": data["response"],
                            "feed_session_id": "synthetic",
                            "reaction_sets": [],
                        }
                    }
                content = json.dumps(data).encode()
                return httpx.Response(
                    200,
                    headers={
                        "content-length": str(len(content)),
                        **(
                            {"content-type": "application/json"}
                            if reply == "album_retry"
                            else {}
                        ),
                    },
                    stream=Stream(content),
                )

            async def gate():
                pass

            def factory():
                return _GatedTransport(gate, lambda: httpx.MockTransport(serve))

            stop = asyncio.get_running_loop().time() + 60
            queue = VKQueue(
                db.worker,
                evidence,
                identity_policy=policy,
                diagnostic_scope=(spec.occurrence, uuid4()),
                identity_close_until=stop,
                observation_until=stop,
            )
            wire = VKAdapter(
                Platform(
                    "vk",
                    str(spec.group),
                    "synthetic-wall",
                    "synthetic-photo",
                    True,
                    album_id,
                ),
                30,
            )
            sender = BoundVKTransport(
                spec.group,
                "synthetic-photo",
                "synthetic-wall",
                factory,
                lambda: True,
                blank_until=stop,
                close_until=stop,
                album_id=album_id,
                photo_account=spec.photo_account if album_id else None,
            )
            reader = WallRead(
                spec.group,
                "synthetic-photo",
                factory,
                clock=lambda: int(datetime.now(UTC).timestamp()),
                current=lambda: True,
            )
            from app.publication_queue import vk_diagnostics as diag

            with diag.collect(
                diag.Collector(spec.target, spec.due, *queue._diagnostic_scope)
            ):
                result, competing = await asyncio.gather(
                    VKWorker(queue, wire, sender, reader).send_once(spec.due),
                    generic.claim_send(await evidence()),
                )
            assert competing is None
            if reply == "album_blank":
                from sqlalchemy.exc import DBAPIError, NoResultFound

                from app.publication_queue.retention_catalog import (
                    PREWALL_DEFINITION_SHA,
                    PREWALL_DEFINITION_SQL,
                )
                from tools.catruler_queue_regrant import regrant

                assert result == "upload_unknown"
                assert calls == [grant_method, "image"]
                assert await db.seen(
                    "SELECT spent,balance FROM publication_f6.stock_allowance"
                ) == [(2410, 5770)]
                old = spec
                async with db.owner.connect() as conn:
                    oid = (
                        await conn.execute(
                            text(
                                "SELECT oid FROM pg_database WHERE datname=current_database()"
                            )
                        )
                    ).scalar_one()
                    await conn.rollback()
                    for name in (
                        "stock-unstarted-regrant-v3.sql",
                        "stock-prewall-regrant-v4.sql",
                    ):
                        sql = (SQL.parent / name).read_text()
                        for k, value in dict(
                            queue_database="vk_test",
                            queue_oid=str(oid),
                            queue_marker="synthetic-stock-fixture",
                            queue_owner="vk_owner",
                        ).items():
                            sql = sql.replace(f":'{k}'", f"'{value}'")
                        await script(conn, sql)
                    await conn.execute(text("SET LOCAL search_path=pg_catalog"))
                    assert (
                        await conn.execute(text(PREWALL_DEFINITION_SQL))
                    ).scalar_one() == PREWALL_DEFINITION_SHA
                    assert (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM publication_f6.prewall_archive_candidate_v1"
                            )
                        )
                    ).scalar_one() == 1
                    await conn.rollback()
                root = await db.seen("SELECT * FROM publication_f6.stock_allowance")
                intents = await db.seen(
                    "SELECT * FROM publication_f6.vk_intent ORDER BY stage,ordinal,seq"
                )
                items = await db.seen(
                    "SELECT * FROM publication_f6.generation_item ORDER BY ordinal"
                )
                admin = dict(
                    database="vk_test",
                    role="vk_owner",
                    marker="synthetic-stock-fixture",
                )
                next_due = datetime.now(UTC) + timedelta(minutes=30)
                new = replace(
                    old,
                    due=next_due,
                    deadline=next_due + timedelta(minutes=3),
                    occurrence=uuid4(),
                )

                def facts():
                    return dict(
                        provider="cloudflare",
                        account=ACCOUNT,
                        pool="fixture-pool",
                        day=old.due.date().isoformat(),
                        units="native",
                        balance=5770,
                        spent=2410,
                        coverage="isolated",
                        observed=datetime.now(UTC).isoformat(),
                        expires=new.deadline.isoformat(),
                        absolute_ceiling=5770,
                        predecessor_mode="prewall_closed",
                    )

                if datetime.now(UTC) < old.deadline:
                    with pytest.raises((RuntimeDeniedError, DBAPIError, NoResultFound)):
                        await regrant(
                            db.owner,
                            admin,
                            Plan(old, ()),
                            Plan(new, ()),
                            facts(),
                            uuid4(),
                        )
                await asyncio.sleep(
                    max(0, (old.deadline - datetime.now(UTC)).total_seconds()) + 0.2
                )
                op = uuid4()
                evidence = facts()
                result = await regrant(
                    db.owner, admin, Plan(old, ()), Plan(new, ()), evidence, op
                )
                assert result["receipt"]["predecessor_mode"] == "prewall_closed"
                assert (
                    await regrant(
                        db.owner, admin, Plan(old, ()), Plan(new, ()), evidence, op
                    )
                    == result
                )
                with pytest.raises((RuntimeDeniedError, DBAPIError, NoResultFound)):
                    await regrant(
                        db.owner, admin, Plan(old, ()), Plan(new, ()), evidence, uuid4()
                    )
                assert (
                    await db.seen("SELECT * FROM publication_f6.stock_allowance")
                    == root
                )
                assert (
                    await db.seen(
                        "SELECT * FROM publication_f6.vk_intent ORDER BY stage,ordinal,seq"
                    )
                    == intents
                )
                assert (
                    await db.seen(
                        "SELECT * FROM publication_f6.generation_item ORDER BY ordinal"
                    )
                    == items
                )
                async with db.worker.begin() as conn:
                    assert (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM publication_f6.retired_control_valid WHERE occurrence=:v"
                            ),
                            dict(v=old.occurrence),
                        )
                    ).scalar_one() == 1
                async with db.owner.begin() as conn:
                    assert (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM publication_f6.prewall_archive_valid_v1"
                            )
                        )
                    ).scalar_one() == 1
                    assert (
                        await conn.execute(
                            text(
                                "SELECT a.state,r.enabled FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) ORDER BY a.due"
                            )
                        )
                    ).all() == [("upload_unknown", False), ("pending", True)]
                # Upgrading the candidate must not rewrite a prior upload receipt
                # or permit another wall effect; the old digest stays valid.
                async with db.owner.connect() as conn:
                    old_receipt = (
                        await conn.execute(
                            text(
                                "SELECT * FROM publication_f6.prewall_archive_receipt_v1"
                            )
                        )
                    ).all()
                    old_valid = (
                        await conn.execute(
                            text(
                                "SELECT * FROM publication_f6.prewall_archive_valid_v1"
                            )
                        )
                    ).all()
                    await conn.rollback()
                    sql = (SQL.parent / "stock-preparation-archive-v5.sql").read_text()
                    for k, value in dict(
                        queue_database="vk_test",
                        queue_oid=str(oid),
                        queue_marker="synthetic-stock-fixture",
                        queue_owner="vk_owner",
                    ).items():
                        sql = sql.replace(f":'{k}'", f"'{value}'")
                    await script(conn, sql)
                    assert (
                        await conn.execute(
                            text(
                                "SELECT * FROM publication_f6.prewall_archive_receipt_v1"
                            )
                        )
                    ).all() == old_receipt
                    assert (
                        await conn.execute(
                            text(
                                "SELECT * FROM publication_f6.prewall_archive_valid_v1"
                            )
                        )
                    ).all() == old_valid
                    await conn.rollback()
                assert (
                    await regrant(
                        db.owner, admin, Plan(old, ()), Plan(new, ()), evidence, op
                    )
                    == result
                )
                with pytest.raises(DBAPIError):
                    async with db.owner.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE publication_f6.prewall_archive_receipt_v1 SET source_digest=repeat('a',64)"
                            )
                        )
                return
            if reply == "lost_ack":
                assert result != "confirmed"
                await VKWorker(queue, wire, sender, reader).send_once(spec.due)
                assert calls.count("wall.post") == 1
                assert calls.count("wall.getById") == 0
                assert await db.seen(
                    "SELECT state FROM publication_f6.appointment WHERE target=:target AND due=:due",
                    target=spec.target,
                    due=spec.due,
                ) != [("confirmed",)]
                return
            assert result == (
                "confirmed_unverified" if reply == "permuted" else "confirmed"
            )
            assert calls == (
                [grant_method, "image"] if reply == "album_retry" else []
            ) + [
                grant_method,
                "image",
                save_method,
            ] * 4 + [
                "wall.post",
                "wall.getById",
            ]
            if reply == "album_retry":
                from app.publication_queue import vk_diagnostics as diag

                async with db.owner.begin() as inspection:
                    row = (
                        await inspection.execute(
                            text(
                                "SELECT diagnostic_v3 FROM publication_f6.vk_intent "
                                "WHERE target=:target AND due=:due AND stage='temp' AND ordinal=1 "
                                "AND seq=1 AND outcome='retryable_temp' AND diagnostic_reason='temp_blank'"
                            ),
                            dict(target=spec.target, due=spec.due),
                        )
                    ).scalar_one()
                    decoded = diag.decode_capsule(
                        row, occurrence=spec.occurrence, due=spec.due
                    ).records[-1]
                    assert decoded.temp_v5.mask == 23 and decoded.temp_v5.decision == 5
                    constraint = (
                        await inspection.execute(
                            text(
                                "SELECT pg_get_expr(conbin,conrelid) FROM pg_constraint "
                                "WHERE conrelid='publication_f6.vk_intent'::regclass "
                                "AND conname='vk_intent_diagnostic_v1'"
                            )
                        )
                    ).scalar_one()
                    # Evaluate the real installed CHECK on a copied row, never
                    # modifying a sealed receipt or relying on another trigger.
                    for offset, value, expected in (
                        (200, 23, True),
                        (200, 7, False),
                        (205, 4, False),
                        (198, 30, False),
                        (204, 1, False),
                    ):
                        projected = (
                            await inspection.execute(
                                text(
                                    f"SELECT ({constraint}) FROM (SELECT changed.* FROM publication_f6.vk_intent i, "
                                    "LATERAL jsonb_populate_record(NULL::publication_f6.vk_intent, "
                                    "to_jsonb(i) || jsonb_build_object('diagnostic_v3', "
                                    "set_byte(i.diagnostic_v3,:off,:val))) changed"
                                    " WHERE i.target=:target AND i.due=:due AND i.stage='temp' "
                                    "AND i.ordinal=1 AND i.seq=1) copied"
                                ),
                                dict(
                                    target=spec.target,
                                    due=spec.due,
                                    off=offset,
                                    val=value,
                                ),
                            )
                        ).scalar_one()
                        assert projected is expected
                assert calls.count("wall.post") == 1 and calls.count(save_method) == 4
                before_retry = calls.copy()
                await VKWorker(queue, wire, sender, reader).send_once(spec.due)
                assert calls == before_retry
            if reply == "permuted":
                before_retry = calls.copy()
                await VKWorker(queue, wire, sender, reader).send_once(spec.due)
                assert calls == before_retry
            assert await db.seen(
                "SELECT state,post_id FROM publication_f6.appointment WHERE target=:target AND due=:due",
                target=spec.target,
                due=spec.due,
            ) == [("confirmed", 91)]
            async with db.owner.begin() as inspection:
                await inspection.execute(text("SET TRANSACTION READ ONLY"))
                ledger = (
                    await inspection.execute(
                        text(
                            """
                            SELECT known_post,publication_status,content_status,reason
                            FROM publication_f6.vk_identity_observation
                            WHERE target=:target AND due=:due
                            """
                        ),
                        {"target": spec.target, "due": spec.due},
                    )
                ).all()
            assert ledger == [
                (
                    (91, "confirmed", "unverified", "refs_differ")
                    if reply == "permuted"
                    else (91, "confirmed", "exact_ref_match", "exact_refs")
                )
            ]

            if daily:
                next_due = datetime.now(UTC) + timedelta(minutes=23)
                next_spec = replace(
                    spec,
                    due=next_due,
                    deadline=next_due + timedelta(minutes=3),
                    occurrence=uuid4(),
                )
                after = await regrant(
                    db.owner,
                    admin,
                    Plan(spec, ()),
                    Plan(next_spec, ()),
                    evidence_daily
                    | dict(
                        spent=4820,
                        observed=datetime.now(UTC).isoformat(),
                        expires=next_spec.deadline.isoformat(),
                        predecessor_mode="confirmed_exact",
                    ),
                    uuid4(),
                )
                assert after["receipt"]["predecessor_mode"] == "confirmed_exact"
                assert await db.seen(
                    "SELECT predecessor FROM publication_f6.appointment WHERE target=:target AND due=:due",
                    target=spec.target,
                    due=next_spec.due,
                ) == [(spec.due,)]
                assert await db.seen(
                    "SELECT spent,balance FROM publication_f6.stock_allowance"
                ) == [(4820, 9000)]
                return
            successor = stock_spec(
                spec.due + timedelta(days=1), target=spec.target, group=spec.group
            )
            plan = Plan(successor, ())
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )
            if reply == "permuted":
                with pytest.raises(RuntimeDeniedError):
                    await materialize(db.owner, admin, plan)
                expected = []
            else:
                assert await materialize(db.owner, admin, plan) == "materialized"
                expected = [(spec.due,)]
            assert (
                await db.seen(
                    """
                SELECT predecessor FROM publication_f6.appointment
                WHERE target=:target AND due=:due
                """,
                    target=successor.target,
                    due=successor.due,
                )
                == expected
            )

    asyncio.run(scenario())


@pytest.mark.parametrize("stock_installed", [False, True])
def test_s8_unmarked_generic_sender_honors_retirement_with_legacy_role(
    local_cluster, stock_installed
):
    async def scenario():
        async with database(local_cluster, install_stock=stock_installed) as db:
            due = datetime(2030, 1, 1, 10, tzinfo=UTC)
            older = due - timedelta(days=2)
            prior = dict(
                older=older,
                prepare=older - timedelta(minutes=10),
                deadline=older + timedelta(minutes=3),
                retired=older + timedelta(minutes=4),
                occurrence=uuid4(),
            )
            frames = [frame(n) for n in range(1, 5)]
            async with db.owner.begin() as conn:
                if stock_installed:
                    await script(
                        conn,
                        """
                        REVOKE EXECUTE ON FUNCTION publication_f6.is_stock_key_v1(text,timestamptz)
                        FROM catruler_queue_worker
                    """,
                    )
                await conn.execute(
                    text(
                        """
                        UPDATE publication_f6.appointment
                        SET state='ready',epoch=1,wall_group_id=900,prepare_started=true,
                            frames=CAST(:frames AS bytea[]),caption=:caption,frame_hashes=CAST(:hashes AS text[])
                        WHERE target='untouched' AND due=:due
                    """
                    ),
                    dict(
                        due=due,
                        frames=frames,
                        caption=CAPTION.decode(),
                        hashes=[digest(item) for item in frames],
                    ),
                )
                for sql in (
                    """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state)
                       VALUES('untouched',:older,:prepare,:deadline,'missed')""",
                    """INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled)
                       VALUES('untouched',:older,repeat('e',64),false)""",
                    """INSERT INTO publication_f6.event(target,due,at,kind)
                       VALUES('untouched',:older,:prepare,'scheduled')""",
                ):
                    await conn.execute(text(sql), prior)
            queue = Queue(db.worker, fixture_clock=lambda: due)
            evidence = Evidence(
                "untouched",
                1,
                ACCOUNT,
                "cf_flux_klein",
                due + timedelta(minutes=1),
                True,
                True,
                900,
            )
            assert await queue.claim_send(evidence) is None
            async with db.owner.begin() as conn:
                await conn.execute(
                    text(
                        """INSERT INTO publication_f6.retired_control
                           (target,due,plan_hash,occurrence,retired_at,reason)
                           VALUES('untouched',:older,repeat('e',64),:occurrence,:retired,'pre_dispatch_unstarted')"""
                    ),
                    prior,
                )
            claim = await queue.claim_send(evidence)
            assert claim is not None and claim.due == due

    asyncio.run(scenario())


def test_s4_cutoff_after_visible_probe_commit(local_cluster, monkeypatch):
    from app.publication_queue import stock_authority
    from app.services.cloudflare_billing_evidence import SubscriptionEvidence

    async def scenario():
        async with database(local_cluster) as db:
            yesterday = datetime.now(UTC).date() - timedelta(days=1)
            due = datetime.combine(yesterday, time(hour=12), UTC)
            job = await db.materialize(publish_at=due)
            spec = job.spec
            ticket = await job.repo.claim(job.permit("claim"))
            job.now = spec.prepare_at + timedelta(seconds=959)
            before_cutoff = job.now
            commits = 0

            class Clock(datetime):
                @classmethod
                def now(cls, tz=None):
                    return job.now

            class CutoffEngine:
                connect = db.worker.connect

                @asynccontextmanager
                async def begin(self):
                    nonlocal commits
                    async with db.worker.begin() as conn:
                        yield conn
                    commits += 1
                    if commits == 1:
                        assert await db.seen(
                            "SELECT probe_no,consumed_at,finished_at FROM publication_f6.stock_probe"
                        ) == [(1, before_cutoff, None)]
                        job.now = spec.prepare_at + timedelta(seconds=960)

            def denied_secret():
                pytest.fail("read credential after probe cutoff")

            async def denied_get(*args, **kwargs):
                pytest.fail("dispatched GET after probe cutoff")

            monkeypatch.setattr(SubscriptionEvidence, "_fetch", denied_get)
            monkeypatch.setattr(stock_authority, "datetime", Clock)
            monkeypatch.setattr(stock_authority, "validate_grant", lambda *_: GRANT)
            job.repo.engine = CutoffEngine()
            authority = stock_authority.StockAuthority(
                job.repo,
                mode="prepare-run",
                ticket=ticket,
                check_host=lambda: {},
                read_secret=denied_secret,
            )
            request = dict(
                plan=spec.plan_hash(),
                occurrence=str(spec.occurrence),
                challenge=str(uuid4()),
                phase="bootstrap",
                owner=str(ticket.owner),
                attempt=None,
                run=None,
            )
            with pytest.raises(PrepBlockedError):
                await authority.issue(request)
            with pytest.raises(PrepBlockedError):
                await authority.issue(request | dict(challenge=str(uuid4())))
            assert commits == 2  # Consume, then terminal denial. No refund or replay.
            assert (
                await db.seen(
                    """SELECT probe_no,consumed_at,finished_at IS NOT NULL,observed_at,expires_at
                   FROM publication_f6.stock_probe"""
                )
                == [(1, before_cutoff, True, None, None)]
            )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "cut",
    ["concurrent", "committed", "absent", "probe", "old_claim", "margin", "album_full"],
)
def test_resume_same_allowance_atomic_readback(local_cluster, cut):
    from app.publication_queue.runtime import RuntimeDeniedError
    from app.publication_queue.stock_authority import validate_grant
    from tools.catruler_queue_install import (
        _commit_or_reconcile,
        _resume_transaction,
        continuation,
    )

    async def scenario():
        async with database(
            local_cluster,
            ready_transfer_installed=cut == "album_full",
            accepted_incident_installed=cut == "album_full",
        ) as db:
            now = datetime.now(UTC)
            old_at = now - timedelta(minutes=10)
            due = now + (
                timedelta(minutes=22, seconds=25)
                if cut == "margin"
                else timedelta(minutes=30)
            )
            if (old_at - timedelta(minutes=23)).date() != (
                due + timedelta(minutes=5)
            ).date():
                pytest.skip("fixture needs both preparation windows on one UTC day")
            appt = await db.materialize(
                id=209710041,
                balance=5770,
                publish_at=old_at,
                resume=True,
                album_id=312751487 if cut == "album_full" else None,
            )
            old = appt.spec
            new = replace(
                old,
                occurrence=uuid4(),
                due=due,
                deadline=due + timedelta(minutes=5),
                source="f" * 40,
                identity_source_tree="e" * 40,
                image="sha256:" + "d" * 64,
            )
            evidence = {
                k: db.old_grant[k]
                for k in ("account", "provider", "pool", "balance", "day", "units")
            }
            evidence.update(
                coverage="isolated",
                spent=0,
                observed=now.isoformat(),
                expires=new.deadline.isoformat(),
            )
            op = uuid4()

            def derive(operation, inputs="a" * 64):
                return continuation(old, new, db.old_grant, evidence, operation, inputs)

            c, grant = derive(op)
            assert (
                derive(op, "b" * 64)[0]["continuation_digest"]
                == c["continuation_digest"]
            )
            async with db.owner.connect() as conn:
                oid = (
                    await conn.execute(
                        text(
                            "SELECT oid FROM pg_database WHERE datname=current_database()"
                        )
                    )
                ).scalar_one()
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )

            async def submit(
                c, grant, write=True, *, probe=False, engine=None, expected_oid=oid
            ):
                return await _resume_transaction(
                    engine or db.owner,
                    admin,
                    old,
                    new,
                    db.old_grant,
                    c,
                    grant,
                    write=write,
                    oid=expected_oid,
                    probe=probe,
                )

            sealed = await db.seen("SELECT * FROM publication_f6.stock_allowance")
            old_rows = await db.seen("SELECT * FROM publication_f6.stock_scope")
            with pytest.raises(RuntimeDeniedError):
                await submit(c, grant, expected_oid=oid + 1)
            if cut in ("probe", "old_claim", "margin"):
                async with db.owner.begin() as writer:
                    if cut == "probe":
                        await writer.execute(
                            text(
                                """INSERT INTO publication_f6.stock_probe
                            (target,due,claim,probe_no,consumed_at) VALUES
                            (:target,:old_due,:operation_id,1,clock_timestamp())"""
                            ),
                            c,
                        )
                    if cut == "old_claim":
                        await writer.execute(
                            text(
                                """UPDATE publication_f6.stock_scope
                            SET claim=:operation_id,claimed_at=clock_timestamp()
                            WHERE target=:target AND due=:old_due"""
                            ),
                            c,
                        )
                    pending = asyncio.create_task(submit(c, grant))
                    await asyncio.sleep(0)
                with pytest.raises(RuntimeDeniedError):
                    await pending
                assert not await db.seen("SELECT * FROM publication_f6.retired_control")
                assert not await db.seen(
                    "SELECT * FROM publication_f6.stock_allowance_continuation"
                )
                return
            # Deliberately fail the final grant readback, after both appointments were written.
            with pytest.raises(Exception):
                await submit(c, db.old_grant)
            assert await db.seen("SELECT * FROM publication_f6.retired_control") == []
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.stock_allowance_continuation"
                )
                == []
            )
            if cut == "concurrent":
                other = derive(uuid4())
                results = await asyncio.gather(
                    submit(c, grant), submit(*other), return_exceptions=True
                )
                assert results.count(True) == 1
                assert isinstance(results[1 - results.index(True)], RuntimeDeniedError)
                if results[1] is True:
                    c, grant = other
            elif cut == "album_full":
                assert await submit(c, grant)
            else:
                calls = []

                async def transaction(write, probe=False):
                    engine = (
                        db.owner
                        if calls
                        else CutEngine(db.owner, committed=cut == "committed")
                    )
                    calls.append((write, probe))
                    return await submit(c, grant, write, probe=probe, engine=engine)

                await _commit_or_reconcile(transaction, True)
                assert calls == [(True, False), (False, True)] + (
                    [(True, False)] if cut == "absent" else []
                )
            await submit(c, grant, False)
            with pytest.raises(RuntimeDeniedError):
                await submit(*derive(uuid4()))
            assert (
                await db.seen("SELECT * FROM publication_f6.stock_allowance") == sealed
            )
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.stock_scope WHERE due=:due",
                    due=old.due,
                )
                == old_rows
            )
            async with db.worker.begin() as conn:
                await conn.execute(text("SET LOCAL join_collapse_limit = 3"))
                await conn.execute(text("SET LOCAL from_collapse_limit = 4"))
                assert (await conn.execute(PLANNER_LIMITS)).one() == ("3", "4")
                scope, t = await StockRepository(db.worker, new).bound(
                    conn, locked=True
                )
                assert (await conn.execute(PLANNER_LIMITS)).one() == ("3", "4")
                assert validate_grant(new, grant, scope, t) == c["grant_digest"]
                with pytest.raises(Exception):
                    validate_grant(new, db.old_grant, scope, t)
                for key in (
                    "base",
                    "continuation",
                    "evidence",
                    "operation_id",
                    "profile",
                    "cost_contract",
                ):
                    with pytest.raises(PrepBlockedError):
                        validate_grant(new, grant | {key: "0" * 64}, scope, t)
                with pytest.raises(PrepBlockedError):
                    validate_grant(new, grant, scope, scope.grant_expires)
                assert (
                    (
                        await conn.execute(
                            text(
                                """SELECT
                  has_table_privilege(current_user,'publication_f6.stock_allowance_continuation','SELECT'),
                  has_table_privilege(current_user,'publication_f6.stock_allowance_continuation','INSERT,UPDATE,DELETE,TRUNCATE')
                """
                            )
                        )
                    ).one()
                    == (True, False)
                )
            from sqlalchemy.exc import DBAPIError

            for engine, statements in [
                (db.owner, ["DELETE FROM", "TRUNCATE"]),
                (db.worker, ["DELETE FROM", "TRUNCATE"]),
            ]:
                for stmt in statements:
                    with pytest.raises(DBAPIError) as error:
                        async with engine.begin() as conn:
                            await conn.execute(
                                text(
                                    stmt
                                    + " publication_f6.stock_allowance_continuation"
                                )
                            )
                    assert error.value.orig.sqlstate == (
                        "23514" if engine is db.owner else "42501"
                    )

    asyncio.run(scenario())


def test_continuation_migration_populated_v1(local_cluster):
    import asyncpg

    async def scenario():
        async with database(local_cluster, continuation_installed=False) as db:
            appt = await db.materialize()
            snapshots = [
                await db.seen(f"SELECT * FROM publication_f6.{table}")
                for table in ("stock_scope", "stock_allowance")
            ]
            migration = (SQL.parent / "stock-allowance-continuation-v1.sql").read_text()
            admin_marker = "synthetic-stock-fixture"
            async with db.owner.connect() as conn:
                oid = (
                    await conn.execute(
                        text(
                            "SELECT oid FROM pg_database WHERE datname=current_database()"
                        )
                    )
                ).scalar_one()
                await conn.rollback()

                def target(database, expected_oid, marker, owner="vk_owner"):
                    return (
                        migration.replace(":'queue_database'", f"'{database}'")
                        .replace(":'queue_oid'", f"'{expected_oid}'")
                        .replace(":'queue_marker'", f"'{marker}'")
                        .replace(":'queue_owner'", f"'{owner}'")
                    )

                for wrong in [
                    ("vk_test", oid + 1, admin_marker),
                    ("wrong", oid, admin_marker),
                    ("vk_test", oid, "wrong"),
                    ("vk_test", oid, admin_marker, "wrong_owner"),
                ]:
                    with pytest.raises(asyncpg.RaiseError, match="identity denied"):
                        await script(conn, target(*wrong))
                    await script(conn, "ROLLBACK")
                fixture_ddl = target("vk_test", oid, admin_marker)
                # A separately authenticated DDL-capable principal is not the
                # authorized owner even if the other target pins are correct.
                wrong_role = "wrong_ddl_" + uuid4().hex
                async with db.owner.begin() as admin:
                    await script(admin, f"CREATE ROLE {wrong_role} LOGIN SUPERUSER")
                wrong_engine = create_async_engine(
                    local_cluster.set(username=wrong_role),
                    hide_parameters=True,
                    connect_args={"ssl": False, "timeout": 3, "password": ""},
                )
                try:
                    async with wrong_engine.connect() as wrong_conn:
                        for claimed_owner in ("vk_owner", wrong_role):
                            with pytest.raises(
                                asyncpg.RaiseError, match="identity denied"
                            ):
                                await script(
                                    wrong_conn,
                                    target("vk_test", oid, admin_marker, claimed_owner),
                                )
                            await script(wrong_conn, "ROLLBACK")
                finally:
                    await wrong_engine.dispose()
                    async with db.owner.begin() as admin:
                        await script(admin, f"DROP ROLE {wrong_role}")
                with pytest.raises(
                    asyncpg.DivisionByZeroError, match="division by zero"
                ):
                    await script(
                        conn, fixture_ddl.replace("COMMIT;", "SELECT 1/0; COMMIT;")
                    )
                await script(conn, "ROLLBACK")
                assert not (
                    await conn.execute(
                        text(
                            "SELECT to_regclass('publication_f6.stock_allowance_continuation') IS NOT NULL"
                        )
                    )
                ).scalar_one()
                await conn.rollback()
                await script(conn, fixture_ddl)
            assert [
                await db.seen(f"SELECT * FROM publication_f6.{table}")
                for table in ("stock_scope", "stock_allowance")
            ] == snapshots
            # Preserve the exact v1 migration checks above, then deploy the
            # additive v2 migration required by the current worker scope.
            daily_migration = (SQL.parent / "stock-daily-regrant-v2.sql").read_text()
            daily_migration = (
                daily_migration.replace(":'queue_database'", "'vk_test'")
                .replace(":'queue_oid'", f"'{oid}'")
                .replace(":'queue_marker'", f"'{admin_marker}'")
                .replace(":'queue_owner'", "'vk_owner'")
            )
            async with db.owner.connect() as conn:
                await script(conn, daily_migration)
            async with db.worker.begin() as conn:
                await conn.execute(text("SET LOCAL join_collapse_limit = 3"))
                await conn.execute(text("SET LOCAL from_collapse_limit = 4"))
                assert (await conn.execute(PLANNER_LIMITS)).one() == ("3", "4")
                scope, _ = await appt.repo.bound(conn)
                assert (await conn.execute(PLANNER_LIMITS)).one() == ("3", "4")
                assert scope.operation_id is None and scope.grant_digest == GRANT

    asyncio.run(scenario())


def test_bound_statement_timeout_restores_planner_limits_on_rollback(local_cluster):
    from sqlalchemy.exc import DBAPIError

    async def scenario():
        async with database(local_cluster) as db:
            appt = await db.materialize()
            async with db.worker.connect() as conn:
                async with conn.begin():
                    await conn.execute(text("SET join_collapse_limit = 3"))
                    await conn.execute(text("SET from_collapse_limit = 4"))
                    assert (await conn.execute(PLANNER_LIMITS)).one() == ("3", "4")
                async with db.owner.begin() as blocker:
                    await blocker.execute(
                        text(
                            "LOCK TABLE publication_f6.stock_scope "
                            "IN ACCESS EXCLUSIVE MODE"
                        )
                    )
                    with pytest.raises(DBAPIError) as error:
                        async with conn.begin():
                            await conn.execute(text("SET LOCAL lock_timeout = 0"))
                            await appt.repo.bound(conn)
                    assert error.value.orig.sqlstate == "57014"
                assert (await conn.execute(PLANNER_LIMITS)).one() == ("3", "4")

    asyncio.run(scenario())


def test_preflight_actual_helper_worker_role(local_cluster, tmp_path):
    """Literal child protocol and DB identity. Installed systemd parity is T13."""
    import shutil
    import socket
    import sys

    from app.publication_queue.vk_queue import (
        _FINISH_UNKNOWN_IDENTITY,
        _READ_AVAILABLE,
        _RECORD_IDENTITY,
        _RESERVE_IDENTITY,
    )

    if os.getuid() != 0 and not shutil.which("podman"):
        pytest.skip("protected reader needs mapped root")

    async def scenario():
        async with database(local_cluster) as db:
            job = await db.materialize(id=209710041, host=socket.gethostname())
            async with db.owner.begin() as conn:
                await script(
                    conn,
                    f"""
                    REVOKE SELECT ON publication_f6.vk_identity_observation,
                       publication_f6.vk_identity_read_lifecycle FROM catruler_queue_worker;
                    GRANT UPDATE ON publication_f6.vk_intent TO catruler_queue_worker;
                    GRANT INSERT ON publication_f6.vk_verify_observation TO catruler_queue_worker;
                    GRANT EXECUTE ON FUNCTION {_READ_AVAILABLE},{_RESERVE_IDENTITY},
                       {_FINISH_UNKNOWN_IDENTITY},{_RECORD_IDENTITY} TO catruler_queue_worker;
                """,
                )
            spec = job.spec
            before = await db.seen(
                "SELECT * FROM publication_f6.appointment ORDER BY target"
            )
            now = datetime.now(UTC)
            until = now + timedelta(minutes=5)
            db_record = dict(
                host=local_cluster.query["host"],
                port=int(local_cluster.query["port"]),
                role=spec.db_role,
                database=spec.database,
                password_fd=None,
                marker="synthetic-stock-fixture",
            )
            provider = dict(
                account=spec.generation_account,
                token_fd=None,
                direct_workers_ai=False,
                hard_free_cap=None,
                plan_change_controlled=False,
                allow_unknown_headroom=False,
                known_exhausted=None,
                verified_at=now.isoformat(),
                valid_until=until.isoformat(),
            )
            provision = dict(
                plan_hash=spec.plan_hash(),
                source=spec.source,
                image=spec.image,
                host=spec.host,
                restore_generation=spec.restore_floor,
                old_publisher_disabled=True,
                exclusive_authority=True,
                verified_at=now.isoformat(),
                valid_until=until.isoformat(),
                identity_source_tree=spec.identity_source_tree,
                queue_db=db_record,
                app_db=db_record | dict(database="unopened"),
                provider=provider,
                photo=dict(initial=True, path="/unopened", uid=1, ino=1, dev=1),
                community_key_fd=None,
                reader=dict(
                    group=spec.group,
                    source=spec.reader_source,
                    anchor=193,
                    token_fd=None,
                ),
            )
            spec_file = tmp_path / "spec"
            spec_file.write_text(json.dumps(spec.protected_fields(), default=str))
            spec_file.chmod(0o600)
            prefix = [] if os.getuid() == 0 else ["podman", "unshare"]
            for change in (
                {},
                {"queue_db": db_record | dict(role="stock_observer")},
                {"queue_db": db_record | dict(marker="wrong-fixture-marker")},
                {"identity_source_tree": "0" * 40},
            ):
                payload = tmp_path / "provision"
                payload.write_bytes(canonical(provision | change))
                payload.chmod(0o600)
                # The shell opens the two protected inputs after entering the user namespace.
                proc = await asyncio.create_subprocess_exec(
                    *prefix,
                    "/bin/sh",
                    "-c",
                    'exec "$1" -s -B -m tools.catruler_queue_run preflight --spec-fd 3 --provision-fd 4 3<"$2" 4<"$3"',
                    "fixture",
                    sys.executable,
                    str(spec_file),
                    str(payload),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                output, _ = await asyncio.wait_for(proc.communicate(), 15)
                assert (output, proc.returncode) == (
                    (b"not_admitted\n", 1) if change else (b"preflight_ok\n", 0)
                )
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.appointment ORDER BY target"
                )
                == before
            )
            for table in (
                "stock_probe",
                "stock_attempt",
                "caption_attempt",
                "vk_intent",
                "vk_run",
            ):
                assert not await db.seen(f"SELECT * FROM publication_f6.{table}")

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "case", ["direct", "restored_continuation", "dirty_probe", "race"]
)
def test_unstarted_regrant_v3_preserves_shared_root(local_cluster, case):
    """Populate v2 first; apply owner-only v3; never mint a second daily root."""
    import asyncpg
    from sqlalchemy.exc import DBAPIError, NoResultFound

    from app.publication_queue.runtime import RuntimeDeniedError
    from app.publication_queue.stock_authority import validate_grant
    from tools.catruler_queue_install import continuation
    from tools.catruler_queue_regrant import regrant

    async def scenario():
        async with database(
            local_cluster,
            ready_transfer_installed=True,
            accepted_incident_installed=True,
        ) as db:

            async def retired_count(occ):
                # Full-schema view executes the protected worker function.
                # The generic observer intentionally lacks EXECUTE; do not
                # grant it new privileges for a test.
                async with db.worker.begin() as conn:
                    await conn.execute(text("SET TRANSACTION READ ONLY"))
                    return (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM publication_f6.retired_control_valid WHERE occurrence=:occ"
                            ),
                            dict(occ=occ),
                        )
                    ).scalar_one()

            now = datetime.now(UTC)
            if (now - timedelta(minutes=80)).date() != (
                now + timedelta(minutes=40)
            ).date():
                pytest.skip("fixture requires single UTC day")
            old = (
                await db.materialize(
                    id=209710041,
                    balance=5770,
                    resume=True,
                    publish_at=now - timedelta(minutes=45),
                    album_id=312751487,
                )
            ).spec
            old_grant = db.old_grant
            if case == "restored_continuation":
                # Restore a historical exact continuation receipt using only
                # fixture-owner seed logic, with current live clocks unchanged.
                prior = replace(
                    old,
                    due=now - timedelta(minutes=8),
                    deadline=now - timedelta(minutes=3),
                    occurrence=uuid4(),
                    source="d" * 40,
                    identity_source_tree="e" * 40,
                    image="sha256:" + "f" * 64,
                )
                observation = old.deadline + timedelta(seconds=1)
                assert observation < prior.prepare_at < prior.deadline < now
                history_evidence = {
                    k: old_grant[k]
                    for k in ("account", "provider", "pool", "balance", "day", "units")
                } | {
                    "coverage": "isolated",
                    "spent": 0,
                    "observed": observation.isoformat(),
                    "expires": prior.deadline.isoformat(),
                }
                c, prior_grant = continuation(
                    old, prior, old_grant, history_evidence, uuid4(), "e" * 64
                )
                vals = c | {
                    "prepare": prior.prepare_at,
                    "deadline": prior.deadline,
                    "source": prior.source,
                    "retired": observation,
                }
                async with db.owner.begin() as conn:
                    # Historical-only restore, equivalent to the prior fixture
                    # roster seeding in materialize(); all product guards are
                    # enabled before the actual migration/regrant under test.
                    await conn.execute(
                        text(
                            """
                        INSERT INTO publication_f6.retired_control
                          (target,due,plan_hash,occurrence,retired_at,reason)
                        VALUES (:target,:old_due,:old_plan,:old_occurrence,:retired,'pre_dispatch_unstarted')
                    """
                        ),
                        vals,
                    )
                    await conn.execute(
                        text(
                            """
                        UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due)=(:target,:old_due)
                    """
                        ),
                        vals,
                    )
                    await conn.execute(
                        text(
                            """
                        UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:old_due)
                    """
                        ),
                        vals,
                    )
                    guards = (
                        ("vk_identity_policy", "vk_identity_policy_new_only"),
                        ("stock_plan", "stock_plan_new"),
                        ("stock_scope", "stock_scope_new"),
                        ("stock_allowance_continuation", "stock_continuation_guard"),
                    )
                    for table, trigger in guards:
                        await script(
                            conn,
                            f"ALTER TABLE publication_f6.{table} DISABLE TRIGGER {trigger}",
                        )
                    for sql in (
                        """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                           VALUES (:target,:new_due,:prepare,:deadline)""",
                        """INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled)
                           VALUES (:target,:new_due,:new_plan,true)""",
                        """INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
                           VALUES (:target,:new_due,:prepare,:deadline,:new_plan,1,:new_occurrence)""",
                        """INSERT INTO publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,
                             policy_version,source_sha,source_tree,installed_oci)
                           VALUES (:target,:new_due,:new_plan,:new_occurrence,1,:source,:new_tree,:new_image)""",
                        """INSERT INTO publication_f6.stock_plan(target,due,plan_hash)
                           VALUES (:target,:new_due,:new_plan)""",
                        """INSERT INTO publication_f6.event(target,due,at,kind)
                           VALUES (:target,:new_due,:prepare,'scheduled')""",
                        """INSERT INTO publication_f6.stock_scope(target,due,plan_hash,occurrence,source_tree,
                             installed_oci,provider,account,pool,utc_day,units,profile,allocation_digest,
                             grant_digest,grant_expires)
                           VALUES (:target,:new_due,:new_plan,:new_occurrence,:new_tree,:new_image,
                             :provider,:account,:pool,:utc_day,:units,:new_profile,:continuation_digest,
                             :grant_digest,:deadline)""",
                    ):
                        await conn.execute(text(sql), vals)
                    await conn.execute(
                        text(
                            "INSERT INTO publication_f6.stock_allowance_continuation ("
                            + ",".join(c)
                            + ") VALUES ("
                            + ",".join(":" + k for k in c)
                            + ")"
                        ),
                        c,
                    )
                    for table, trigger in reversed(guards):
                        await script(
                            conn,
                            f"ALTER TABLE publication_f6.{table} ENABLE TRIGGER {trigger}",
                        )
                assert await retired_count(old.occurrence) == 1
                assert (
                    await db.seen(
                        """SELECT s.allocation_digest=x.allocation_digest
                       FROM publication_f6.stock_scope s JOIN publication_f6.stock_allowance x
                       USING(provider,account,pool,utc_day) WHERE s.occurrence=:occ""",
                        occ=prior.occurrence,
                    )
                    == [(False,)]
                )
                old = prior
                old_grant = prior_grant

            root = await db.seen("SELECT * FROM publication_f6.stock_allowance")
            prior_continuations = await db.seen(
                "SELECT * FROM publication_f6.stock_allowance_continuation"
            )
            prior_regrants = await db.seen(
                "SELECT * FROM publication_f6.stock_daily_regrant_v2"
            )
            prior_retired = await db.seen(
                "SELECT * FROM publication_f6.retired_control"
            )
            migration = (SQL.parent / "stock-unstarted-regrant-v3.sql").read_text()
            async with db.owner.connect() as conn:
                oid = (
                    await conn.execute(
                        text(
                            "SELECT oid FROM pg_database WHERE datname=current_database()"
                        )
                    )
                ).scalar_one()
                await conn.rollback()

                def ddl(expected_oid):
                    return (
                        migration.replace(":'queue_database'", "'vk_test'")
                        .replace(":'queue_oid'", f"'{expected_oid}'")
                        .replace(":'queue_marker'", "'synthetic-stock-fixture'")
                        .replace(":'queue_owner'", "'vk_owner'")
                    )

                with pytest.raises(asyncpg.RaiseError, match="identity denied"):
                    await script(conn, ddl(oid + 1))
                await script(conn, "ROLLBACK")
                with pytest.raises(asyncpg.DivisionByZeroError):
                    await script(
                        conn, ddl(oid).replace("COMMIT;", "SELECT 1/0; COMMIT;")
                    )
                await script(conn, "ROLLBACK")
                await script(conn, ddl(oid))
                with pytest.raises(asyncpg.RaiseError, match="preimage denied"):
                    await script(conn, ddl(oid))
                await script(conn, "ROLLBACK")
            assert await db.seen("SELECT * FROM publication_f6.stock_allowance") == root
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.stock_allowance_continuation"
                )
                == prior_continuations
            )
            assert (
                await db.seen("SELECT * FROM publication_f6.stock_daily_regrant_v2")
                == prior_regrants
            )
            assert (
                await db.seen("SELECT * FROM publication_f6.retired_control")
                == prior_retired
            )
            if case == "dirty_probe":
                async with db.owner.begin() as conn:
                    await conn.execute(
                        text(
                            """
                        INSERT INTO publication_f6.stock_probe(target,due,claim,probe_no,consumed_at)
                        VALUES (:target,:due,:claim,1,clock_timestamp())
                    """
                        ),
                        dict(target=old.target, due=old.due, claim=uuid4()),
                    )
            due = datetime.now(UTC) + timedelta(minutes=30)
            new = replace(
                old,
                due=due,
                deadline=due + timedelta(minutes=5),
                occurrence=uuid4(),
                source="9" * 40,
                identity_source_tree="8" * 40,
                image="sha256:" + "7" * 64,
            )
            evidence = {
                k: old_grant[k]
                for k in ("provider", "account", "pool", "balance", "day", "units")
            } | {
                "spent": 0,
                "coverage": "isolated",
                "observed": datetime.now(UTC).isoformat(),
                "expires": new.deadline.isoformat(),
                "absolute_ceiling": 5770,
                "predecessor_mode": "unstarted_exact",
            }
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )

            async def submit(op, spec=new, data=evidence):
                return await regrant(
                    db.owner, admin, Plan(old, ()), Plan(spec, ()), data, op
                )

            if case == "dirty_probe":
                with pytest.raises(NoResultFound):
                    await submit(uuid4())
                assert (
                    await db.seen("SELECT * FROM publication_f6.retired_control")
                    == prior_retired
                )
                assert (
                    await db.seen("SELECT * FROM publication_f6.stock_daily_regrant_v2")
                    == prior_regrants
                )
                assert (
                    await db.seen("SELECT * FROM publication_f6.stock_allowance")
                    == root
                )
                return
            op = uuid4()
            if case == "race":
                other_op = uuid4()
                results = await asyncio.gather(
                    submit(op), submit(other_op), return_exceptions=True
                )
                winners = [i for i, v in enumerate(results) if isinstance(v, dict)]
                assert len(winners) == 1
                assert isinstance(results[1 - winners[0]], Exception)
                if winners[0] == 1:
                    op = other_op
                receipt = results[winners[0]]
            else:
                receipt = await submit(op)
            assert receipt["receipt"]["predecessor_mode"] == "unstarted_exact"
            assert (
                receipt["receipt"]["opening_spent"] == 0
                and receipt["receipt"]["absolute_ceiling"] == 5770
            )
            assert await submit(op) == receipt
            with pytest.raises(RuntimeDeniedError):
                await submit(uuid4())
            assert await db.seen("SELECT * FROM publication_f6.stock_allowance") == root
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.stock_allowance_continuation"
                )
                == prior_continuations
            )
            assert await db.seen(
                "SELECT count(*) FROM publication_f6.stock_daily_regrant_v2"
            ) == [(1,)]
            assert await retired_count(old.occurrence) == 1
            # Challenge the independent SQL trigger directly. BEFORE INSERT
            # must reject a false proof even before duplicate-key enforcement.
            with pytest.raises(
                DBAPIError, match="daily regrant predecessor proof denied"
            ):
                async with db.owner.begin() as conn:
                    row = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT * FROM publication_f6.stock_daily_regrant_v2"
                                )
                            )
                        )
                        .mappings()
                        .one()
                    )
                    bad = dict(row) | {
                        "operation_id": uuid4(),
                        "input_digest": "1" * 64,
                        "proof_digest": "0" * 64,
                    }
                    await conn.execute(
                        text(
                            "INSERT INTO publication_f6.stock_daily_regrant_v2 ("
                            + ",".join(bad)
                            + ") VALUES ("
                            + ",".join(":" + k for k in bad)
                            + ")"
                        ),
                        bad,
                    )
            with pytest.raises(DBAPIError, match="daily regrant is immutable"):
                async with db.owner.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE publication_f6.stock_daily_regrant_v2 SET proof_digest=proof_digest"
                        )
                    )
            assert await submit(op) == receipt
            assert await db.seen(
                "SELECT count(*) FROM publication_f6.runtime_arm WHERE enabled AND target=:t",
                t=new.target,
            ) == [(1,)]
            async with db.worker.begin() as conn:
                await conn.execute(text("SET TRANSACTION READ ONLY"))
                scope, pg_now = await StockRepository(db.worker, new).bound(conn)
                validate_grant(new, receipt["grant"], scope, pg_now)
                assert (scope.spent, scope.balance, scope.absolute_ceiling) == (
                    0,
                    5770,
                    5770,
                )
                assert not (
                    await conn.execute(
                        text(
                            "SELECT has_table_privilege(current_user,'publication_f6.stock_daily_regrant_v2','INSERT,UPDATE,DELETE,TRUNCATE')"
                        )
                    )
                ).scalar_one()

    asyncio.run(scenario())


def test_unstarted_v3_migration_preserves_populated_regrant(local_cluster):
    """Existing successful v2 owner receipt and positive debits survive v3."""
    from tools.catruler_queue_regrant import regrant

    async def scenario():
        async with database(
            local_cluster,
            ready_transfer_installed=True,
            accepted_incident_installed=True,
        ) as db:
            now = datetime.now(UTC)
            if (now - timedelta(minutes=45)).date() != (
                now + timedelta(minutes=40)
            ).date():
                pytest.skip("fixture requires single UTC day")
            job = await db.materialize(
                id=209710041,
                resume=True,
                balance=5770,
                publish_at=now - timedelta(minutes=10),
                album_id=312751487,
            )
            await job.start()
            await job.caption()
            for ordinal in range(1, 5):
                await job.finish(
                    await job.attempt(ordinal),
                    None,
                    fate="unknown",
                    reason="transport_error",
                )
            due = datetime.now(UTC) + timedelta(minutes=30)
            successor = replace(
                job.spec,
                occurrence=uuid4(),
                due=due,
                deadline=due + timedelta(minutes=5),
            )
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )
            op = uuid4()
            evidence = dict(
                provider="cloudflare",
                account=ACCOUNT,
                pool="fixture-pool",
                day=job.spec.due.date().isoformat(),
                units="native",
                balance=5770,
                spent=2410,
                coverage="isolated",
                observed=datetime.now(UTC).isoformat(),
                expires=successor.deadline.isoformat(),
                absolute_ceiling=5770,
                predecessor_mode="marked_quarantined",
            )
            receipt = await regrant(
                db.owner, admin, Plan(job.spec, ()), Plan(successor, ()), evidence, op
            )
            tables = (
                "stock_allowance",
                "stock_scope",
                "stock_attempt",
                "stock_daily_regrant_v2",
                "retired_control",
            )
            before = [
                await db.seen(f"SELECT * FROM publication_f6.{table}")
                for table in tables
            ]
            assert await db.seen(
                "SELECT spent,balance FROM publication_f6.stock_allowance"
            ) == [(2410, 5770)]
            async with db.owner.connect() as conn:
                oid = (
                    await conn.execute(
                        text(
                            "SELECT oid FROM pg_database WHERE datname=current_database()"
                        )
                    )
                ).scalar_one()
                await conn.rollback()
                migration = (SQL.parent / "stock-unstarted-regrant-v3.sql").read_text()
                migration = (
                    migration.replace(":'queue_database'", "'vk_test'")
                    .replace(":'queue_oid'", f"'{oid}'")
                    .replace(":'queue_marker'", "'synthetic-stock-fixture'")
                    .replace(":'queue_owner'", "'vk_owner'")
                )
                await script(conn, migration)
            assert [
                await db.seen(f"SELECT * FROM publication_f6.{table}")
                for table in tables
            ] == before
            assert (
                await regrant(
                    db.owner,
                    admin,
                    Plan(job.spec, ()),
                    Plan(successor, ()),
                    evidence,
                    op,
                )
                == receipt
            )
            async with db.worker.begin() as conn:
                await conn.execute(text("SET TRANSACTION READ ONLY"))
                from app.publication_queue.stock_authority import validate_grant

                scope, pg_now = await StockRepository(db.worker, successor).bound(conn)
                validate_grant(successor, receipt["grant"], scope, pg_now)
                assert scope.spent == 2410 and scope.balance == 5770

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "case",
    ["claim_only", "bootstrap_only", "caption_unknown", "partial_images", "open_wire"],
)
def test_closed_preparation_v5_regrant(local_cluster, case):
    from app.publication_queue.retention_catalog import (
        PREPARATION_DEFINITION_SHA,
        PREWALL_DEFINITION_SQL,
    )
    from tools.catruler_queue_regrant import regrant

    async def scenario():
        async with database(
            local_cluster,
            ready_transfer_installed=True,
            accepted_incident_installed=True,
        ) as db:
            job = await db.materialize(
                id=209710041,
                resume=True,
                balance=5770,
                publish_at=datetime.now(UTC) - timedelta(minutes=10),
                album_id=312751487,
            )
            if case == "claim_only":
                job.ticket = await job.repo.claim(job.permit("claim"))
            else:
                await job.start()
            spent = 0
            if case == "caption_unknown":
                assert (
                    await job.finish(
                        await job.attempt(0), None, fate="unknown", reason="unconfirmed"
                    )
                    == "unknown"
                )
                spent = 730
            elif case == "partial_images":
                await job.caption()
                assert await job.finish(await job.attempt(1), frame(1)) == "winner"
                assert (
                    await job.finish(
                        await job.attempt(2), None, fate="unknown", reason="unconfirmed"
                    )
                    == "unknown"
                )
                spent = 1570
            elif case == "open_wire":
                await job.attempt(0)
                spent = 730
            async with db.owner.connect() as conn:
                oid = (
                    await conn.execute(
                        text(
                            "SELECT oid FROM pg_database WHERE datname=current_database()"
                        )
                    )
                ).scalar_one()
                await conn.rollback()
                for name in (
                    "stock-unstarted-regrant-v3.sql",
                    "stock-prewall-regrant-v4.sql",
                    "stock-preparation-archive-v5.sql",
                ):
                    sql = (SQL.parent / name).read_text()
                    for k, value in dict(
                        queue_database="vk_test",
                        queue_oid=str(oid),
                        queue_marker="synthetic-stock-fixture",
                        queue_owner="vk_owner",
                    ).items():
                        sql = sql.replace(f":'{k}'", f"'{value}'")
                    await script(conn, sql)
                await conn.execute(text("SET LOCAL search_path=pg_catalog"))
                assert (
                    await conn.execute(text(PREWALL_DEFINITION_SQL))
                ).scalar_one() == PREPARATION_DEFINITION_SHA
                candidates = (
                    (
                        await conn.execute(
                            text(
                                "SELECT occurrence FROM publication_f6.prewall_archive_candidate_v1"
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert candidates == (
                    [] if case == "open_wire" else [job.spec.occurrence]
                )
                await conn.rollback()
            root = await db.seen("SELECT * FROM publication_f6.stock_allowance")
            old_rows = await db.seen(
                "SELECT * FROM publication_f6.stock_attempt ORDER BY ordinal,attempt_no"
            )
            old_items = await db.seen(
                "SELECT * FROM publication_f6.generation_item ORDER BY ordinal"
            )
            if case == "open_wire":
                assert await db.seen(
                    "SELECT spent,balance FROM publication_f6.stock_allowance"
                ) == [(spent, 5770)]
                return
            due = datetime.now(UTC) + timedelta(minutes=30)
            new = replace(
                job.spec,
                occurrence=uuid4(),
                due=due,
                deadline=due + timedelta(minutes=5),
            )
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )
            op = uuid4()
            evidence = dict(
                provider="cloudflare",
                account=ACCOUNT,
                pool="fixture-pool",
                day=job.spec.due.date().isoformat(),
                units="native",
                balance=5770,
                spent=spent,
                coverage="isolated",
                observed=datetime.now(UTC).isoformat(),
                expires=new.deadline.isoformat(),
                absolute_ceiling=5770,
                predecessor_mode="prewall_closed",
            )
            result = await regrant(
                db.owner, admin, Plan(job.spec, ()), Plan(new, ()), evidence, op
            )
            assert result["receipt"]["opening_spent"] == spent
            assert (
                await regrant(
                    db.owner, admin, Plan(job.spec, ()), Plan(new, ()), evidence, op
                )
                == result
            )
            assert await db.seen("SELECT * FROM publication_f6.stock_allowance") == root
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.stock_attempt ORDER BY ordinal,attempt_no"
                )
                == old_rows
            )
            assert (
                await db.seen(
                    "SELECT * FROM publication_f6.generation_item ORDER BY ordinal"
                )
                == old_items
            )
            async with db.owner.begin() as conn:
                assert (
                    await conn.execute(
                        text(
                            "SELECT occurrence FROM publication_f6.prewall_archive_valid_v1"
                        )
                    )
                ).scalars().all() == [job.spec.occurrence]
                assert (
                    await conn.execute(
                        text(
                            "SELECT a.state,r.enabled FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) ORDER BY a.due"
                        )
                    )
                ).all() == [("preparing", False), ("pending", True)]

    asyncio.run(scenario())
