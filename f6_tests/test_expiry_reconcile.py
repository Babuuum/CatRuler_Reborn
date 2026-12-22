"""Actual dependency-free expiry role tests against disposable PostgreSQL16."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.domain import Slot
from app.publication_queue.expiry import ROLE, reconcile
from app.publication_queue.repository import Queue
from f6_tests.test_queue_supervisor import plans
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401

PASSWORD = "synthetic-expiry-only-not-a-real-secret"


def test_expiry_schema_migration_matches_fresh_append():
    source = Path("app/publication_queue/schema.sql").read_text()
    migration = Path("deploy/catruler-queue/queue-expiry-reconcile.sql").read_text()
    marker = "-- BEGIN EXPIRY RECONCILE SCHEMA"
    end = "-- END EXPIRY RECONCILE SCHEMA"
    assert (
        source.split(marker)[1].split(end)[0]
        == migration.split(marker)[1].split(end)[0]
    )


async def provision(f, *, expired=True):
    # Synthetic login is deliberately not the schema owner or worker account.
    await f.sql(f"CREATE ROLE {ROLE} LOGIN NOINHERIT PASSWORD '{PASSWORD}'")
    async with f.engine.begin() as conn:
        raw = await conn.get_raw_connection()
        await raw.driver_connection.execute(
            Path("deploy/catruler-queue/queue-expiry-acl.sql").read_text()
        )
    spec = plans(datetime.now(UTC))[0].control
    due = datetime.now(UTC) + timedelta(minutes=-15 if expired else 15)
    spec = replace(spec, due=due, deadline=due + timedelta(minutes=1))
    await f.sql(
        """
        INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled)
        VALUES ('one',:due,:digest,true)
    """,
        due=due,
        digest=spec.plan_hash(),
    )
    await f.sql(
        """
        INSERT INTO publication_f6.expiry_scope
        (target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
        VALUES ('one',:due,:prep,:end,:digest,:epoch,:occurrence)
    """,
        due=due,
        prep=spec.prepare_at,
        end=spec.deadline,
        digest=spec.plan_hash(),
        epoch=spec.epoch,
        occurrence=spec.occurrence,
    )
    url = f.engine.url.set(username=ROLE, password=PASSWORD)
    marker = (
        await f.sql(
            "SELECT shobj_description(oid,'pg_database') FROM pg_database WHERE datname=current_database()"
        )
    ).scalar_one()
    config = dict(
        host=url.host or url.query["host"],
        port=url.port or int(url.query["port"]),
        database=spec.database,
        role=ROLE,
        password_fd=99,
        marker=marker,
    )

    def engine_factory(_):
        return create_async_engine(
            url, hide_parameters=True, connect_args={"ssl": False}
        )

    return spec, config, engine_factory


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "pending",
        "ready",
        "live_lease",
        "wrong_scope",
        "future",
        "historical",
        "race",
        "unsafe_acl",
        "commit_ack",
        "authority_acl",
        "scheduler_wins",
        "expiry_wins",
    ],
)
def test_real_expiry_scoped_role_and_scheduler(cluster, case):  # noqa: F811
    async def check(f):
        spec, conf, factory = await provision(f, expired=case != "future")
        if case in ("pending", "live_lease", "historical"):
            await f.sql(
                """
                INSERT INTO publication_f6.appointment
                  (target,due,prepare_at,deadline,state,lease_until)
                VALUES ('one',:due,:prep,:end,:state,:lease)
            """,
                due=spec.due,
                prep=spec.prepare_at,
                end=spec.deadline,
                state="unknown" if case == "historical" else "pending",
                lease=(
                    datetime.now(UTC) + timedelta(minutes=10)
                    if case == "live_lease"
                    else None
                ),
            )
        if case == "ready":
            from hashlib import sha256

            from f6_tests.test_generation_adapter import image

            frames = [image(i) for i in range(1, 5)]
            await f.sql(
                """
                INSERT INTO publication_f6.appointment
                  (target,due,prepare_at,deadline,state,caption,frames,frame_hashes)
                VALUES ('one',:due,:prep,:end,'ready','fixture',CAST(:frames AS bytea[]),CAST(:hashes AS text[]))
            """,
                due=spec.due,
                prep=spec.prepare_at,
                end=spec.deadline,
                frames=frames,
                hashes=[sha256(i).hexdigest() for i in frames],
            )
        if case == "unsafe_acl":
            await f.sql(f"GRANT SELECT ON publication_f6.appointment TO {ROLE}")
        checked = replace(spec, epoch=spec.epoch + 1) if case == "wrong_scope" else spec
        if case == "race":
            async with f.engine.begin() as conn:
                p = dict(target=spec.target, due=spec.due)
                await conn.execute(
                    text(
                        """
                    SELECT pg_advisory_xact_lock(publication_f6.expiry_key(:target,:due))
                """
                    ),
                    p,
                )
                other = factory(conf)
                try:
                    async with other.connect() as second:
                        assert (
                            await conn.execute(text("SELECT pg_backend_pid()"))
                        ).scalar_one() != (
                            await second.execute(text("SELECT pg_backend_pid()"))
                        ).scalar_one()
                    assert (
                        await reconcile(spec, conf, engine_factory=factory)
                        == "expiry_deferred"
                    )
                finally:
                    await other.dispose()
        if case == "authority_acl":
            from sqlalchemy.exc import DBAPIError

            separate = factory(conf)
            try:
                for command in (
                    "SELECT 1 FROM publication_f6.appointment",
                    "UPDATE publication_f6.appointment SET state='missed'",
                    "SELECT 1 FROM publication_f6.expiry_scope",
                ):
                    async with separate.connect() as conn:
                        with pytest.raises(DBAPIError):
                            await conn.execute(text(command))
            finally:
                await separate.dispose()
        if case == "commit_ack":
            original_factory = factory
            observations = []

            class LostCommitAck:
                def __init__(self, cfg):
                    self.inner = original_factory(cfg)

                @asynccontextmanager
                async def begin(self):
                    observations.append("transaction")
                    async with self.inner.begin() as conn:
                        yield conn
                    if len(observations) == 1:
                        raise TimeoutError("synthetic commit reply lost")

                async def dispose(self):
                    await self.inner.dispose()

            assert (
                await reconcile(checked, conf, engine_factory=LostCommitAck)
                == "missed_no_appointment"
            )
            assert observations == ["transaction", "transaction"]
        if case in ("scheduler_wins", "expiry_wins"):
            from app.publication_queue.expiry import _TRANSITION

            q = Queue(f.engine, fixture_clock=lambda: spec.prepare_at)
            slots = (Slot(spec.target, spec.due, spec.prepare_at, spec.deadline),)
            if case == "scheduler_wins":
                async with f.engine.begin() as writer:
                    assert await q.schedule_locked(writer, slots) == 1
                    assert (
                        await reconcile(spec, conf, engine_factory=factory)
                        == "expiry_deferred"
                    )
            else:
                separate = factory(conf)
                insert = None
                try:
                    async with separate.begin() as worker:
                        args = dict(
                            target=spec.target,
                            due=spec.due,
                            prepare=spec.prepare_at,
                            deadline=spec.deadline,
                            digest=spec.plan_hash(),
                            epoch=spec.epoch,
                            occurrence=spec.occurrence,
                        )
                        assert (
                            await worker.execute(_TRANSITION, args)
                        ).scalar_one() == "missed_no_appointment"
                        ready = asyncio.Event()

                        async def schedule():
                            async with f.engine.begin() as writer:
                                ready.set()
                                return await q.schedule_locked(writer, slots)

                        insert = asyncio.create_task(schedule())
                        await asyncio.wait_for(ready.wait(), timeout=3)
                        done, pending = await asyncio.wait({insert}, timeout=0.1)
                        assert not done and pending == {insert}
                    assert await asyncio.wait_for(insert, timeout=3) == 0
                finally:
                    if insert is not None and not insert.done():
                        insert.cancel()
                        await asyncio.gather(insert, return_exceptions=True)
                    await separate.dispose()
        expected = dict(
            missing="missed_no_appointment",
            pending="missed",
            ready="missed",
            live_lease="expiry_deferred",
            wrong_scope="expiry_not_admitted",
            future="expiry_deferred",
            historical="expiry_untouched",
            race="missed_no_appointment",
            unsafe_acl="expiry_unresolved",
            authority_acl="missed_no_appointment",
            commit_ack="missed_no_appointment",
            scheduler_wins="missed",
            expiry_wins="missed_no_appointment",
        )[case]
        assert await reconcile(checked, conf, engine_factory=factory) == expected
        assert await reconcile(checked, conf, engine_factory=factory) == expected
        audit = (
            (
                await f.sql(
                    """
            SELECT result FROM publication_f6.expiry_audit WHERE (target,due)=('one',:due)
        """,
                    due=spec.due,
                )
            )
            .scalars()
            .all()
        )
        assert audit == (
            [expected] if expected in ("missed", "missed_no_appointment") else []
        )
        if case in ("missing", "race"):
            # Exercise physical schedule insert with its synthetic clock before
            # due; the actual common fence still sees the settled audit record.
            q = Queue(f.engine, fixture_clock=lambda: spec.prepare_at)
            assert (
                await q.schedule(
                    (Slot(spec.target, spec.due, spec.prepare_at, spec.deadline),)
                )
                == 0
            )
            assert (
                (
                    await f.sql(
                        """
                SELECT count(*) FROM publication_f6.appointment WHERE (target,due)=('one',:due)
            """,
                        due=spec.due,
                    )
                ).scalar_one()
                == 0
            )
        if case == "historical":
            assert (
                await f.sql(
                    "SELECT state FROM publication_f6.appointment WHERE due=:due",
                    due=spec.due,
                )
            ).scalar_one() == "unknown"
        assert not f.calls

    async def cleanup(f):
        try:
            await check(f)
        finally:
            # Drop exact synthetic roles only after revoking their fixture grants.
            for role in (
                ROLE,
                "catruler_expiry_owner",
                "catruler_expiry_caption_owner",
            ):
                await f.sql(f"REASSIGN OWNED BY {role} TO vk_owner")
                await f.sql(f"DROP OWNED BY {role}")
                await f.sql(f"DROP ROLE {role}")

    asyncio.run(scenario(cluster, cleanup))
