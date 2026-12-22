"""Scoped one-control preparation on the exact owned disposable PG16 fixture."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from asyncpg.exceptions import RaiseError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue import admin_prep
from app.publication_queue.repository import Queue
from f6_tests.test_prepare_claim import install, narrow_workers
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401

SQL = Path(__file__).parents[1] / "deploy/catruler-queue/admin-prep"


async def script(f, name, **render):
    original = (SQL / name).read_text().splitlines()
    # The migration ships transaction delimiters for psql. The fixture
    # supplies the actual SQLAlchemy transaction, including failure rollback.
    sql = "\n".join(line for line in original if line not in ("BEGIN;", "COMMIT;"))
    for key, value in render.items():
        sql = sql.replace(f':"{key}"', f'"{value}"').replace(f":'{key}'", f"'{value}'")
    async with f.engine.begin() as conn:
        await conn.execute(text("SELECT 1"))
        raw = await conn.get_raw_connection()
        await raw.driver_connection.execute(sql)


@asynccontextmanager
async def scope(f, used, *, historical=False):
    async with narrow_workers(f) as (role, first, second):
        password = uuid4().hex
        await f.sql(
            f"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT PASSWORD '{password}'"
        )
        admin = create_async_engine(
            f.engine.url.set(username="catruler_queue_admin", password=password),
            hide_parameters=True,
            connect_args={"timeout": 3},
        )
        try:
            await script(f, "v1.sql")
            await script(f, "v1-acl.sql", queue_worker=role)
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one().astimezone(UTC)
            offset = (
                timedelta(seconds=-1)
                if historical == "send"
                else (
                    timedelta(minutes=-2)
                    if historical
                    else timedelta(minutes=10, seconds=2)
                )
            )
            due = now + offset
            spec, evidence = await install(f, now, role, used=used, due=due)
            await f.sql(
                """INSERT INTO publication_f6.expiry_scope
                   (target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
                   VALUES (:target,:due,:prep,:end,:plan,:epoch,:occurrence)""",
                target=spec.target,
                due=spec.due,
                prep=spec.prepare_at,
                end=spec.deadline,
                plan=spec.plan_hash(),
                epoch=spec.epoch,
                occurrence=spec.occurrence,
            )
            envelope = admin_prep.AdminEnvelope(
                uuid4(), spec.plan_hash(), "e" * 64, spec.due + timedelta(seconds=45)
            )
            yield admin, first, second, spec, evidence, envelope
        finally:
            await admin.dispose()
            # Exact disposable-only schema created by this fixture.
            await f.sql("DROP SCHEMA catruler_admin_prep CASCADE")
            await f.sql("DROP OWNED BY catruler_queue_admin")
            await f.sql("DROP ROLE catruler_queue_admin")


async def day_ready(f, spec):
    for _ in range(50):
        if (await f.sql("SELECT clock_timestamp()")).scalar_one() >= spec.prepare_at:
            return
        await asyncio.sleep(0.075)
    pytest.fail("fixture PG preparation window did not arrive")


async def budget(f):
    return tuple(
        (
            await f.sql(
                "SELECT account,utc_day,used FROM publication_f6.prep_budget ORDER BY account,utc_day"
            )
        ).all()
    )


@pytest.mark.parametrize("used", [0, 2, 4])
def test_admin_claim_does_not_charge_local_budget_and_race_is_one(
    cluster, used  # noqa: F811
):  # noqa: F811
    async def check(f):
        async with scope(f, used) as (admin, first, second, spec, e, env):
            initial = await budget(f)
            assert await admin_prep.issue(admin, spec, env)
            async with first.begin() as conn:
                permits = (
                    await conn.execute(
                        text(
                            """
                    SELECT has_table_privilege('catruler_admin_prep.grant_v1','SELECT'),
                           has_table_privilege('catruler_admin_prep.consumed_v1','INSERT'),
                           has_function_privilege(
                            'catruler_admin_prep.revoke_v1(uuid)','EXECUTE')"""
                        )
                    )
                ).one()
                assert permits == (False, False, False)
            await day_ready(f, spec)
            assert (await Queue(first).claim_pending_prep(spec, e))[0] in (
                "prep_unresolved",
                "prep_budget_exhausted",
            )
            assert await budget(f) == initial
            got = await asyncio.gather(
                admin_prep.claim(first, spec, env, e.expires),
                admin_prep.claim(second, spec, env, e.expires),
                return_exceptions=True,
            )
            tickets = [x for x in got if type(x) is admin_prep.AdminPrepTicket]
            assert len(tickets) == 1
            ticket = tickets[0]
            assert await budget(f) == initial
            async with second.begin() as conn:
                assert await admin_prep.verify_on(
                    conn, spec, env, ticket, started=False
                )
                assert not await admin_prep.verify_on(
                    conn, spec, env, ticket, started=True
                )
                assert not await admin_prep.verify_on(
                    conn, spec, env, replace(ticket, owner=uuid4()), started=False
                )
            assert not await admin_prep.revoke(admin, spec, env)
            assert await admin_prep.claim(second, spec, env, e.expires) is None
            assert (
                await f.sql("SELECT count(*) FROM catruler_admin_prep.consumed_v1")
            ).scalar_one() == 1
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.event WHERE kind='preparing'"
                )
            ).scalar_one() == 1

    asyncio.run(scenario(cluster, check))


def test_worker_cannot_reopen_started_proof_or_change_identity(cluster):  # noqa: F811
    from app.publication_queue.domain import Claim
    from f6_tests.test_vk_durable import PACK

    async def check(f):
        async with scope(f, 4) as (admin, worker, observer, spec, e, env):
            assert await admin_prep.issue(admin, spec, env)
            with pytest.raises(DBAPIError) as pending:
                async with worker.begin() as conn:
                    await conn.execute(
                        text("UPDATE publication_f6.appointment SET epoch=2")
                    )
            assert pending.value.orig.sqlstate == "23514"
            await day_ready(f, spec)
            ticket = await admin_prep.claim(worker, spec, env, e.expires)
            assert type(ticket) is admin_prep.AdminPrepTicket
            claim = Claim(spec.target, spec.due, ticket.owner, spec.epoch, spec.group)
            queue = Queue(worker)
            assert await queue.prep_fence(claim, e)
            for change in (
                "prepare_started=false",
                "owner='00000000-0000-0000-0000-000000000001'",
                "lease_until=lease_until+interval '1 second'",
                "epoch=2",
                "wall_group_id=8",
                "prep_attempts=2",
            ):
                with pytest.raises(DBAPIError) as denied:
                    async with worker.begin() as conn:
                        await conn.execute(
                            text(f"UPDATE publication_f6.appointment SET {change}")
                        )
                assert denied.value.orig.sqlstate == "23514"
                async with observer.begin() as conn:
                    assert not await admin_prep.verify_on(
                        conn, spec, env, ticket, started=False
                    )
                    assert await admin_prep.verify_on(
                        conn, spec, env, ticket, started=True
                    )
            assert not await queue.prep_fence(claim, e)
            await f.sql(
                f'GRANT UPDATE(caption,frames,frame_hashes) ON publication_f6.appointment TO "{spec.db_role}"'
            )
            assert await queue.finish_prep(claim, e, PACK)
            assert (
                await f.sql(
                    "SELECT state,prepare_started,lease_until,prep_attempts FROM publication_f6.appointment"
                )
            ).one() == ("ready", True, None, 1)
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.event WHERE kind='prepare_started'"
                )
            ).scalar_one() == 1

    asyncio.run(scenario(cluster, check))


def test_revoked_tombstone_denies_ordinary_start_and_stays_after_failed_revert(
    cluster,  # noqa: F811
):  # noqa: F811
    async def check(f):
        async with scope(f, 0) as (admin, first, _, spec, e, env):
            assert await admin_prep.issue(admin, spec, env)
            assert await admin_prep.revoke(admin, spec, env)
            assert not await admin_prep.revoke(admin, spec, env)
            await day_ready(f, spec)
            assert await admin_prep.claim(first, spec, env, e.expires) is None
            assert await Queue(first).claim_pending_prep(spec, e) == (
                "prep_unresolved",
                None,
            )
            assert await budget(f) == ()
            with pytest.raises(RaiseError) as denied:
                await script(f, "revert-empty-only.sql")
            assert denied.value.sqlstate == "P0001"
            assert (
                await f.sql("SELECT count(*) FROM catruler_admin_prep.revoked_v1")
            ).scalar_one() == 1
            assert (
                await f.sql("SELECT state FROM publication_f6.appointment")
            ).scalar_one() == "pending"

    asyncio.run(scenario(cluster, check))


def test_wrong_descriptor_window_and_role_do_not_debit_or_start(cluster):  # noqa: F811
    async def check(f):
        async with scope(f, 2) as (admin, first, _, spec, e, env):
            initial = await budget(f)
            assert await admin_prep.issue(admin, spec, env)
            assert await admin_prep.claim(first, spec, env, e.expires) is None
            await day_ready(f, spec)
            assert (
                await admin_prep.claim(
                    first, spec, replace(env, configuration="d" * 64), e.expires
                )
                is None
            )
            assert (
                await admin_prep.claim(
                    first, spec, replace(env, approval=uuid4()), e.expires
                )
                is None
            )
            assert await admin_prep.claim(first, spec, env, spec.prepare_at) is None
            async with first.begin() as conn:
                args = admin_prep.params(spec, env)
                assert (
                    await conn.execute(
                        admin_prep._SEND, args | dict(request_expiry=env.expires)
                    )
                ).scalar_one() is False
            assert await budget(f) == initial
            assert (
                await f.sql("SELECT count(*) FROM catruler_admin_prep.consumed_v1")
            ).scalar_one() == 0
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.event WHERE kind='preparing'"
                )
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("lost_ack", [False, True])
def test_commit_reconciliation_never_reissues_ambiguous_admin_preparation(
    cluster, lost_ack  # noqa: F811
):
    async def check(f):
        async with scope(f, 4) as (admin, first, second, spec, e, env):
            initial = await budget(f)
            assert await admin_prep.issue(admin, spec, env)
            await day_ready(f, spec)
            if lost_ack:

                class LostCommittedAck:
                    @asynccontextmanager
                    async def begin(self):
                        async with first.begin() as conn:
                            yield conn
                        raise ConnectionError("synthetic acknowledgement loss")

                with pytest.raises(ConnectionError):
                    await admin_prep.claim(LostCommittedAck(), spec, env, e.expires)
                assert (
                    await f.sql("SELECT count(*) FROM catruler_admin_prep.consumed_v1")
                ).scalar_one() == 1
                assert await admin_prep.claim(second, spec, env, e.expires) is None
                assert (
                    await f.sql("SELECT state FROM publication_f6.appointment")
                ).scalar_one() == "preparing"
            else:
                await f.sql(
                    """
                    CREATE FUNCTION publication_f6.zz_test_admin_rollback() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$"""
                )
                await f.sql(
                    """CREATE TRIGGER zz_test_admin_rollback
                    BEFORE UPDATE ON publication_f6.appointment FOR EACH ROW
                    EXECUTE FUNCTION publication_f6.zz_test_admin_rollback()"""
                )
                with pytest.raises(DBAPIError):
                    await admin_prep.claim(first, spec, env, e.expires)
                assert (
                    await f.sql("SELECT count(*) FROM catruler_admin_prep.consumed_v1")
                ).scalar_one() == 0
                assert (
                    await f.sql("SELECT state FROM publication_f6.appointment")
                ).scalar_one() == "pending"
                assert (
                    await f.sql(
                        "SELECT count(*) FROM publication_f6.event WHERE kind='preparing'"
                    )
                ).scalar_one() == 0
                await f.sql(
                    "DROP TRIGGER zz_test_admin_rollback ON publication_f6.appointment"
                )
                assert await admin_prep.claim(second, spec, env, e.expires) is not None
            assert await budget(f) == initial

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("lineage", ["expired", "revoked", "consumed"])
def test_worker_cannot_resurrect_actual_historical_marked_terminal(
    cluster, lineage  # noqa: F811
):
    """Populate an authorized historical restore shape; never disable a trigger."""

    async def check(f):
        async with scope(f, 4, historical=True) as (_, worker, _, spec, _, env):
            old_budget = await budget(f)
            if lineage == "consumed":
                owner = uuid4()
                await f.sql(
                    """UPDATE publication_f6.appointment SET state='prep_unknown',
                        owner=:owner, epoch=1, wall_group_id=7, lease_until=:lease,
                        prep_attempts=1, prepare_started=true WHERE target='one' AND due=:due""",
                    owner=owner,
                    due=spec.due,
                    lease=spec.due - timedelta(seconds=30),
                )
            await f.sql(
                """INSERT INTO catruler_admin_prep.grant_v1(
                   approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,
                   account,model,source_sha,installed_oci,config_hash,plan_hash,worker,
                   utc_day,expires_at,issued_at,issuer)
                   VALUES (:approval,:occurrence,:target,:due,:prepare,:deadline,:epoch,:group,
                     :account,'cf_flux_klein',:source,:image,:cfg,:plan,CAST(:worker AS name),
                     :day,:expiry,:issued,'catruler_queue_admin')""",
                **dict(
                    approval=env.approval,
                    occurrence=spec.occurrence,
                    target=spec.target,
                    due=spec.due,
                    prepare=spec.prepare_at,
                    deadline=spec.deadline,
                    epoch=spec.epoch,
                    group=spec.group,
                    account=spec.generation_account,
                    source=spec.source,
                    image=spec.image,
                    cfg=env.configuration,
                    plan=env.plan,
                    worker=spec.db_role,
                    day=spec.due.date(),
                    expiry=env.expires,
                    issued=spec.prepare_at - timedelta(seconds=2),
                ),
            )
            if lineage == "revoked":
                await f.sql(
                    """INSERT INTO catruler_admin_prep.revoked_v1
                        VALUES (:approval,:before,'catruler_queue_admin')""",
                    approval=env.approval,
                    before=spec.prepare_at - timedelta(seconds=1),
                )
            if lineage == "consumed":
                await f.sql(
                    """INSERT INTO catruler_admin_prep.consumed_v1
                       VALUES (:approval,:owner,:at,:lease,txid_current())""",
                    approval=env.approval,
                    owner=owner,
                    at=spec.prepare_at + timedelta(seconds=1),
                    lease=spec.due - timedelta(seconds=30),
                )
            else:
                # The existing expiry state-only transition still works after deadline.
                async with worker.begin() as conn:
                    update = await conn.execute(
                        text(
                            """UPDATE publication_f6.appointment
                       SET state='missed' WHERE target='one' AND due=:due AND state='pending'"""
                        ),
                        dict(due=spec.due),
                    )
                    assert update.rowcount == 1
            terminal = "prep_unknown" if lineage == "consumed" else "missed"
            # Existing retirement can acknowledge the same actual terminal row.
            async with worker.begin() as conn:
                update = await conn.execute(
                    text(
                        """UPDATE publication_f6.appointment
                   SET state=:state WHERE target='one' AND due=:due AND state=:state"""
                    ),
                    dict(due=spec.due, state=terminal),
                )
                assert update.rowcount == 1
            before = tuple(
                (await f.sql("SELECT * FROM publication_f6.appointment")).one()
            )
            for state in (
                "pending",
                "preparing",
                "ready",
                "uploading",
                "intent",
                "accepted",
                "confirmed",
            ):
                with pytest.raises(DBAPIError) as denied:
                    async with worker.begin() as conn:
                        await conn.execute(
                            text(
                                """UPDATE publication_f6.appointment
                           SET state=:state WHERE target='one' AND due=:due"""
                            ),
                            dict(due=spec.due, state=state),
                        )
                assert denied.value.orig.sqlstate == "23514"
                assert (
                    tuple(
                        (await f.sql("SELECT * FROM publication_f6.appointment")).one()
                    )
                    == before
                )
            assert await budget(f) == old_budget
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
            ).scalar_one() == 0
            assert (
                await f.sql("SELECT count(*) FROM catruler_admin_prep.send_admitted_v1")
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


def test_acl_reapplication_rejects_nonisolated_worker(cluster):  # noqa: F811
    async def check(f):
        async with scope(f, 0) as (_, _, _, spec, _, _):
            await f.sql(f'ALTER ROLE "{spec.db_role}" INHERIT')
            with pytest.raises(RaiseError) as denied:
                await script(f, "v1-acl.sql", queue_worker=spec.db_role)
            assert denied.value.sqlstate == "P0001"
            assert (
                await f.sql("SELECT count(*) FROM catruler_admin_prep.grant_v1")
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("flow", ["gate", "upload_unknown", "wall_unknown", "known"])
def test_exact_admin_send_requires_transactional_permit_and_actual_fake_wire(
    cluster, flow  # noqa: F811
):
    """Restored ready test slot; one DB-guarded fake call and no stale egress."""
    import httpx

    from app.publication_queue.runtime import _GatedTransport
    from app.publication_queue.vk_queue import VKQueue
    from f6_tests.test_vk_durable import PACK

    async def check(f):
        async with scope(f, 4, historical="send") as (
            _,
            worker,
            observer,
            spec,
            e,
            env,
        ):
            prep_owner = uuid4()
            e = replace(e, expires=spec.deadline)
            for table in ("vk_run", "vk_item"):
                await f.sql(
                    f'GRANT INSERT ON publication_f6.{table} TO "{spec.db_role}"'
                )
            await f.sql(
                """UPDATE publication_f6.appointment SET state='ready',owner=:owner,
                   epoch=1,wall_group_id=7,prep_attempts=1,prepare_started=true,
                   caption=:caption,frames=:frames,frame_hashes=:hashes
                   WHERE target='one' AND due=:due""",
                owner=prep_owner,
                caption=PACK.caption,
                frames=list(PACK.frames),
                hashes=list(PACK.hashes()),
                due=spec.due,
            )
            await f.sql(
                """INSERT INTO catruler_admin_prep.grant_v1(
                   approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,
                   account,model,source_sha,installed_oci,config_hash,plan_hash,worker,
                   utc_day,expires_at,issued_at,issuer)
                   VALUES (:approval,:occurrence,:target,:due,:prepare,:deadline,:epoch,:group,
                     :account,'cf_flux_klein',:source,:image,:cfg,:plan,CAST(:worker AS name),
                     :day,:expiry,:issued,'catruler_queue_admin')""",
                **dict(
                    approval=env.approval,
                    occurrence=spec.occurrence,
                    target=spec.target,
                    due=spec.due,
                    prepare=spec.prepare_at,
                    deadline=spec.deadline,
                    epoch=spec.epoch,
                    group=spec.group,
                    account=spec.generation_account,
                    source=spec.source,
                    image=spec.image,
                    cfg=env.configuration,
                    plan=env.plan,
                    worker=spec.db_role,
                    day=spec.due.date(),
                    expiry=env.expires,
                    issued=spec.prepare_at - timedelta(seconds=2),
                ),
            )
            await f.sql(
                """INSERT INTO catruler_admin_prep.consumed_v1
                   VALUES (:approval,:owner,:at,:lease,txid_current())""",
                approval=env.approval,
                owner=prep_owner,
                at=spec.prepare_at + timedelta(seconds=1),
                lease=spec.due - timedelta(seconds=30),
            )

            async def evidence():
                return e

            async def owned_send(conn, owner):
                return await admin_prep.admit_send_on(conn, spec, env, owner)

            ordinary = VKQueue(worker, evidence)
            with pytest.raises(DBAPIError) as denied:
                await ordinary.claim(spec.due)
            assert denied.value.orig.sqlstate == "23514"
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_run")
            ).scalar_one() == 0
            exact = VKQueue(worker, evidence, admin_send=owned_send)
            if flow != "gate":
                for privileges in (
                    f'GRANT UPDATE(dispatch_started,post_id,accepted_at) ON publication_f6.appointment TO "{spec.db_role}"',
                    f'GRANT INSERT,UPDATE ON publication_f6.vk_intent TO "{spec.db_role}"',
                    f'GRANT UPDATE ON publication_f6.vk_item TO "{spec.db_role}"',
                ):
                    await f.sql(privileges)
                f.queue = exact
                f.fault = {
                    "upload_unknown": ("save", 1),
                    "wall_unknown": ("wall", 1),
                }.get(flow)
                serve = f.serve

                async def adversarial_serve(request):
                    if request.url.path.endswith("/wall.post"):
                        with pytest.raises(DBAPIError) as mismatch:
                            async with worker.begin() as conn:
                                await conn.execute(
                                    text(
                                        "UPDATE publication_f6.appointment SET state='accepted',post_id=999,accepted_at=clock_timestamp()"
                                    )
                                )
                        assert mismatch.value.orig.sqlstate == "23514"
                    return await serve(request)

                f.serve = adversarial_serve
                if flow == "known":
                    f.proof = {"visible": False}
                assert (
                    await f.worker().send_once(spec.due)
                    == {
                        "upload_unknown": "upload_unknown",
                        "wall_unknown": "unknown",
                        "known": "accepted_unverified",
                    }[flow]
                )
                assert f.calls == (
                    ["grant", "upload", "save"]
                    if flow == "upload_unknown"
                    else ["grant", "upload", "save"] * 4 + ["wall"]
                )
                assert await exact.claim(spec.due) is None
                assert (
                    await f.sql("SELECT state FROM publication_f6.appointment")
                ).scalar_one() == {
                    "upload_unknown": "upload_unknown",
                    "wall_unknown": "unknown",
                    "known": "accepted",
                }[
                    flow
                ]
                if flow == "known":
                    f.proof = {}
                    assert (
                        await f.worker().verify_known(spec.due, spec.target)
                        == "confirmed"
                    )
                    assert len(f.reads) == 2
                else:
                    assert (
                        await f.worker().verify_known(spec.due, spec.target)
                        == "no_known_receipt"
                    )
                    assert not f.reads
                return
            lease = await exact.claim(spec.due)
            assert lease is not None and lease.owner != prep_owner
            assert await exact.claim(spec.due) is None
            assert (
                await f.sql("SELECT count(*) FROM catruler_admin_prep.send_admitted_v1")
            ).scalar_one() == 1
            fake_calls = []
            selected = env

            async def gate():
                async with observer.begin() as conn:
                    if not await admin_prep.verify_send_on(conn, spec, selected):
                        raise RuntimeError("scope closed")

            async def fake(request):
                fake_calls.append("one")
                return httpx.Response(200, request=request)

            transport = _GatedTransport(gate, lambda: httpx.MockTransport(fake))
            try:
                request = httpx.Request("POST", "https://fixture.invalid/method")
                assert (
                    await transport.handle_async_request(request)
                ).status_code == 200
                selected = replace(env, configuration="d" * 64)
                with pytest.raises(RuntimeError, match="scope closed"):
                    await transport.handle_async_request(request)
                selected = replace(env, expires=spec.due)
                with pytest.raises(ValueError, match="invalid admin prep binding"):
                    await transport.handle_async_request(request)
                assert fake_calls == ["one"]
            finally:
                await transport.aclose()
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))
