"""Owner-atomic READY recovery with a disposable isolated PG16 fixture."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.ready_transfer import spec_receipt
from app.publication_queue.runtime import RuntimeDeniedError
from f6_tests.test_marked_stock_pg import (
    database,
    frame,
    local_cluster,  # noqa: F401
    script,
)

# noqa: F401
from f6_tests.test_vk_durable import cluster  # noqa: F401
from tools.catruler_queue_install import Plan
from tools.catruler_queue_ready_transfer import transfer

ADMIN = dict(database="vk_test", role="vk_owner", marker="synthetic-stock-fixture")


async def install_recovery(db):
    async with db.owner.connect() as conn:
        oid = (
            await conn.execute(
                text("SELECT oid FROM pg_database WHERE datname=current_database()")
            )
        ).scalar_one()
        await conn.rollback()
        sql = Path("deploy/catruler-queue/stock-ready-transfer-v1.sql").read_text()
        for k, value in dict(
            queue_database="vk_test",
            queue_oid=str(oid),
            queue_marker=ADMIN["marker"],
            queue_owner=ADMIN["role"],
        ).items():
            sql = sql.replace(f":'{k}'", f"'{value}'")
        await script(conn, sql)


async def missed_source(db):
    job = await db.materialize(
        resume=True, balance=5770, publish_at=datetime.now(UTC) - timedelta(minutes=10)
    )
    await job.start()
    await job.caption()
    for ordinal in range(1, 5):
        assert await job.finish(await job.attempt(ordinal), frame(ordinal)) == "winner"
    assert await job.repo.seal(job.ticket, job.run, job.recipe)
    spec = job.spec
    p = dict(
        target=spec.target,
        due=spec.due,
        prepare=spec.prepare_at,
        deadline=spec.deadline,
        plan=spec.plan_hash(),
        epoch=spec.epoch,
        occurrence=spec.occurrence,
    )
    async with db.owner.begin() as conn:
        at = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        assert at > spec.deadline
        # Historical expired fixture: identical row, event and audit; no trigger
        # is disabled for the recovery transaction or the checks below.
        await conn.execute(
            text(
                "UPDATE publication_f6.appointment SET state='missed' WHERE target=:target AND due=:due AND state='ready'"
            ),
            p,
        )
        await conn.execute(
            text(
                "INSERT INTO publication_f6.event(target,due,kind,at) VALUES(:target,:due,'missed',:at)"
            ),
            p | dict(at=at),
        )
        await conn.execute(
            text(
                """INSERT INTO publication_f6.expiry_audit(target,due,prepare_at,deadline,plan_hash,epoch,occurrence,observed_at,result)
        VALUES(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence,:at,'missed')"""
            ),
            p | dict(at=at),
        )
    return spec


@pytest.mark.parametrize("fresh", [True, False])
@pytest.mark.parametrize("negative", [False, True])
def test_exact_ready_transfer_owner_and_worker(
    local_cluster, fresh, negative  # noqa: F811
):  # noqa: F811
    async def scenario():
        async with database(local_cluster, ready_transfer_installed=fresh) as db:
            if not fresh:
                await install_recovery(db)
            old = await missed_source(db)
            due = datetime.now(UTC) + timedelta(minutes=30)
            new = replace(
                old, due=due, deadline=due + timedelta(minutes=3), occurrence=uuid4()
            )
            op = uuid4()
            if negative:
                # Scope mismatch is never an opportunity to re-generate or
                # move material to another group or different epoch.
                wrong = replace(new, group=new.group + 1)
                with pytest.raises(RuntimeDeniedError):
                    async with db.owner.begin() as conn:
                        await transfer(
                            conn, db.owner, ADMIN, Plan(old, ()), Plan(wrong, ()), op
                        )
                async with db.owner.connect() as conn:
                    assert (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM publication_f6.stock_ready_transfer_v1"
                            )
                        )
                    ).scalar_one() == 0
                    assert (
                        await conn.execute(
                            text("SELECT spent FROM publication_f6.stock_allowance")
                        )
                    ).scalar_one() == 2410
                return
            async with db.owner.begin() as conn:
                assert (
                    await transfer(
                        conn, db.owner, ADMIN, Plan(old, ()), Plan(new, ()), op
                    )
                    == "transferred"
                )
            async with db.owner.begin() as conn:
                assert (
                    await transfer(
                        conn, db.owner, ADMIN, Plan(old, ()), Plan(new, ()), op
                    )
                    == "already_transferred"
                )
            with pytest.raises(RuntimeDeniedError):
                async with db.owner.begin() as conn:
                    await transfer(
                        conn, db.owner, ADMIN, Plan(old, ()), Plan(new, ()), uuid4()
                    )
            async with db.worker.begin() as conn:
                proof = await spec_receipt(conn, new)
                assert proof and proof["plan_hash"] == new.plan_hash()
                assert (
                    await conn.execute(
                        text(
                            "SELECT has_table_privilege(current_user,'publication_f6.stock_ready_transfer_v1','SELECT')"
                        )
                    )
                ).scalar_one() is False
            for engine in (db.owner, db.worker):
                with pytest.raises(DBAPIError) as error:
                    async with engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE publication_f6.appointment SET prepare_started=true WHERE target=:target AND due=:due"
                            ),
                            dict(target=new.target, due=new.due),
                        )
                assert error.value.orig.sqlstate == "23514"
            for sql in (
                "UPDATE publication_f6.stock_ready_transfer_v1 SET opening_spent=0",
                "DELETE FROM publication_f6.stock_ready_transfer_v1",
                "TRUNCATE publication_f6.stock_ready_transfer_v1",
            ):
                with pytest.raises(DBAPIError) as error:
                    async with db.owner.begin() as conn:
                        await conn.execute(text(sql))
                assert error.value.orig.sqlstate == "23514"
            async with db.owner.begin() as conn:
                row = (
                    await conn.execute(
                        text(
                            """SELECT a.state,r.enabled,cardinality(a.frames),
                    (SELECT count(*) FROM publication_f6.stock_scope x WHERE (x.target,x.due)=(a.target,a.due)),
                    (SELECT count(*) FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due)),
                    (SELECT count(*) FROM publication_f6.stock_attempt x WHERE (x.target,x.due)=(a.target,a.due))
                    FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
                    WHERE a.target=:target ORDER BY a.due"""
                        ),
                        dict(target=old.target),
                    )
                ).all()
                assert row == [
                    ("missed", False, 4, 1, 5, 5),
                    ("ready", True, 4, 0, 0, 0),
                ]
                assert (
                    await conn.execute(
                        text("SELECT spent,balance FROM publication_f6.stock_allowance")
                    )
                ).one() == (2410, 5770)
                await conn.execute(
                    text("UPDATE publication_f6.stock_allowance SET denied=true")
                )
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.retired_control_valid WHERE target=:target"
                        ),
                        dict(target=old.target),
                    )
                ).scalar_one() == 1
            async with db.worker.begin() as conn:
                assert await spec_receipt(conn, new) is not None

    asyncio.run(scenario())


@pytest.mark.parametrize("fresh", [True, False])
def test_exact_recovery_catalog_and_acl(local_cluster, fresh):  # noqa: F811
    from app.publication_queue.retention_catalog import (
        RECOVERY_CATALOG_SQL,
        RECOVERY_DEFINITION_SHA,
        RECOVERY_DEFINITION_SQL,
        RECOVERY_RAW_RETENTION_SHA,
    )
    from app.publication_queue.vk_queue import (
        retention_catalog_sha,
        retention_identity_ready,
    )
    from tools import catruler_photo_retention as retention

    async def scenario():
        async with database(local_cluster, ready_transfer_installed=fresh) as db:
            if not fresh:
                await install_recovery(db)

            async def apply(sql):
                async with db.owner.begin() as conn:
                    await script(conn, sql)

            acl = Path("deploy/catruler-queue/photo-retention-acl-v1.sql").read_text()
            await apply(
                "\n".join(
                    line
                    for line in acl.splitlines()
                    if line not in {"BEGIN;", "COMMIT;"}
                )
            )
            try:
                # The test observation role is not part of the production ACL.
                await apply(
                    "REVOKE ALL ON publication_f6.stock_ready_transfer_v1,publication_f6.ready_transfer_candidate_v1,publication_f6.ready_transfer_retired_valid_v1,publication_f6.ready_transfer_valid_v1 FROM stock_observer"
                )
                async with db.worker.begin() as conn:
                    await conn.execute(text("SET LOCAL search_path=pg_catalog"))
                    assert (
                        await retention_catalog_sha(conn) == RECOVERY_RAW_RETENTION_SHA
                    )
                    assert (
                        await conn.execute(text(RECOVERY_DEFINITION_SQL))
                    ).scalar_one() == RECOVERY_DEFINITION_SHA
                    assert (
                        await conn.execute(text(RECOVERY_CATALOG_SQL))
                    ).scalar_one() == "recovery"
                    assert await retention_identity_ready(conn, require_writer=True)
                cfg = dict(
                    host=local_cluster.query["host"],
                    port=int(local_cluster.query["port"]),
                    database=local_cluster.database,
                    marker=ADMIN["marker"],
                    password="",
                )
                for alter, restore in (
                    (
                        """CREATE OR REPLACE FUNCTION publication_f6.is_stock_key_v1(p_target text,p_due timestamptz)
                        RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$ SELECT false $$;""",
                        """CREATE OR REPLACE FUNCTION publication_f6.is_stock_key_v1(p_target text,p_due timestamptz)
                        RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 SELECT EXISTS (SELECT FROM publication_f6.stock_plan WHERE (target,due)=(p_target,p_due))
$$;""",
                    ),
                    (
                        "GRANT SELECT ON publication_f6.retired_control_valid TO catruler_queue_worker WITH GRANT OPTION",
                        "REVOKE GRANT OPTION FOR SELECT ON publication_f6.retired_control_valid FROM catruler_queue_worker",
                    ),
                    (
                        "ALTER TABLE publication_f6.appointment DISABLE TRIGGER stock_ready_transfer_claim_guard",
                        "ALTER TABLE publication_f6.appointment ENABLE TRIGGER stock_ready_transfer_claim_guard",
                    ),
                    (
                        "GRANT SELECT ON publication_f6.stock_ready_transfer_v1 TO catruler_queue_worker",
                        "REVOKE SELECT ON publication_f6.stock_ready_transfer_v1 FROM catruler_queue_worker",
                    ),
                    (
                        "GRANT EXECUTE ON FUNCTION publication_f6.ready_transfer_source_proof_v1(text,timestamptz) TO PUBLIC",
                        "REVOKE EXECUTE ON FUNCTION publication_f6.ready_transfer_source_proof_v1(text,timestamptz) FROM PUBLIC",
                    ),
                ):
                    await apply(alter)
                    async with db.worker.begin() as conn:
                        assert not await retention_identity_ready(
                            conn, require_writer=True
                        )
                    with pytest.raises(retention.HoldError, match="^catalog_identity$"):
                        await retention.connect_local(cfg)
                    await apply(restore)
                    async with db.worker.begin() as conn:
                        assert await retention_identity_ready(conn, require_writer=True)
                session = await retention.connect_local(cfg)
                await session.close()
                await apply(
                    "ALTER TABLE publication_f6.appointment DISABLE TRIGGER stock_ready_transfer_claim_guard"
                )
                with pytest.raises(retention.HoldError, match="^catalog_identity$"):
                    await retention.connect_local(cfg)
                await apply(
                    "ALTER TABLE publication_f6.appointment ENABLE TRIGGER stock_ready_transfer_claim_guard"
                )
            finally:
                await apply(
                    "DROP OWNED BY catruler_photo_retention_runner,catruler_photo_retention_owner CASCADE; DROP ROLE IF EXISTS catruler_photo_retention_runner,catruler_photo_retention_owner;"
                )

    asyncio.run(scenario())


def test_incident_retired_history_timezone(local_cluster):  # noqa: F811
    """The new retirement projection must preserve existing UTC receipts in any session."""

    async def scenario():
        async with database(
            local_cluster,
            ready_transfer_installed=True,
            accepted_incident_installed=True,
        ) as db:
            old = await missed_source(db)
            due = datetime.now(UTC) + timedelta(minutes=30)
            new = replace(
                old, due=due, deadline=due + timedelta(minutes=3), occurrence=uuid4()
            )
            async with db.owner.begin() as conn:
                await conn.execute(text("SET LOCAL timezone='UTC'"))
                assert (
                    await transfer(
                        conn, db.owner, ADMIN, Plan(old, ()), Plan(new, ()), uuid4()
                    )
                    == "transferred"
                )
            query = text(
                "SELECT target,due,plan_hash,occurrence FROM publication_f6.retired_control_valid WHERE target=:target"
            )
            for engine in (db.owner, db.worker):
                for zone in ("UTC", "Europe/Moscow", "Asia/Tokyo"):
                    async with engine.begin() as conn:
                        await conn.execute(
                            text("SELECT set_config('TimeZone',:zone,true)"),
                            dict(zone=zone),
                        )
                        assert (
                            await conn.execute(query, dict(target=old.target))
                        ).one() == (
                            old.target,
                            old.due,
                            old.plan_hash(),
                            old.occurrence,
                        )
                        assert (
                            await conn.execute(
                                text("SELECT current_setting('TimeZone')")
                            )
                        ).scalar_one() == zone
            async with db.worker.begin() as conn:
                assert not (
                    await conn.execute(
                        text(
                            "SELECT has_function_privilege(current_user,'publication_f6.accepted_incident_candidate_rows_v1()','EXECUTE')"
                        )
                    )
                ).scalar_one()
            assert await db.seen(
                "SELECT spent,balance FROM publication_f6.stock_allowance"
            ) == [(2410, 5770)]

    asyncio.run(scenario())


def test_prewall_v4_catalog_and_acl(local_cluster):  # noqa: F811
    from app.publication_queue.retention_catalog import (
        PREPARATION_DEFINITION_SHA,
        PREWALL_DEFINITION_SHA,
        PREWALL_DEFINITION_SQL,
        RECOVERY_CATALOG_SQL,
        RECOVERY_RAW_RETENTION_SHA,
    )
    from app.publication_queue.vk_queue import retention_catalog_sha

    async def scenario():
        async with database(
            local_cluster,
            ready_transfer_installed=True,
            accepted_incident_installed=True,
        ) as db:

            async def apply(sql):
                async with db.owner.begin() as conn:
                    await script(conn, sql)

            acl = Path("deploy/catruler-queue/photo-retention-acl-v1.sql").read_text()
            await apply(
                "\n".join(
                    line
                    for line in acl.splitlines()
                    if line not in {"BEGIN;", "COMMIT;"}
                )
            )
            try:
                await apply(
                    "REVOKE ALL ON publication_f6.stock_ready_transfer_v1,publication_f6.ready_transfer_candidate_v1,publication_f6.ready_transfer_retired_valid_v1,publication_f6.ready_transfer_valid_v1,publication_f6.accepted_incident_v1,publication_f6.accepted_incident_candidate_v1,publication_f6.accepted_incident_valid_v1 FROM stock_observer"
                )

                async def catalog():
                    async with db.worker.begin() as conn:
                        await conn.execute(text("SET LOCAL search_path=pg_catalog"))
                        assert (
                            await retention_catalog_sha(conn)
                            == RECOVERY_RAW_RETENTION_SHA
                        )
                        return (
                            await conn.execute(text(RECOVERY_CATALOG_SQL))
                        ).scalar_one()

                assert await catalog() == "recovery"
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
                        sql = Path("deploy/catruler-queue", name).read_text()
                        for k, value in dict(
                            queue_database="vk_test",
                            queue_oid=str(oid),
                            queue_marker=ADMIN["marker"],
                            queue_owner=ADMIN["role"],
                        ).items():
                            sql = sql.replace(f":'{k}'", f"'{value}'")
                        await script(conn, sql)
                    await conn.execute(text("SET LOCAL search_path=pg_catalog"))
                    assert (
                        await conn.execute(text(PREWALL_DEFINITION_SQL))
                    ).scalar_one() == PREWALL_DEFINITION_SHA
                    await conn.rollback()
                assert await catalog() == "recovery"
                await apply(
                    "GRANT SELECT ON publication_f6.prewall_archive_receipt_v1 TO catruler_queue_worker"
                )
                assert await catalog() == "hold"
                await apply(
                    "REVOKE SELECT ON publication_f6.prewall_archive_receipt_v1 FROM catruler_queue_worker"
                )
                assert await catalog() == "recovery"
                await apply(
                    "ALTER TABLE publication_f6.prewall_archive_receipt_v1 DISABLE TRIGGER prewall_archive_guard"
                )
                assert await catalog() == "hold"
                await apply(
                    "ALTER TABLE publication_f6.prewall_archive_receipt_v1 ENABLE TRIGGER prewall_archive_guard"
                )
                assert await catalog() == "recovery"
                async with db.owner.connect() as conn:
                    sql = Path(
                        "deploy/catruler-queue/stock-preparation-archive-v5.sql"
                    ).read_text()
                    for k, value in dict(
                        queue_database="vk_test",
                        queue_oid=str(oid),
                        queue_marker=ADMIN["marker"],
                        queue_owner=ADMIN["role"],
                    ).items():
                        sql = sql.replace(f":'{k}'", f"'{value}'")
                    await script(conn, sql)
                    await conn.execute(text("SET LOCAL search_path=pg_catalog"))
                    assert (
                        await conn.execute(text(PREWALL_DEFINITION_SQL))
                    ).scalar_one() == PREPARATION_DEFINITION_SHA
                    await conn.rollback()
                assert await catalog() == "recovery"
                await apply(
                    "GRANT SELECT ON publication_f6.prewall_archive_receipt_v1 TO catruler_queue_worker"
                )
                assert await catalog() == "hold"
                await apply(
                    "REVOKE SELECT ON publication_f6.prewall_archive_receipt_v1 FROM catruler_queue_worker"
                )
                assert await catalog() == "recovery"
            finally:
                await apply(
                    """
                    DROP OWNED BY catruler_photo_retention_runner,catruler_photo_retention_owner CASCADE;
                    DROP ROLE IF EXISTS catruler_photo_retention_runner,catruler_photo_retention_owner;
                """
                )

    asyncio.run(scenario())
