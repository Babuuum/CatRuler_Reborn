"""Archived control exception: real PG16, exact evidence, and no retry."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.repository import _PREDECESSOR
from app.publication_queue.runtime import RuntimeDeniedError
from f6_tests.test_queue_supervisor import ACCOUNT, plans
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools.catruler_queue_install import Plan, materialize, retire_control

SCHEMA = Path("app/publication_queue/schema.sql")
MIGRATION = Path("deploy/catruler-queue/retired-control.sql")
START, END = "-- BEGIN RETIRED CONTROL SCHEMA", "-- END RETIRED CONTROL SCHEMA"


def test_additive_schema_parity_and_root_service_implicit():
    def suffix(path):
        return path.read_text().split(START)[1].split(END)[0]

    assert suffix(SCHEMA) == suffix(MIGRATION)
    unit = Path("deploy/catruler-queue/catruler-queue.service").read_text().splitlines()
    assert not any(line.startswith("User=") for line in unit)
    assert "Group=root" in unit
    assert "NoNewPrivileges=yes" in unit and "ProtectSystem=strict" in unit
    assert len([line for line in unit if line.startswith("LoadCredential=")]) == 1
    assert "CapabilityBoundingSet=CAP_SETUID CAP_SETGID CAP_KILL" in unit


async def seed(f, cluster_config, *, future=False, legacy=False):
    if legacy:
        async with f.engine.begin() as conn:
            await conn.execute(text("DROP SCHEMA publication_f6 CASCADE"))
            driver = (await conn.get_raw_connection()).driver_connection
            await driver.execute(SCHEMA.read_text().split(START)[0])
    else:
        await f.sql("DELETE FROM publication_f6.appointment")
        await f.sql("DELETE FROM publication_f6.target")
    await f.sql(
        "INSERT INTO publication_f6.free_policy VALUES (:account,10)", account=ACCOUNT
    )
    await f.sql(
        """
        INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id)
        VALUES('one',1,true,true,true,:account,'cf_flux_klein',7)
    """,
        account=ACCOUNT,
    )
    worker = "rollover_" + uuid4().hex
    await f.sql(f"CREATE ROLE {worker} NOLOGIN")
    now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
    old, _ = plans(now if future else now - timedelta(hours=2), worker)
    spec = old.control
    await f.sql(
        """
        INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
        VALUES('one',:due,:prep,:end)
    """,
        due=spec.due,
        prep=spec.prepare_at,
        end=spec.deadline,
    )
    await f.sql(
        """
        INSERT INTO publication_f6.runtime_arm VALUES('one',:due,:digest,true)
    """,
        due=spec.due,
        digest=spec.plan_hash(),
    )
    await f.sql(
        """
        INSERT INTO publication_f6.event(target,due,at,kind)
        VALUES('one',:due,clock_timestamp(),'scheduled')
    """,
        due=spec.due,
    )
    if legacy:
        before = (await f.sql("SELECT * FROM publication_f6.appointment")).all()
        async with f.engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(MIGRATION.read_text())
        assert (await f.sql("SELECT * FROM publication_f6.appointment")).all() == before
    await f.sql(f"GRANT USAGE ON SCHEMA publication_f6 TO {worker}")
    await f.sql(
        f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {worker}"
    )
    await f.sql(
        f"GRANT SELECT ON publication_f6.retired_control,publication_f6.retired_control_valid TO {worker}"
    )
    return (
        now,
        old,
        dict(database="vk_test", role="vk_owner", marker=cluster_config[1]),
        worker,
    )


async def migrate_tail(f, *, after_quarantine=False):
    """Advance the old-format synthetic fixture to the current installer."""
    tail = (
        "generation-quarantine.sql",
        "caption-fallback.sql",
        "caption-projection-v2.sql",
        "caption-body-v3.sql",
        "caption-admission-diagnostics.sql",
        "queue-expiry-reconcile.sql",
    )
    before = (await f.sql("SELECT * FROM publication_f6.appointment")).all()
    for migration in tail[1:] if after_quarantine else tail:
        async with f.engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(
                Path("deploy/catruler-queue", migration).read_text()
            )
    assert (await f.sql("SELECT * FROM publication_f6.appointment")).all() == before


async def cleanup(f, worker):
    await f.sql(f"DROP OWNED BY {worker}")
    await f.sql(f"DROP ROLE {worker}")


def replacement(old, now):
    generated, new = plans(now, old.db_role)
    base2 = replace(
        old,
        occurrence=generated.control.occurrence,
        due=generated.control.due,
        deadline=generated.control.deadline,
    )
    return Plan(base2, ()), Plan(
        base2,
        tuple(
            replace(base2, occurrence=s.occurrence, due=s.due, deadline=s.deadline)
            for s in new.run
        ),
    )


async def confirm(f, due):
    await f.sql(
        """
        UPDATE publication_f6.appointment SET
        state='confirmed',caption='synthetic established result',
        frames=ARRAY['a'::bytea,'b'::bytea,'c'::bytea,'d'::bytea],
        frame_hashes=ARRAY(SELECT encode(sha256(convert_to(i,'UTF8')),'hex')
                           FROM unnest(ARRAY['a','b','c','d']) i),
        accepted_at=clock_timestamp(),wall_group_id=7,post_id=42
        WHERE due=:due
    """,
        due=due,
    )


@pytest.mark.parametrize(
    "case", ["fresh", "legacy", "missed", "lost_ack", "rolled_back_ack"]
)
def test_real_rollover_and_exact_nine(cluster, case, tmp_path):  # noqa: F811
    async def check(f):
        now, old, admin, worker = await seed(f, cluster, legacy=case == "legacy")
        spec = old.control
        receipt = tmp_path / f"billing-{spec.plan_hash()}.json"
        receipt.write_bytes(b"synthetic immutable local attempt receipt")
        try:
            if case == "legacy":
                await migrate_tail(f)
            if case == "missed":
                await f.sql("UPDATE publication_f6.appointment SET state='missed'")
                await f.sql(
                    """INSERT INTO publication_f6.event(target,due,at,kind)
                              VALUES('one',:due,clock_timestamp(),'missed')""",
                    due=spec.due,
                )
            prior = (await f.sql("SELECT * FROM publication_f6.event")).all()
            new, pilot = replacement(spec, now)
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
                            raise TimeoutError("synthetic commit rollback")
                    raise TimeoutError("synthetic committed acknowledgement lost")

            use = AckLost() if case in ("lost_ack", "rolled_back_ack") else f.engine
            if case == "rolled_back_ack":
                with pytest.raises(TimeoutError):
                    await retire_control(use, admin, old)
                assert (
                    await f.sql("SELECT count(*) FROM publication_f6.retired_control")
                ).scalar_one() == 0
                assert (
                    await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
                ).scalar_one() is True
                return
            assert await retire_control(use, admin, old) == "retired"
            assert await retire_control(f.engine, admin, old) == "already_retired"
            assert (await f.sql("SELECT * FROM publication_f6.event")).all() == prior
            assert receipt.read_bytes() == b"synthetic immutable local attempt receipt"
            assert (
                await f.sql(
                    "SELECT occurrence,plan_hash FROM publication_f6.retired_control_valid"
                )
            ).one() == (spec.occurrence, spec.plan_hash())
            with pytest.raises(RuntimeDeniedError):
                await materialize(
                    f.engine,
                    admin,
                    Plan(replace(new.control, occurrence=spec.occurrence), ()),
                )
            assert await materialize(f.engine, admin, new) == "materialized"
            assert await materialize(f.engine, admin, new) == "already_materialized"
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
            assert await materialize(f.engine, admin, pilot) == "already_materialized"
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.appointment")
            ).scalar_one() == 11
            assert await retire_control(f.engine, admin, old) == "already_retired"
        finally:
            await cleanup(f, worker)

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "case",
    [
        "unknown",
        "preparing",
        "owner",
        "lease",
        "attempt",
        "prep_flag",
        "send_flag",
        "receipt",
        "fixture",
        "material",
        "references",
        "planned_generation",
        "vk",
        "unexpected_event",
        "missing_event",
        "unexpired",
        "scope",
        "hash",
        "successor",
        "orphan",
        "acl",
        "stale_missed",
    ],
)
def test_refuse_uncertainty_or_scope_drift(cluster, case):  # noqa: F811
    async def check(f):
        now, old, admin, worker = await seed(f, cluster, future=case == "unexpired")
        spec = old.control
        updates = {
            "unknown": "state='unknown'",
            "preparing": "state='preparing'",
            "owner": "owner=gen_random_uuid()",
            "lease": "lease_until=clock_timestamp()",
            "attempt": "prep_attempts=1",
            "prep_flag": "prepare_started=true",
            "send_flag": "dispatch_started=true",
            "receipt": "post_id=33",
            "fixture": "fixture_recipe='fixture'",
            "references": "bridge_refs=ARRAY['a','b','c','d']",
            "stale_missed": "state='missed'",
        }
        try:
            if case in updates:
                await f.sql("UPDATE publication_f6.appointment SET " + updates[case])
            if case == "material":
                await confirm(f, spec.due)
                await f.sql("UPDATE publication_f6.appointment SET state='pending'")
            if case == "planned_generation":
                await f.sql(
                    """
                    INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model)
                    VALUES('one',:due,0,repeat('a',64),:account,'fixture','route','model')
                """,
                    due=spec.due,
                    account=ACCOUNT,
                )
            if case == "vk":
                await confirm(f, spec.due)
                await f.sql(
                    """
                    UPDATE publication_f6.appointment SET state='uploading',owner=gen_random_uuid(),
                         epoch=1,lease_until=clock_timestamp()
                """
                )
                await f.sql(
                    """
                    INSERT INTO publication_f6.vk_run
                    SELECT target,due,gen_random_uuid(),lease_until,owner,epoch,wall_group_id,
                           encode(sha256(convert_to(caption,'UTF8')),'hex')
                    FROM publication_f6.appointment
                """
                )
                # Deliberately model a damaged legacy row whose durable VK
                # evidence survived after its appointment flags were erased.
                # This touches only the independently guarded disposable schema.
                await f.sql(
                    """
                    ALTER TABLE publication_f6.appointment
                    DISABLE TRIGGER appointment_sealed_manifest
                """
                )
                await f.sql(
                    """
                    UPDATE publication_f6.appointment
                    SET state='pending',owner=NULL,epoch=NULL,lease_until=NULL,
                        wall_group_id=NULL,accepted_at=NULL,post_id=NULL,
                        frames=NULL,frame_hashes=NULL,caption=NULL
                """
                )
                await f.sql(
                    """
                    ALTER TABLE publication_f6.appointment
                    ENABLE TRIGGER appointment_sealed_manifest
                """
                )
            if case == "fixture":
                await f.sql(
                    "INSERT INTO publication_f6.fixture_item(target,due,ordinal) VALUES('one',:due,0)",
                    due=spec.due,
                )
            if case in ("unexpected_event", "stale_missed"):
                await f.sql(
                    """
                    INSERT INTO publication_f6.event(target,due,at,kind)
                    VALUES('one',:due,:at,:kind)
                """,
                    due=spec.due,
                    at=spec.prepare_at,
                    kind="missed" if case == "stale_missed" else "prepare_started",
                )
            if case == "missing_event":
                await f.sql("DELETE FROM publication_f6.event")
            if case == "scope":
                old = Plan(replace(spec, epoch=2), ())
            if case == "hash":
                await f.sql(
                    "UPDATE publication_f6.runtime_arm SET plan_hash=repeat('a',64)"
                )
            if case == "successor":
                await f.sql(
                    """
                    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor)
                    VALUES('one',:due,:due,:end,:prior)
                """,
                    due=now,
                    end=now + timedelta(seconds=30),
                    prior=spec.due,
                )
            if case == "orphan":
                await f.sql(
                    "INSERT INTO publication_f6.runtime_arm VALUES('one',:due,repeat('a',64),true)",
                    due=now,
                )
            if case == "acl":
                await f.sql(
                    f"GRANT UPDATE(reason) ON publication_f6.retired_control TO {worker}"
                )

            snapshots = [
                (await f.sql(f"SELECT * FROM publication_f6.{table}")).all()
                for table in ("runtime_arm", "appointment", "event")
            ]
            with pytest.raises(RuntimeDeniedError):
                await retire_control(f.engine, admin, old)
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.retired_control")
            ).scalar_one() == 0
            assert [
                (await f.sql(f"SELECT * FROM publication_f6.{table}")).all()
                for table in ("runtime_arm", "appointment", "event")
            ] == snapshots
        finally:
            await cleanup(f, worker)

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "case",
    ["corrupt_marker", "explicit_predecessor", "missing_explicit", "foreign_hash"],
)
def test_archive_is_not_a_blanket_missed_exception(cluster, case):  # noqa: F811
    async def check(f):
        now, old, admin, worker = await seed(f, cluster)
        spec = old.control
        try:
            assert await retire_control(f.engine, admin, old) == "retired"
            new, _ = replacement(spec, now)
            if case == "foreign_hash":
                with pytest.raises(DBAPIError):
                    await f.sql(
                        "UPDATE publication_f6.retired_control SET plan_hash=repeat('f',64)"
                    )
                return
            if case == "corrupt_marker":
                await f.sql("UPDATE publication_f6.runtime_arm SET enabled=true")
                with pytest.raises(RuntimeDeniedError):
                    await materialize(f.engine, admin, new)
                return
            assert await materialize(f.engine, admin, new) == "materialized"
            await f.sql(
                "UPDATE publication_f6.appointment SET predecessor=:prior WHERE due=:due",
                prior=(
                    spec.due - timedelta(minutes=1)
                    if case == "missing_explicit"
                    else spec.due
                ),
                due=new.control.due,
            )
            assert (
                await f.sql(
                    f"SELECT {_PREDECESSOR} FROM publication_f6.appointment a WHERE due=:due",
                    due=new.control.due,
                )
            ).scalar_one() is False
            assert (
                await f.sql(
                    "SELECT blocker FROM publication_f6.operator_slots WHERE due=:due",
                    due=new.control.due,
                )
            ).scalar_one() == "predecessor_unverified"
        finally:
            await cleanup(f, worker)

    asyncio.run(scenario(cluster, check))
