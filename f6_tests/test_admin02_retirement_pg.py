"""Only the owned PG16 harness may execute these synthetic historical records."""

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from asyncpg.exceptions import CheckViolationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from f6_tests.test_admin_prep_pg import scope, script
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from offline_tests.test_admin02_attestation import receipt
from tools import catruler_queue_retire_admin02 as retire

INSTALL = "admin02-retirement.sql"
REVERT = "admin02-retirement-revert-empty-only.sql"


@asynccontextmanager
async def historical(f):
    async with scope(f, 4, historical=True) as (admin, worker, _, before, _, _):
        spec = replace(before, source=retire.AFFECTED, image=retire.OCI)
        data, _, _ = receipt(plan=spec)
        now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
        data["quiescence_at"] = (
            (now - timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
        )
        data["issue"] = now.isoformat().replace("+00:00", "Z")
        p = retire.attest(json.dumps(data).encode(), spec, now)
        # Re-seal the mock plan before creating any immutable history.
        await f.sql("DELETE FROM publication_f6.expiry_scope")
        await f.sql("UPDATE publication_f6.runtime_arm SET plan_hash=:plan", **p)
        await f.sql(
            """INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
               VALUES (:target,:due,:prep,:end,:plan,:epoch,:occurrence)""",
            **(p | dict(prep=spec.prepare_at, end=spec.deadline, epoch=spec.epoch)),
        )
        await f.sql(
            """UPDATE publication_f6.appointment SET state='missed',owner=:owner,
               epoch=:epoch,wall_group_id=:group,lease_until=:lease,prep_attempts=1""",
            **(p | dict(epoch=spec.epoch, group=spec.group)),
        )
        await f.sql(
            """INSERT INTO catruler_admin_prep.grant_v1(
              approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,account,model,
              source_sha,installed_oci,config_hash,plan_hash,worker,utc_day,expires_at,issued_at,issuer)
              VALUES (:approval,:occurrence,:target,:due,:prep,:end,:epoch,:group,:account,'cf_flux_klein',
              :source,:image,:config,:plan,CAST(:worker AS name),:day,:expires,:issued,'catruler_queue_admin')""",
            **(
                p
                | dict(
                    prep=spec.prepare_at,
                    end=spec.deadline,
                    epoch=spec.epoch,
                    group=spec.group,
                    account=spec.generation_account,
                    source=spec.source,
                    image=spec.image,
                    worker=spec.db_role,
                    day=spec.due.date(),
                    expires=spec.deadline,
                    issued=datetime.fromisoformat(data["start"]) - timedelta(seconds=1),
                )
            ),
        )
        await f.sql(
            "INSERT INTO catruler_admin_prep.consumed_v1 VALUES(:approval,:owner,:claim,:lease,txid_current())",
            **p,
        )
        await f.sql(
            "UPDATE publication_f6.event SET at=:scheduled WHERE kind='scheduled'", **p
        )
        await f.sql(
            """INSERT INTO publication_f6.event(target,due,at,kind)
               VALUES(:target,:due,:claim,'preparing'),(:target,:due,:audit,'missed')""",
            **p,
        )
        await f.sql(
            """INSERT INTO publication_f6.expiry_audit
               SELECT target,due,prepare_at,deadline,plan_hash,epoch,occurrence,:audit,'missed'
               FROM publication_f6.expiry_scope""",
            **p,
        )
        await script(f, "unstarted-retirement.sql")
        await script(f, INSTALL)
        yield admin, worker, spec, p


async def act(engine, p, stmt=retire._ARCHIVE):
    async with engine.begin() as conn:
        return (await conn.execute(stmt, p)).scalar_one()


async def original_rows(f):
    tables = (
        "publication_f6.appointment",
        "publication_f6.event",
        "publication_f6.expiry_audit",
        "publication_f6.prep_budget",
        "catruler_admin_prep.grant_v1",
        "catruler_admin_prep.consumed_v1",
        "catruler_admin_prep.unstarted_admission_v1",
        "catruler_admin_prep.unstarted_retirement_v1",
    )
    return [
        tuple(
            (
                await f.sql(f"SELECT row_to_json(t)::text FROM {name} t ORDER BY 1")
            ).scalars()
        )
        for name in tables
    ]


def test_archive_exact_positive_concurrent_preserved_facts_and_rollback_refusal(
    cluster,  # noqa: F811
):
    async def check(f):
        async with historical(f) as (admin, worker, _, p):
            original = await original_rows(f)
            assert await act(admin, p) is False
            with pytest.raises(DBAPIError) as forbidden:
                await act(admin, p, retire._STAGE)
            assert forbidden.value.orig.sqlstate == "42501"
            with pytest.raises(DBAPIError) as worker_forbidden:
                await act(worker, p, retire._STAGE)
            assert worker_forbidden.value.orig.sqlstate == "42501"
            async with admin.begin() as conn:
                role_receipt = (
                    await conn.execute(
                        text(
                            """
                    SELECT has_table_privilege(session_user,'catruler_admin_prep.admin02_admission_v1','SELECT'),
                           has_table_privilege(session_user,'catruler_admin_prep.admin02_admission_v1','INSERT'),
                           pg_has_role(session_user,(SELECT relowner FROM pg_class
                              WHERE oid='catruler_admin_prep.admin02_admission_v1'::regclass),'MEMBER')
                """
                        )
                    )
                ).one()
                assert role_receipt == (False, False, False)
            staged = await asyncio.gather(
                act(f.engine, p, retire._STAGE), act(f.engine, p, retire._STAGE)
            )
            assert sorted(staged) == [False, True]
            assert await act(admin, p | {"attestation": "e" * 64}) is False
            outcomes = await asyncio.gather(act(admin, p), act(admin, p))
            assert sorted(outcomes) == [False, True]
            assert await act(admin, p, retire._CONFIRMED) is True
            assert (
                await act(admin, p | {"attestation": "d" * 64}, retire._CONFIRMED)
                is False
            )
            assert await original_rows(f) == original
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is False
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.retired_control_valid")
            ).scalar_one() == 1
            with pytest.raises(DBAPIError):
                await act(worker, p)
            with pytest.raises(DBAPIError):
                await act(worker, p, retire._CONFIRMED)
            with pytest.raises(CheckViolationError) as denied_revert:
                await _revert_fresh(f)
            assert type(denied_revert.value) is CheckViolationError
            assert denied_revert.value.sqlstate == "23514"
            assert await act(admin, p, retire._CONFIRMED) is True

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "approval",
        "recurrence",
        "lease",
        "audit",
        "config",
        "scheduled",
        "marker_sha",
        "extra_event",
        "revoked",
        "extra_slot",
    ],
)
def test_archive_rejects_mismatched_tuple_and_evidence(cluster, fault):  # noqa: F811

    async def check(f):
        async with historical(f) as (admin, _, spec, p):
            assert await act(f.engine, p, retire._STAGE)
            if fault == "owner":
                p = p | {"owner": p["occurrence"]}
            elif fault == "approval":
                p = p | {"approval": p["occurrence"]}
            elif fault == "recurrence":
                p = p | {"occurrence": p["approval"]}
            elif fault in ("lease", "audit", "scheduled"):
                p = p | {fault: p[fault] + timedelta(seconds=1)}
            elif fault in ("config", "marker_sha"):
                p = p | {fault: "b" * 64}
            elif fault == "extra_event":
                await f.sql(
                    "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,:claim,'prepare_started')",
                    **p,
                )
            elif fault == "revoked":
                await f.sql(
                    "INSERT INTO catruler_admin_prep.revoked_v1 VALUES(:approval,:claim,'catruler_queue_admin')",
                    **p,
                )
            elif fault == "extra_slot":
                await f.sql(
                    """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor)
                       VALUES(:target,:future,:due,:end,:due)""",
                    **(
                        p
                        | dict(
                            future=spec.due + timedelta(minutes=30),
                            end=spec.due + timedelta(minutes=31),
                        )
                    ),
                )
            saved = await original_rows(f)
            assert await act(admin, p) is False
            assert await original_rows(f) == saved
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is True
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.retired_control")
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


def test_empty_migration_exact_view_shape_and_rollback(cluster):  # noqa: F811
    async def check(f):
        async with scope(f, 4, historical=True):
            await script(f, "unstarted-retirement.sql")
            oracle = """SELECT c.relowner,c.relacl::text,
                   array(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 ORDER BY a.attnum)
                   FROM pg_class c WHERE c.oid='publication_f6.retired_control_valid'::regclass"""
            before = (await f.sql(oracle)).one()
            rows = await original_rows(f)
            await script(f, INSTALL)
            assert (await f.sql(oracle)).one() == before
            await _revert_fresh(f)
            assert (await f.sql(oracle)).one() == before
            assert await original_rows(f) == rows

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "drift",
    [
        "epoch",
        "wall_group_id",
        "free_account",
        "free_model",
        "legacy_stopped",
        "restore_verified",
        "armed",
        "bridge_fixture",
    ],
)
def test_locked_db_denies_every_target_drift_after_dba_admission(
    cluster, drift  # noqa: F811
):  # noqa: F811
    async def check(f):
        async with historical(f) as (admin, _, _, p):
            assert await act(f.engine, p, retire._STAGE)
            if drift == "free_account":
                await f.sql(
                    "INSERT INTO publication_f6.free_policy VALUES ('drift-account',4)"
                )
            values = dict(
                epoch="2",
                wall_group_id="8",
                free_account="'drift-account'",
                free_model="'drift-model'",
                legacy_stopped="false",
                restore_verified="false",
                armed="false",
                bridge_fixture="true",
            )
            await f.sql(f"UPDATE publication_f6.target SET {drift}={values[drift]}")
            before = await original_rows(f)
            assert await act(admin, p) is False
            assert await original_rows(f) == before
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is True
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.retired_control")
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("expired", [False, True])
def test_pending_admission_single_use_expiry_and_no_empty_rollback(
    cluster, expired  # noqa: F811
):  # noqa: F811
    async def check(f):
        async with historical(f) as (admin, _, _, p):
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            assert not await act(
                f.engine,
                p | {"authority_expires": now + timedelta(minutes=6)},
                retire._STAGE,
            )
            # Tight but separately proof-bounded TTL; no real providers or external clocks.
            p = p | {"authority_expires": now + timedelta(seconds=2)}
            assert await act(f.engine, p, retire._STAGE)
            with pytest.raises(CheckViolationError) as denied_revert:
                await _revert_fresh(f)
            assert type(denied_revert.value) is CheckViolationError
            assert denied_revert.value.sqlstate == "23514"
            if expired:
                await f.sql("SELECT pg_sleep(2.1)")
                assert not await act(admin, p)
                assert not await act(
                    f.engine,
                    p | {"authority_expires": now + timedelta(minutes=1)},
                    retire._STAGE,
                )
                assert (
                    await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
                ).scalar_one() is True
            else:
                assert await act(admin, p)
                await f.sql("SELECT pg_sleep(2.1)")
                assert await act(admin, p, retire._CONFIRMED) is True
                assert not await act(admin, p)
            assert (
                await f.sql(
                    "SELECT count(*) FROM catruler_admin_prep.admin02_admission_v1"
                )
            ).scalar_one() == 1

    asyncio.run(scenario(cluster, check))


def test_preexisting_view_owner_without_usage_denies_no_catalog_or_acl_drift(
    cluster,  # noqa: F811
):  # noqa: F811
    async def check(f):
        async with scope(f, 4, historical=True):
            await script(f, "unstarted-retirement.sql")
            await f.sql("CREATE ROLE isolated_view_owner NOLOGIN NOINHERIT")
            try:
                await f.sql(
                    "ALTER VIEW publication_f6.retired_control_valid OWNER TO isolated_view_owner"
                )
                acl = "SELECT relowner,relacl::text FROM pg_class WHERE oid='publication_f6.retired_control_valid'::regclass"
                before = (await f.sql(acl)).one()
                with pytest.raises(Exception) as rejected:
                    await script(f, INSTALL)
                assert getattr(rejected.value, "sqlstate", None) == "23514"
                assert (await f.sql(acl)).one() == before
                assert (
                    await f.sql(
                        "SELECT to_regclass('catruler_admin_prep.admin02_admission_v1')"
                    )
                ).scalar_one() is None
                assert not (
                    await f.sql(
                        "SELECT has_schema_privilege('isolated_view_owner','catruler_admin_prep','USAGE')"
                    )
                ).scalar_one()
            finally:
                await f.sql(
                    "ALTER VIEW publication_f6.retired_control_valid OWNER TO CURRENT_USER"
                )
                await f.sql("DROP ROLE isolated_view_owner")

    asyncio.run(scenario(cluster, check))


def test_real_admin_waits_on_authority_change_then_cannot_archive(
    cluster,  # noqa: F811
):  # noqa: F811
    async def check(f):
        async with historical(f) as (admin, _, _, p):
            assert await act(f.engine, p, retire._STAGE)
            unchanged = await original_rows(f)
            await f.sql("GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_admin")
            await f.sql(
                "GRANT SELECT(legacy_stopped,name) ON publication_f6.target TO catruler_queue_admin"
            )
            async with admin.begin() as writer, f.engine.begin() as authority:
                pid = (
                    await writer.execute(text("SELECT pg_backend_pid()"))
                ).scalar_one()
                before = (
                    await writer.execute(
                        text(
                            "SELECT legacy_stopped FROM publication_f6.target WHERE name=:target"
                        ),
                        p,
                    )
                ).scalar_one()
                assert before is True
                await authority.execute(
                    text(
                        "UPDATE publication_f6.target SET legacy_stopped=false WHERE name=:target"
                    ),
                    p,
                )
                waited = asyncio.create_task(writer.execute(retire._ARCHIVE, p))
                for _ in range(100):
                    waiting = (
                        await f.sql(
                            "SELECT wait_event_type='Lock' FROM pg_stat_activity WHERE pid=:pid",
                            pid=pid,
                        )
                    ).scalar_one_or_none()
                    if waiting:
                        break
                    if waited.done():
                        await waited
                        pytest.fail(
                            "archive did not wait for the other target row owner"
                        )
                    await asyncio.sleep(0.01)
                else:
                    pytest.fail("native lock wait was not observed")
                assert not waited.done()
                await authority.commit()
                assert (await asyncio.wait_for(waited, timeout=3)).scalar_one() is False
            assert await original_rows(f) == unchanged
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is True
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.retired_control")
            ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("committed", [True, False])
def test_actual_cli_commit_ack_boundary_once_and_only_readonly_reconcile(
    cluster, committed  # noqa: F811
):  # noqa: F811
    from types import SimpleNamespace

    from sqlalchemy import event

    async def check(f):
        async with historical(f) as (admin, _, spec, p):
            assert await act(f.engine, p, retire._STAGE)
            await f.sql("GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_admin")
            await f.sql(
                """GRANT SELECT ON publication_f6.target,publication_f6.appointment,
                publication_f6.runtime_arm,publication_f6.retired_control,publication_f6.retired_control_valid
                TO catruler_queue_admin"""
            )
            await f.sql(
                "GRANT UPDATE(armed) ON publication_f6.target TO catruler_queue_admin"
            )
            identity = (
                await f.sql(
                    "SELECT current_database(),shobj_description(oid,'pg_database') "
                    "FROM pg_database WHERE datname=current_database()"
                )
            ).one()
            ctx = {
                "database": identity[0],
                "role": "catruler_queue_admin",
                "marker": identity[1],
            }
            plan = SimpleNamespace(control=spec, run=())
            plan.validate = lambda: plan
            before = await original_rows(f)
            evidence = []

            def tap(_conn, _cursor, statement, _params, _context, _many):
                if "SET TRANSACTION READ ONLY" in statement:
                    evidence.append("readonly")
                elif (
                    "SELECT catruler_admin_prep.archive_admin02_confirmed_v1("
                    in statement
                ):
                    evidence.append("confirm")
                elif "SELECT catruler_admin_prep.archive_admin02_v1(" in statement:
                    evidence.append("write")

            class DetachedAck:
                @asynccontextmanager
                async def begin(self):
                    async with admin.begin() as conn:
                        yield conn
                        if not committed:
                            raise OSError("fixture: acknowledgement lost before commit")
                    raise OSError(
                        "fixture: acknowledgement lost after exact PostgreSQL commit"
                    )

                def connect(self):
                    return admin.connect()

            event.listen(admin.sync_engine, "before_cursor_execute", tap)
            try:
                if committed:
                    assert (
                        await retire.archive(DetachedAck(), ctx, plan, p) == "retired"
                    )
                else:
                    with pytest.raises(retire.ArchiveUnknownError):
                        await retire.archive(DetachedAck(), ctx, plan, p)
            finally:
                event.remove(admin.sync_engine, "before_cursor_execute", tap)
            assert evidence == (
                ["write", "readonly", "confirm"] if committed else ["write", "readonly"]
            )
            assert await original_rows(f) == before
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is not committed
            assert (
                await f.sql(
                    "SELECT count(*) FROM catruler_admin_prep.admin02_admission_v1"
                )
            ).scalar_one() == 1
            assert (
                await f.sql(
                    "SELECT count(*) FROM catruler_admin_prep.admin02_retirement_v1"
                )
            ).scalar_one() == int(committed)

    asyncio.run(scenario(cluster, check))


def test_unprivileged_independent_login_is_only_public_not_queue_admin_or_dba(
    cluster,  # noqa: F811
):  # noqa: F811
    from uuid import uuid4

    from sqlalchemy.ext.asyncio import create_async_engine

    async def check(f):
        async with historical(f) as (admin, _, _, p):
            actor = "retire_public_" + uuid4().hex
            fixture_password = uuid4().hex
            await f.sql(
                f"CREATE ROLE \"{actor}\" LOGIN NOINHERIT PASSWORD '{fixture_password}'"
            )
            outsider = create_async_engine(
                f.engine.url.set(username=actor, password=fixture_password),
                hide_parameters=True,
            )
            try:
                async with outsider.begin() as conn:
                    ident = (
                        await conn.execute(text("SELECT session_user,current_user"))
                    ).one()
                    assert ident == (actor, actor)
                dba = (await f.sql("SELECT session_user")).scalar_one()
                for stmt in (
                    retire._STAGE,
                    retire._ARCHIVE,
                    retire._CONFIRMED,
                    text(
                        "SELECT count(*) FROM catruler_admin_prep.admin02_admission_v1"
                    ),
                    text(
                        "SELECT count(*) FROM catruler_admin_prep.admin02_retirement_v1"
                    ),
                    text(f'SET ROLE "{dba}"'),
                    text("SET ROLE catruler_queue_admin"),
                ):
                    with pytest.raises(DBAPIError) as forbidden:
                        await act(outsider, p, stmt)
                    assert forbidden.value.orig.sqlstate == "42501"
                assert not await act(admin, p)
            finally:
                await outsider.dispose()
                await f.sql(f'DROP ROLE "{actor}"')

    asyncio.run(scenario(cluster, check))


def test_prior_e29_retirement_remains_valid_nonempty_history(cluster):  # noqa: F811
    from uuid import uuid4

    from f6_tests.test_admin_unstarted_pg import historical as earlier
    from tools import catruler_queue_retire_admin_unstarted as old

    async def check(f):
        async with earlier(f) as (admin, _, previous, old_p):
            assert await act(f.engine, old_p, old._STAGE)
            assert await act(admin, old_p, old._ARCHIVE)
            before_prior = await original_rows(f)
            assert await act(admin, old_p, old._CONFIRMED)
            await script(f, INSTALL)
            assert await original_rows(f) == before_prior
            assert await act(admin, old_p, old._CONFIRMED)
            # A second independently attested control (same target, no
            # predecessor) may be retired without touching the old history.
            spec = replace(
                previous,
                source=retire.AFFECTED,
                image=retire.OCI,
                occurrence=uuid4(),
                due=previous.due + timedelta(seconds=15),
                deadline=previous.deadline + timedelta(seconds=15),
            )
            data, _, _ = receipt(plan=spec)
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            data["quiescence_at"] = (
                (now - timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
            )
            data["issue"] = now.isoformat().replace("+00:00", "Z")
            p = retire.attest(json.dumps(data).encode(), spec, now)
            seed = p | dict(
                prep=spec.prepare_at,
                end=spec.deadline,
                epoch=spec.epoch,
                group=spec.group,
                account=spec.generation_account,
                source=spec.source,
                image=spec.image,
                worker=spec.db_role,
                day=spec.due.date(),
                expires=spec.deadline,
                issued=datetime.fromisoformat(data["start"]) - timedelta(seconds=1),
            )
            await f.sql(
                """INSERT INTO publication_f6.appointment(
                target,due,prepare_at,deadline,state,owner,epoch,wall_group_id,lease_until,prep_attempts)
                VALUES(:target,:due,:prep,:end,'missed',:owner,:epoch,:group,:lease,1)""",
                **seed,
            )
            await f.sql(
                "INSERT INTO publication_f6.runtime_arm VALUES(:target,:due,:plan,true)",
                **seed,
            )
            await f.sql(
                """INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
                   VALUES(:target,:due,:prep,:end,:plan,:epoch,:occurrence)""",
                **seed,
            )
            await f.sql(
                """INSERT INTO catruler_admin_prep.grant_v1(
                 approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,account,model,
                 source_sha,installed_oci,config_hash,plan_hash,worker,utc_day,expires_at,issued_at,issuer)
                 VALUES(:approval,:occurrence,:target,:due,:prep,:end,:epoch,:group,:account,'cf_flux_klein',
                  :source,:image,:config,:plan,CAST(:worker AS name),:day,:expires,:issued,'catruler_queue_admin')""",
                **seed,
            )
            await f.sql(
                "INSERT INTO catruler_admin_prep.consumed_v1 VALUES(:approval,:owner,:claim,:lease,txid_current())",
                **p,
            )
            await f.sql(
                """INSERT INTO publication_f6.event(target,due,at,kind)
                  VALUES(:target,:due,:scheduled,'scheduled'),(:target,:due,:claim,'preparing'),(:target,:due,:audit,'missed')""",
                **p,
            )
            await f.sql(
                """INSERT INTO publication_f6.expiry_audit
                  SELECT target,due,prepare_at,deadline,plan_hash,epoch,occurrence,:audit,'missed'
                  FROM publication_f6.expiry_scope WHERE (target,due)=(:target,:due)""",
                **p,
            )
            before = await original_rows(f)
            assert await act(f.engine, p, retire._STAGE)
            assert await act(admin, p)
            assert await act(admin, p, retire._CONFIRMED)
            assert await act(admin, old_p, old._CONFIRMED)
            assert await original_rows(f) == before
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.retired_control_valid")
            ).scalar_one() == 2

    asyncio.run(scenario(cluster, check))


ISOLATION = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"


def _revert_sql_lines():
    path = Path(__file__).parents[1] / "deploy/catruler-queue/admin-prep" / REVERT
    lines = path.read_text().splitlines()
    assert lines[:2] == ["BEGIN;", ISOLATION]
    assert lines[-1] == "COMMIT;"
    return lines[1:-1]


async def _revert_native(conn, *, include_isolation=False):
    lines = _revert_sql_lines()
    # Test transaction begins with the exact production isolation statement
    # (before any snapshot query). Separate it from the rest only so the
    # race fixture can identify the backend PID without changing isolation.
    sql = "\n".join(lines if include_isolation else lines[1:])
    raw = await conn.get_raw_connection()
    await raw.driver_connection.execute(sql)


async def _revert_fresh(f):
    async with f.engine.begin() as conn:
        await conn.execute(text(_revert_sql_lines()[0]))
        await _revert_native(conn)


async def _wait_lock(f, pid, task):
    for _ in range(100):
        if task.done():
            return False
        waiting = (
            await f.sql(
                """SELECT wait_event_type='Lock' FROM pg_stat_activity WHERE pid=:pid""",
                pid=pid,
            )
        ).scalar_one_or_none()
        if waiting:
            return True
        await asyncio.sleep(0.01)
    return False


@pytest.mark.parametrize("stage_first", [True, False])
def test_empty_revert_and_owner_stage_serialize_without_evidence_loss(
    cluster, stage_first  # noqa: F811
):
    async def check(f):
        async with historical(f) as (_, _, _, p):
            before = await original_rows(f)
            async with f.engine.begin() as writer, f.engine.begin() as reverter:
                await reverter.execute(text(_revert_sql_lines()[0]))
                writer_pid = (
                    await writer.execute(text("SELECT pg_backend_pid()"))
                ).scalar_one()
                revert_pid = (
                    await reverter.execute(text("SELECT pg_backend_pid()"))
                ).scalar_one()
                assert writer_pid != revert_pid
                if stage_first:
                    # Owner stage is native and accepted but not committed.
                    assert (await writer.execute(retire._STAGE, p)).scalar_one() is True
                    reverting = asyncio.create_task(_revert_native(reverter))
                    try:
                        assert await _wait_lock(f, revert_pid, reverting)
                        # This must be the lock on the admission table itself,
                        # before the empty observation (not a later DROP).
                        assert (
                            await f.sql(
                                """SELECT EXISTS (
                                   SELECT FROM pg_locks
                                   WHERE pid=:pid AND NOT granted
                                   AND mode='AccessExclusiveLock'
                                   AND relation='catruler_admin_prep.admin02_admission_v1'::regclass)""",
                                pid=revert_pid,
                            )
                        ).scalar_one()
                        await writer.commit()
                        with pytest.raises(CheckViolationError) as denied:
                            await asyncio.wait_for(reverting, timeout=3)
                        assert denied.value.sqlstate == "23514"
                    finally:
                        if not reverting.done():
                            reverting.cancel()
                            await asyncio.gather(reverting, return_exceptions=True)
                else:
                    # The complete real revert runs in one uncommitted tx.
                    # A second owner session may wait, or deny immediately,
                    # but must never successfully stage erased evidence.
                    await _revert_native(reverter)
                    staging = asyncio.create_task(writer.execute(retire._STAGE, p))
                    try:
                        waiting = await _wait_lock(f, writer_pid, staging)
                        if not waiting:
                            assert staging.done()
                            with pytest.raises(DBAPIError):
                                await staging
                        await reverter.commit()
                        if waiting:
                            with pytest.raises(DBAPIError):
                                await asyncio.wait_for(staging, timeout=3)
                    finally:
                        if not staging.done():
                            staging.cancel()
                            await asyncio.gather(staging, return_exceptions=True)
            assert await original_rows(f) == before
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is True
            exists = (
                await f.sql(
                    "SELECT to_regclass('catruler_admin_prep.admin02_admission_v1') IS NOT NULL"
                )
            ).scalar_one()
            assert exists is stage_first
            if stage_first:
                assert (
                    await f.sql(
                        "SELECT attestation_sha FROM catruler_admin_prep.admin02_admission_v1"
                    )
                ).scalar_one() == p["attestation"]

    asyncio.run(scenario(cluster, check))


def test_revert_rejects_stale_repeatable_read_transaction(cluster):  # noqa: F811
    async def check(f):
        async with historical(f) as (_, _, _, p):
            before = await original_rows(f)
            async with f.engine.begin() as stale:
                await stale.execute(
                    text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                )
                assert (
                    await stale.execute(
                        text(
                            "SELECT count(*) FROM catruler_admin_prep.admin02_admission_v1"
                        )
                    )
                ).scalar_one() == 0
                assert await act(f.engine, p, retire._STAGE)
                # Same old snapshot still cannot see the committed evidence.
                assert (
                    await stale.execute(
                        text(
                            "SELECT count(*) FROM catruler_admin_prep.admin02_admission_v1"
                        )
                    )
                ).scalar_one() == 0
                # Deliberately invoke the actual revert in the incompatible
                # already-snapshotted transaction. It must fail before DDL.
                with pytest.raises(Exception) as rejected:
                    await _revert_native(stale, include_isolation=True)
                assert getattr(rejected.value, "sqlstate", None) == "25001"
            assert await original_rows(f) == before
            assert (
                await f.sql(
                    "SELECT attestation_sha FROM catruler_admin_prep.admin02_admission_v1"
                )
            ).scalar_one() == p["attestation"]
            assert (
                await f.sql("SELECT enabled FROM publication_f6.runtime_arm")
            ).scalar_one() is True

    asyncio.run(scenario(cluster, check))
