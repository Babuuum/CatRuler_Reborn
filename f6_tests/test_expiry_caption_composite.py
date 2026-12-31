"""Cross-slice atomic caption closure through the real expiry SQL authority."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.expiry import _TRANSITION, ROLE, reconcile
from f6_tests.test_expiry_reconcile import provision
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401

SALT = "a" * 64
EXPIRY_OWNER = "catruler_expiry_owner"
CLOSURE_OWNER = "catruler_expiry_caption_owner"
OTHER = "catruler_composite_unrelated"
SIGNATURE = "publication_f6.close_expired_atomic_caption(text,timestamptz,uuid)"


async def cleanup(f):
    for role in (ROLE, EXPIRY_OWNER, CLOSURE_OWNER, OTHER):
        exists = (
            await f.sql(
                "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname=:role)", role=role
            )
        ).scalar_one()
        if exists:
            await f.sql(f"REASSIGN OWNED BY {role} TO vk_owner")
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")


async def seed_slot(
    f, spec, *, mark=True, live=False, wrong_owner=False, receipt=False, v2=False
):
    own = uuid4()
    p = dict(
        due=spec.due,
        prep=spec.prepare_at,
        end=spec.deadline,
        owner=own,
        rank_owner=uuid4() if wrong_owner else own,
        since=spec.due - timedelta(seconds=35),
        until=spec.deadline - timedelta(seconds=5),
        lease=spec.deadline + (timedelta(days=1) if live else -timedelta(seconds=2)),
        fingerprint=SALT,
    )
    await f.sql(
        """
        INSERT INTO publication_f6.appointment
            (target,due,prepare_at,deadline,state,owner,epoch,lease_until,prepare_started,prep_attempts,
             wall_group_id,post_id,accepted_at)
        VALUES ('one',:due,:prep,:end,'preparing',:owner,1,:lease,true,1,7,
                :post,:accepted)
    """,
        **p,
        post=41 if receipt else None,
        accepted=spec.due if receipt else None,
    )
    await f.sql(
        """
        INSERT INTO publication_f6.generation_item
            (target,due,ordinal,recipe_hash,account,prompt,route,model)
        VALUES ('one',:due,0,:fingerprint,'test','synthetic','cf_glm_flash','@cf/zai-org/glm-4.7-flash')
    """,
        **p,
    )
    await f.sql(
        """
        UPDATE publication_f6.generation_item SET status='reserved',reserved_at=:since,
            reserved_owner=:rank_owner,utc_day=CAST(:due AS timestamptz)::date WHERE due=:due
    """,
        **p,
    )
    col, val = ("", "") if v2 else (",atomic_rank0", ",:mark")
    await f.sql(
        f"""
        INSERT INTO publication_f6.caption_attempt
            (target,due,rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,
             reserved_at,valid_until,state{col})
        VALUES ('one',:due,0,:fingerprint,:fingerprint,'cf_glm_flash','cloudflare','test',
                '@cf/zai-org/glm-4.7-flash',:rank_owner,:since,:until,'reserved'{val})
    """,
        **p,
        mark=mark,
    )
    await f.sql(
        "INSERT INTO publication_f6.prep_budget VALUES ('test',CAST(:due AS timestamptz)::date,1)",
        **p,
    )
    await f.sql(
        """
        INSERT INTO publication_f6.event(target,due,at,kind)
        VALUES ('one',:due,:since,'scheduled'),('one',:due,:since,'prepare_started')
    """,
        **p,
    )
    return own


async def picture(f, spec):
    result = {}
    for table in (
        "appointment",
        "caption_attempt",
        "generation_item",
        "event",
        "expiry_audit",
        "expiry_scope",
        "runtime_arm",
        "vk_intent",
    ):
        result[table] = (
            (
                await f.sql(
                    f"SELECT to_jsonb(t)::text FROM publication_f6.{table} t WHERE due=:due ORDER BY 1",
                    due=spec.due,
                )
            )
            .scalars()
            .all()
        )
    result["quota"] = (
        (
            await f.sql(
                "SELECT to_jsonb(t)::text FROM publication_f6.prep_budget t ORDER BY 1"
            )
        )
        .scalars()
        .all()
    )
    return result


async def install_fault(f, table):
    body = (
        "RETURN NULL;"
        if table == "appointment"
        else "RAISE EXCEPTION USING ERRCODE='P0001',MESSAGE='fixture expiry fault';"
    )
    await f.sql(
        f"""
        CREATE FUNCTION publication_f6.fixture_expiry_fault() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
            {body}
        END;
        $$
    """
    )
    operation = "UPDATE" if table == "appointment" else "INSERT"
    await f.sql(
        f"""
        CREATE TRIGGER zz_fixture_expiry_fault BEFORE {operation} ON publication_f6.{table}
        FOR EACH ROW EXECUTE FUNCTION publication_f6.fixture_expiry_fault()
    """
    )


@pytest.mark.parametrize(
    "case",
    [
        "marked",
        "legacy",
        "live_lease",
        "wrong_plan",
        "wrong_epoch",
        "wrong_owner",
        "receipt",
        "cas_lost",
        "event_failed",
        "audit_failed",
        "race",
        "missing",
    ],
)
def test_composite_expiry_exact_transaction(cluster, case):  # noqa: F811
    async def check(f):
        try:
            spec, conf, factory = await provision(f)
            if case != "missing":
                await seed_slot(
                    f,
                    spec,
                    mark=case != "legacy",
                    live=case == "live_lease",
                    wrong_owner=case == "wrong_owner",
                    receipt=case == "receipt",
                )
            before = await picture(f, spec)
            assert not f.calls
            if case in ("cas_lost", "event_failed", "audit_failed"):
                table = {
                    "cas_lost": "appointment",
                    "event_failed": "event",
                    "audit_failed": "expiry_audit",
                }[case]
                await install_fault(f, table)
                assert await reconcile(spec, conf, engine_factory=factory) == (
                    "expiry_deferred" if case == "cas_lost" else "expiry_unresolved"
                )
                assert await picture(f, spec) == before
                await f.sql(
                    f"DROP TRIGGER zz_fixture_expiry_fault ON publication_f6.{table}"
                )
                await f.sql("DROP FUNCTION publication_f6.fixture_expiry_fault()")
            if case == "race":
                other = factory(conf)
                try:
                    async with (
                        other.begin() as writer,
                        f.observer.connect() as observer,
                    ):
                        pid = text("SELECT pg_backend_pid()")
                        assert (await writer.execute(pid)).scalar_one() != (
                            await observer.execute(pid)
                        ).scalar_one()
                        args = dict(
                            target=spec.target,
                            due=spec.due,
                            prepare=spec.prepare_at,
                            deadline=spec.deadline,
                            digest=spec.plan_hash(),
                            epoch=spec.epoch,
                            occurrence=spec.occurrence,
                        )
                        begin = asyncio.Event()

                        async def contender():
                            await begin.wait()
                            return await reconcile(spec, conf, engine_factory=factory)

                        rival = asyncio.create_task(contender())
                        try:
                            assert (
                                await writer.execute(_TRANSITION, args)
                            ).scalar_one() == "prep_unknown"
                            begin.set()
                            assert (
                                await asyncio.wait_for(rival, timeout=4)
                                == "expiry_deferred"
                            )
                            assert await picture(f, spec) == before
                        finally:
                            if not rival.done():
                                rival.cancel()
                                await asyncio.gather(rival, return_exceptions=True)
                finally:
                    await other.dispose()
            if case == "wrong_plan":
                request = replace(spec, occurrence=uuid4())
            elif case == "wrong_epoch":
                request = replace(spec, epoch=spec.epoch + 1)
            else:
                request = spec
            expected = {
                "live_lease": "expiry_deferred",
                "wrong_owner": "expiry_deferred",
                "wrong_plan": "expiry_not_admitted",
                "wrong_epoch": "expiry_not_admitted",
                "receipt": "expiry_untouched",
                "missing": "missed_no_appointment",
            }.get(case, "prep_unknown")
            assert await reconcile(request, conf, engine_factory=factory) == expected
            assert await reconcile(request, conf, engine_factory=factory) == expected
            after = await picture(f, spec)
            if expected not in ("prep_unknown", "missed_no_appointment"):
                assert after == before
            elif expected == "missed_no_appointment":
                assert not after["appointment"] and len(after["expiry_audit"]) == 1
                assert not after["event"] and not after["caption_attempt"]
            else:
                assert (
                    len(after["expiry_audit"]) == 1
                    and len(after["event"]) == len(before["event"]) + 1
                )
                state = (
                    await f.sql(
                        "SELECT state FROM publication_f6.appointment WHERE due=:due",
                        due=spec.due,
                    )
                ).scalar_one()
                assert state == "prep_unknown"
                actual = (
                    await f.sql(
                        "SELECT state,reason,handler_entered,http_status FROM publication_f6.caption_attempt WHERE due=:due",
                        due=spec.due,
                    )
                ).one()
                assert tuple(actual) == (
                    ("reserved", None, None, None)
                    if case == "legacy"
                    else ("unknown", "atomic_rank0_expired_unknown", None, None)
                )
                if case == "legacy":
                    assert after["caption_attempt"] == before["caption_attempt"]
                for key in (
                    "generation_item",
                    "quota",
                    "runtime_arm",
                    "expiry_scope",
                    "vk_intent",
                ):
                    assert after[key] == before[key]
            assert not f.calls
        finally:
            await cleanup(f)

    asyncio.run(scenario(cluster, check))


async def catalog(f):
    functions = (
        await f.sql(
            """
        SELECT p.oid::regprocedure::text,p.prosecdef,p.proconfig,pg_get_userbyid(p.proowner),
          pg_get_function_identity_arguments(p.oid),p.proacl::text
          FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
         WHERE n.nspname='publication_f6' AND
               (p.proname LIKE 'expiry_%' OR p.proname='close_expired_atomic_caption')
         ORDER BY p.proname
    """
        )
    ).all()
    checks = (
        await f.sql(
            """
        SELECT c.relname,p.conname,pg_get_constraintdef(p.oid)
          FROM pg_constraint p JOIN pg_class c ON c.oid=p.conrelid
          JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='publication_f6'
          AND c.relname IN ('caption_attempt','expiry_scope','expiry_audit') ORDER BY c.relname,p.conname
    """
        )
    ).all()
    attrs = (
        await f.sql(
            """
        SELECT c.relname,a.attname,a.attnotnull,pg_get_expr(d.adbin,d.adrelid),a.attacl::text
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_attribute a ON c.oid=a.attrelid LEFT JOIN pg_attrdef d
          ON (d.adrelid,d.adnum)=(a.attrelid,a.attnum)
        WHERE n.nspname='publication_f6' AND c.relname IN
          ('caption_attempt','expiry_scope','expiry_audit','appointment','vk_intent','generation_item')
          AND a.attnum>0 AND NOT a.attisdropped ORDER BY c.relname,a.attname
    """
        )
    ).all()
    return list(functions), list(checks), list(attrs)


async def assert_acl(f, spec):
    await f.sql(f"CREATE ROLE {OTHER} NOLOGIN NOINHERIT")
    result = (
        await f.sql(
            """
        SELECT r.rolname,r.rolcanlogin,r.rolinherit,
               EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid),
               has_function_privilege(r.oid,:sig,'EXECUTE')
        FROM pg_roles r WHERE r.rolname=ANY(CAST(:roles AS text[])) ORDER BY r.rolname
    """,
            sig=SIGNATURE,
            roles=[ROLE, EXPIRY_OWNER, CLOSURE_OWNER, OTHER],
        )
    ).all()
    assert dict((k, tuple(v)) for k, *v in result) == {
        ROLE: (True, False, False, False),
        EXPIRY_OWNER: (False, False, False, True),
        CLOSURE_OWNER: (False, False, False, True),
        OTHER: (False, False, False, False),
    }
    # The helper's defining owner has only specifically granted column ACLs,
    # and direct invocation is not available to the login or unrelated role.
    privilege = (
        await f.sql(
            """
        SELECT has_table_privilege(:owner,'publication_f6.caption_attempt','SELECT,UPDATE,INSERT'),
            has_column_privilege(:owner,'publication_f6.caption_attempt','rank','SELECT'),
            has_column_privilege(:owner,'publication_f6.caption_attempt','state','UPDATE'),
            has_column_privilege(:owner,'publication_f6.caption_attempt','owner','UPDATE'),
            has_any_column_privilege(:owner,'publication_f6.runtime_arm','SELECT,UPDATE'),
            EXISTS(SELECT 1 FROM pg_proc p,
                   LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
                   WHERE p.oid=CAST(:sig AS regprocedure) AND a.grantee=0)
    """,
            owner=CLOSURE_OWNER,
            sig=SIGNATURE,
        )
    ).one()
    assert tuple(privilege) == (False, True, True, False, False, False)
    for role, allowed in ((ROLE, False), (OTHER, False), (EXPIRY_OWNER, True)):
        async with f.observer.begin() as conn:
            await conn.execute(text(f"SET LOCAL ROLE {role}"))
            call = text(
                "SELECT publication_f6.close_expired_atomic_caption('one',:due,:owner)"
            )
            args = {"due": spec.due, "owner": uuid4()}
            if allowed:
                assert (await conn.execute(call, args)).scalar_one() is False
            else:
                with pytest.raises(DBAPIError):
                    async with conn.begin_nested():
                        await conn.execute(call, args)


def test_composite_fresh_and_v2_migration_catalog_and_history(cluster):  # noqa: F811
    async def check(f):
        import hashlib

        script = Path("app/publication_queue/schema.sql").read_text()
        # This historical migration chain ends at V5, before identity/retention.
        # Compare its entire catalog to a version-matched fresh V5 schema, not
        # the latest schema. Latest identity/retention parity is tested separately.
        seam = "-- BEGIN VK IDENTITY V1"
        assert script.count(seam) == 1
        fresh_v5 = script.split(seam, 1)[0].encode("utf-8")
        assert len(fresh_v5) == 57597
        assert (
            hashlib.sha256(fresh_v5).hexdigest()
            == "4d4eb10801f75395decddd84a85b218931add36f78cd30f01791b266e1283bd0"
        )
        try:
            async with f.engine.begin() as conn:
                await conn.execute(text("DROP SCHEMA publication_f6 CASCADE"))
                raw = (await conn.get_raw_connection()).driver_connection
                await raw.execute(fresh_v5.decode("utf-8"))
            await f.engine.dispose()
            await f.observer.dispose()
            await f.seed()
            fresh, _, _ = await provision(f)
            await assert_acl(f, fresh)
            gold = await catalog(f)
            await cleanup(f)
            async with f.engine.begin() as conn:
                await conn.execute(text("DROP SCHEMA publication_f6 CASCADE"))
                raw = (await conn.get_raw_connection()).driver_connection
                await raw.execute(script.split("-- END CAPTION FALLBACK SCHEMA")[0])
                await raw.execute(
                    Path("deploy/catruler-queue/caption-projection-v2.sql").read_text()
                )
            await f.seed()
            old = replace(
                fresh,
                due=fresh.due - timedelta(days=1, hours=1),
                deadline=fresh.deadline - timedelta(days=1, hours=1),
            )
            await seed_slot(f, old, v2=True)
            historical = (
                await f.sql(
                    "SELECT to_jsonb(c) FROM publication_f6.caption_attempt c WHERE c.due=:due",
                    due=old.due,
                )
            ).scalar_one()
            for migration in (
                "caption-body-v3.sql",
                "caption-admission-diagnostics.sql",
                "queue-expiry-reconcile.sql",
                "vk-intent-diagnostics-v1.sql",
                "vk-temp-diagnostics-v4.sql",
                "vk-temp-diagnostics-v5.sql",
            ):
                async with f.engine.connect() as conn:
                    raw = (await conn.get_raw_connection()).driver_connection
                    await raw.execute(
                        Path("deploy/catruler-queue", migration).read_text()
                    )
            migrated, conf, factory = await provision(f)
            await assert_acl(f, migrated)
            assert await catalog(f) == gold
            historical_after = (
                await f.sql(
                    "SELECT to_jsonb(c) FROM publication_f6.caption_attempt c WHERE c.due=:due",
                    due=old.due,
                )
            ).scalar_one()
            assert historical_after == historical | {"atomic_rank0": False}
            await seed_slot(f, migrated)
            assert (
                await reconcile(migrated, conf, engine_factory=factory)
                == "prep_unknown"
            )
            assert (
                await f.sql(
                    "SELECT to_jsonb(c) FROM publication_f6.caption_attempt c WHERE c.due=:due",
                    due=old.due,
                )
            ).scalar_one() == historical_after
        finally:
            await cleanup(f)

    asyncio.run(scenario(cluster, check))
