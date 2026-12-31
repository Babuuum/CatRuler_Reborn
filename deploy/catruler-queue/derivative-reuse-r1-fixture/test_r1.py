"""Actual isolated R1 seal/claim/proof fixture; all inputs fabricated."""

# ruff: noqa: E402  # isolated process resolves exact checkout before imports

import asyncio
import importlib.util
import json
import re
import sys
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import UUID

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from PIL import Image, PngImagePlugin
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.derivative_admission import (
    CurrentOwnerApprovalV2,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    materialize_derivative_v2,
)
from app.publication_queue.derivative_reuse_r1 import (
    _catalog,
    claim_reuse_r1,
    reconcile_reuse_claim_r1,
    seal_reuse_scope_r1,
    verify_reuse_claim_r1,
)
from app.publication_queue.domain import Evidence
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import Runtime
from app.publication_queue.vk_queue import VKQueue

# Exact prior fixture only: reuse its owned-socket fence/history recording helpers.
common_path = D.parent / "derivative-common-fixture/test_common.py"
spec = importlib.util.spec_from_file_location("d2_synthetic_fixture", common_path)
common = importlib.util.module_from_spec(spec)
spec.loader.exec_module(common)
OLD_NAMES = common.NAMES
NAMES = OLD_NAMES + ("cap", "fault", "bad-pixels", "bad-decode", "stale")
common.NAMES = NAMES
ACCOUNT = common.ACCOUNT
uid = common.uid
engine = common.engine
scalar = common.scalar
exec_sql = common.exec_sql
rejected = common.rejected
authority = common.authority
original = common.original
make_request = common.make_request
wait_until = common.wait_until


def png(color, ordinal):
    stream = BytesIO()
    metadata = PngImagePlugin.PngInfo()
    metadata.add_text("synthetic-ordinal", str(ordinal))
    with Image.new("RGB", (8, 8), color=color) as image:
        image.save(stream, format="PNG", pnginfo=metadata)
    return stream.getvalue()


def seed_sql(due):
    sql = common.seed_sql(due)
    old_array = "ARRAY[" + ",".join("'" + n + "'" for n in OLD_NAMES) + "]"
    new_array = "ARRAY[" + ",".join("'" + n + "'" for n in NAMES) + "]"
    assert sql.count(old_array) == 2
    sql = sql.replace(old_array, new_array).replace(
        "FOR n IN 1..5 LOOP", f"FOR n IN 1..{len(NAMES)} LOOP"
    )
    c1 = (
        "CASE n "
        + " ".join(
            f"WHEN {n} THEN '{uid(100+n)}'::uuid" for n in range(1, len(NAMES) + 1)
        )
        + " END"
    )
    c2 = (
        "CASE n "
        + " ".join(
            f"WHEN {n} THEN '{original(due,n).plan_hash()}'"
            for n in range(1, len(NAMES) + 1)
        )
        + " END"
    )
    sql, count = re.subn(
        r"source_occ=CASE n .*? END; plan=CASE n .*? END;",
        f"source_occ={c1}; plan={c2};",
        sql,
        count=1,
    )
    assert count == 1
    colors = ((25, 0, 0), (0, 35, 0), (0, 0, 45), (55, 55, 0))
    good = [png(color, n) for n, color in enumerate(colors, 1)]
    dup = [png(colors[0], n) for n in range(1, 5)]

    def frames(values):
        return (
            "ARRAY[" + ",".join("decode('" + b.hex() + "','hex')" for b in values) + "]"
        )

    source_text = "bodies=ARRAY[convert_to('synthetic frame 1','UTF8'),convert_to('synthetic frame 2','UTF8'),convert_to('synthetic frame 3','UTF8'),convert_to('synthetic frame 4','UTF8')];"
    assert sql.count(source_text) == 1
    sql = sql.replace(
        source_text,
        "bodies=CASE WHEN target_name IN ('exact','cap','fault','stale','remap') THEN "
        + frames(good)
        + " WHEN target_name='bad-pixels' THEN "
        + frames(dup)
        + " ELSE "
        + source_text.removeprefix("bodies=").removesuffix(";")
        + " END;",
    )
    start = sql.index("SELECT a.target,a.due,gen_random_uuid() invocation")
    end = sql.index("RESET SESSION AUTHORIZATION;", start) + len(
        "RESET SESSION AUTHORIZATION;"
    )
    block = sql[start:end]
    extra = "\n\n".join(
        block.replace("a.target='exact'", "a.target='" + name + "'")
        for name in NAMES[len(OLD_NAMES) :]
    )
    sql = sql.replace(
        "REVOKE EXECUTE ON FUNCTION publication_f6.reserve_vk_identity_read_v1",
        extra
        + "\n\nREVOKE EXECUTE ON FUNCTION publication_f6.reserve_vk_identity_read_v1",
        1,
    )
    sql = sql.replace(
        "vk_identity_confirmed)<>4", f"vk_identity_confirmed)<>{len(NAMES)-1}"
    )
    return sql


async def make_short_request(e, orig, due, *, n=99, seconds=5):
    # A true short original owner approval, committed in the phase-one draft;
    # after actual expiry it cannot be re-dated for the existing D2 admission.
    now = (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
    source_inv = UUID(
        str(
            await scalar(
                e,
                "SELECT invocation FROM publication_f6.derivative_source_metadata_v1 WHERE target=:target",
                {"target": orig.target},
            )
        )
    )
    base = replace(
        orig, occurrence=uid(500 + n), due=due, deadline=due + timedelta(minutes=1)
    )
    proof = CurrentOwnerApprovalV2(
        uid(300 + n),
        uid(400 + n),
        "reuse",
        orig.plan_hash(),
        orig.occurrence,
        source_inv,
        orig.owner,
        orig.channel,
        orig.target,
        orig.group,
        ACCOUNT,
        orig.photo_account,
        base.occurrence,
        due,
        now,
        now + timedelta(seconds=seconds),
        base,
    )
    sql = """WITH p AS (
       SELECT CAST(:request AS uuid) request_id,1::smallint request_version,'reuse'::text mode,
          s.target source_target,s.due source_due,s.occurrence source_occurrence,s.known_post source_post,s.invocation source_invocation,
          s.plan_hash source_plan_hash,s.policy_version source_policy_version,s.source_sha,s.source_tree,s.installed_oci,s.group_id source_group,s.content_status source_content_status,
          s.material_sha source_material_sha,NULL::text source_recipe_sha,s.target destination_target,CAST(:due AS timestamptz) destination_due,
          CAST(:occurrence AS uuid) destination_occurrence,CAST(:idempotency AS uuid) idempotency_key,CAST(:approval AS text) approval_digest
       FROM publication_f6.derivative_source_metadata_v1 s WHERE s.target=:target)
       INSERT INTO publication_f6.derivative_request_v1(request_id,request_version,mode,source_target,source_due,source_occurrence,source_post,source_invocation,source_plan_hash,source_policy_version,source_sha,source_tree,installed_oci,source_group,source_content_status,source_material_sha,source_recipe_sha,destination_target,destination_due,destination_occurrence,idempotency_key,approval_digest,request_digest)
       SELECT p.*,encode(sha256(convert_to(jsonb_build_array('derivative-request-v1',request_id,request_version,mode,source_target,extract(epoch FROM source_due),source_occurrence,source_post,source_invocation,source_plan_hash,source_policy_version,source_sha,source_tree,installed_oci,source_group,source_content_status,source_material_sha,source_recipe_sha,destination_target,extract(epoch FROM destination_due),destination_occurrence,idempotency_key,approval_digest)::text,'UTF8')),'hex') FROM p"""
    await exec_sql(
        e,
        sql,
        dict(
            request=proof.request_id,
            due=due,
            occurrence=base.occurrence,
            idempotency=uid(700 + n),
            approval=proof.commitment(),
            target=orig.target,
        ),
    )
    rd = await scalar(
        e,
        "SELECT request_digest FROM publication_f6.derivative_request_v1 WHERE request_id=:request",
        {"request": proof.request_id},
    )
    destination = replace(
        base,
        derivative_version=2,
        derivative_mode="reuse",
        derivative_request_id=proof.request_id,
        derivative_request_digest=rd,
        derivative_approval_id=proof.approval_id,
    )
    return DerivativeJobPlanV2(destination), TrustedDerivativeScopeV2(
        orig, destination, proof
    )


async def old_history(e, due):
    return await scalar(
        e,
        """SELECT encode(sha256(convert_to(jsonb_agg(x ORDER BY x::text)::text,'UTF8')),'hex') FROM (
      SELECT to_jsonb(a) x FROM publication_f6.appointment a WHERE due<=:due AND target NOT LIKE 'unrelated-%'
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.runtime_arm a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.event a WHERE due<=:due AND target NOT LIKE 'unrelated-%'
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.expiry_scope a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_identity_policy a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.generation_item a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.caption_attempt a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_run a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_item a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_intent a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_identity_observation a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_identity_read_lifecycle a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.retired_control a WHERE due<=:due) u""",
        {"due": due},
    )


async def catalog_counter(e):
    sql = (D.parent / "derivative-fixture/catalog.sql").read_text()
    final = """SELECT encode(sha256(convert_to(jsonb_agg(item ORDER BY item::text COLLATE "C")::text,'UTF8')),'hex') FROM objects;"""
    assert sql.count(final) == 1
    sql = sql.replace(
        final, 'SELECT item::text FROM objects ORDER BY item::text COLLATE "C";'
    )
    async with e.begin() as c:
        await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
        await c.execute(text("SET LOCAL timezone='UTC'"))
        return Counter((await c.execute(text(sql))).scalars().all())


async def quota(e):
    return await scalar(
        e,
        "SELECT used FROM publication_f6.prep_budget WHERE account=:account AND utc_day=(clock_timestamp() AT TIME ZONE 'UTC')::date",
        {"account": ACCOUNT},
    )


async def state(e, s):
    return await scalar(
        e,
        "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
        {"target": s.target, "due": s.due},
    )


async def count(e, table, s):
    assert table in (
        "event",
        "generation_item",
        "caption_attempt",
        "generation_diagnostic",
        "vk_run",
        "vk_intent",
        "vk_item",
        "expiry_audit",
        "reuse_claim_witness_v2",
    )
    return await scalar(
        e,
        f"SELECT count(*) FROM publication_f6.{table} WHERE (target,due)=(:target,:due)",
        {"target": s.target, "due": s.due},
    )


async def expect_sqlstate(call, code):
    try:
        await call
    except DBAPIError as err:
        assert getattr(err.orig, "sqlstate", None) == code
    else:
        raise AssertionError("expected exact SQLSTATE " + code)


CLAIM = "SELECT * FROM publication_f6.claim_reuse_r1_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
PROOF = "SELECT * FROM publication_f6.proof_reuse_r1_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest)"


async def no_runtime(e, plan):
    s = plan.destination
    poison = AsyncMock(side_effect=AssertionError("unexpected provider role/transport"))
    runtime = Runtime(s, e, poison, poison, transport_factory=poison)
    assert await runtime.preflight() == "not_admitted"
    assert await runtime.preparation_preflight() == "not_admitted"
    assert await runtime.prepare_claim() == ("prep_unresolved", None)
    assert await runtime.publish_once() == "not_admitted"

    async def evidence():
        return Evidence(
            s.target, s.epoch, ACCOUNT, "cf_flux_klein", s.deadline, True, True, s.group
        )

    vk = VKQueue(e, evidence, admin_send=poison, identity_policy=s.identity_policy())
    vk._lock = poison
    assert await vk.claim(s.due) is None and poison.call_count == 0


async def exercise(socket, due):
    e = engine(socket)
    w1 = w2 = None
    granted = False
    acl_before = None
    try:
        await wait_until(e, due + timedelta(seconds=31), 45)
        old = await old_history(e, due)
        future = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
            UTC
        ) + timedelta(minutes=11)
        plans = {}
        scopes = {}
        for n in (1, 2, 6, 7, 8, 9):
            mode = "regenerate" if n == 2 else "reuse"
            if n == 1:
                plan, proof = await make_short_request(
                    e, original(due, n), future, n=91, seconds=15
                )
            else:
                plan, proof = await make_request(e, original(due, n), mode, n, future)
            assert (
                await materialize_derivative_v2(e, plan, authority(proof))
                == "materialized_dormant"
            )
            plans[original(due, n).target] = (plan, proof)
            if n in (1, 6, 7):
                # Full typed authority, not a caller hash or bool; changed
                # deadline/actor/host/approval are rejected without scope.
                await rejected(seal_reuse_scope_r1(e, plan, authority(True)))
                await rejected(
                    seal_reuse_scope_r1(
                        e,
                        plan,
                        authority(
                            replace(
                                proof,
                                destination=replace(
                                    plan.destination,
                                    deadline=plan.destination.deadline
                                    + timedelta(seconds=1),
                                ),
                            )
                        ),
                    )
                )
                await rejected(
                    seal_reuse_scope_r1(
                        e,
                        plan,
                        authority(
                            replace(
                                proof,
                                approval=replace(proof.approval, channel=uid(999)),
                            )
                        ),
                    )
                )
                scope = await seal_reuse_scope_r1(e, plan, authority(proof))
                assert await seal_reuse_scope_r1(e, plan, authority(proof)) == scope
                scopes[original(due, n).target] = scope
            else:
                await rejected(seal_reuse_scope_r1(e, plan, authority(proof)))
        await rejected(
            make_request(
                e, original(due, 2), "reuse", 80, future + timedelta(minutes=2)
            )
        )
        await rejected(
            make_request(
                e, original(due, 3), "reuse", 81, future + timedelta(minutes=2)
            )
        )
        stale, stale_proof = await make_short_request(e, original(due, 10), future)
        assert (
            await materialize_derivative_v2(e, stale, authority(stale_proof))
            == "materialized_dormant"
        )
        await wait_until(
            e, stale_proof.approval.expires_at + timedelta(milliseconds=100), 10
        )
        await rejected(seal_reuse_scope_r1(e, stale, authority(stale_proof)))
        assert (
            await scalar(
                e, "SELECT count(*) FROM publication_f6.reuse_execution_scope_v2"
            )
            == 3
        )
        assert (
            await scalar(
                e, "SELECT count(*) FROM publication_f6.reuse_claim_witness_v2"
            )
            == 0
        )
        assert await quota(e) == 2 and await old_history(e, due) == old
        for plan, _ in plans.values():
            await no_runtime(e, plan)
        print("P02_ACTUAL_STRICT_MATERIAL_AND_OWNER_SCOPE_OK", flush=True)
        s = scopes["exact"]
        await rejected(
            exec_sql(
                e,
                "UPDATE publication_f6.reuse_execution_scope_v2 SET scope_digest=repeat('0',64) WHERE target=:target",
                {"target": s.target},
            )
        )
        await rejected(
            exec_sql(
                e,
                "DELETE FROM publication_f6.reuse_execution_scope_v2 WHERE target=:target",
                {"target": s.target},
            )
        )
        # Exact fixture-only namespace usage for actual independent worker
        # sessions. The runner compares sole ACL delta before/after this grant.
        acl_before = await catalog_counter(e)
        await exec_sql(
            e, "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker"
        )
        granted = True
        acl_after = await catalog_counter(e)
        minus = list((acl_before - acl_after).elements())
        plus = list((acl_after - acl_before).elements())
        assert len(minus) == len(plus) == 1
        before_acl, after_acl = json.loads(minus[0]), json.loads(plus[0])
        assert (
            before_acl[:3]
            == after_acl[:3]
            == ["schema", "publication_f6", "cancellation_fixture_owner"]
        )
        assert (
            after_acl[3]
            == before_acl[3][:-1]
            + ",catruler_queue_worker=U/cancellation_fixture_owner}"
        )
        print(
            json.dumps(
                {
                    "P03_FIXTURE_NAMESPACE_ONLY": True,
                    "removed": before_acl,
                    "added": after_acl,
                }
            ),
            flush=True,
        )

        w1 = engine(socket, "catruler_queue_worker")
        w2 = engine(socket, "catruler_queue_worker")
        async with w1.connect() as c:
            assert (
                await c.execute(text("SELECT current_user,session_user"))
            ).one() == ("catruler_queue_worker", "catruler_queue_worker")
            assert (
                await c.execute(
                    text(
                        "SELECT has_table_privilege(current_user,'publication_f6.reuse_execution_scope_v2','SELECT,INSERT,UPDATE,DELETE,TRUNCATE') OR has_table_privilege(current_user,'publication_f6.reuse_claim_witness_v2','SELECT,INSERT,UPDATE,DELETE,TRUNCATE')"
                    )
                )
            ).scalar_one() is False
        for table in ("reuse_execution_scope_v2", "reuse_claim_witness_v2"):
            await expect_sqlstate(
                scalar(w1, "SELECT count(*) FROM publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(w1, "DELETE FROM publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(w1, "TRUNCATE publication_f6." + table), "42501"
            )

        assert await claim_reuse_r1(
            w1,
            s,
            (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
            + timedelta(minutes=2),
        ) == (
            "reuse_hold",
            None,
        )  # before prep
        assert await claim_reuse_r1(
            e,
            s,
            (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
            + timedelta(minutes=2),
        ) == (
            "reuse_hold",
            None,
        )  # wrong owner role
        assert await reconcile_reuse_claim_r1(w1, s) == ("reuse_hold", None)
        print("P04_PRIVATE_WORKER_RIGHTS_AND_EARLY_HOLD_OK", flush=True)
        # Exact old stock unaffected, separate quota policy. Its actual ordinary
        # claim and later mixed sweep must still work without derivative scope.
        stock_due = future
        stock_key = dict(
            target="r1-stock",
            due=stock_due,
            prepare=stock_due - timedelta(minutes=10),
            deadline=stock_due + timedelta(minutes=1),
        )
        stock_account = "e" * 32
        async with e.begin() as c:
            await c.execute(
                text("INSERT INTO publication_f6.free_policy VALUES(:account,3)"),
                {"account": stock_account},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('r1-stock',1,true,true,true,:account,'cf_flux_klein',990)"
                ),
                {"account": stock_account},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(:target,:due,:prepare,:deadline)"
                ),
                stock_key,
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                ),
                stock_key,
            )
        await wait_until(e, stock_key["prepare"] + timedelta(seconds=1), 120)
        assert (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC) > plans[
            "exact"
        ][1].approval.expires_at
        # The already sealed scope remains eligible; an unsealed expired
        # owner proof never authorizes fresh activation.
        actual_now = (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
        bound = actual_now + timedelta(minutes=2)
        assert await claim_reuse_r1(w1, s) == ("reuse_hold", None)
        assert await claim_reuse_r1(w1, s, "malformed") == ("reuse_hold", None)
        for expression in (
            "NULL::timestamptz",
            "'infinity'::timestamptz",
            "'-infinity'::timestamptz",
            "clock_timestamp()",
            "clock_timestamp()-interval '1 second'",
            "clock_timestamp()+interval '6 minutes'",
        ):
            async with w1.connect() as c:
                r = await c.execute(
                    text(CLAIM.replace(":current_until", expression)), s.params()
                )
                assert r.one_or_none() is None
        async with w1.connect() as c:
            await expect_sqlstate(
                c.execute(text(CLAIM.replace(",:current_until", "")), s.params()),
                "42883",
            )
        async with w1.connect() as c:
            await expect_sqlstate(
                c.execute(
                    text(
                        CLAIM.replace(
                            ":current_until", "'invalid-timestamp'::timestamptz"
                        )
                    ),
                    s.params(),
                ),
                "22007",
            )
        assert (
            await quota(e) == 2
            and await count(e, "reuse_claim_witness_v2", s) == 0
            and await count(e, "event", s) == 1
        )

        actual = await Queue(e).claim_prep(
            Evidence(
                "r1-stock",
                1,
                stock_account,
                "cf_flux_klein",
                stock_due,
                True,
                True,
                990,
            ),
            lease=timedelta(seconds=30),
        )
        assert actual is not None
        # Old generic paths (new and exact pinned original) cannot acquire R1
        # slot before narrow witness even inside actual preparation window.
        ev = Evidence(s.target, 1, ACCOUNT, "cf_flux_klein", future, True, True, 601)
        assert await Queue(e).claim_prep(ev, lease=timedelta(seconds=30)) is None
        await rejected(
            common.legacy_queue()(e).claim_prep(ev, lease=timedelta(seconds=30))
        )
        assert await quota(e) == 2 and await state(e, s) == "pending"
        # Claim rollback after debit: synthetic fault on witness insertion only.
        await exec_sql(
            e,
            "CREATE FUNCTION publication_f6.synthetic_r1_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic rollback'; END $$",
        )
        await exec_sql(
            e,
            "CREATE TRIGGER z_synthetic_r1_fault BEFORE INSERT ON publication_f6.reuse_claim_witness_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_r1_fault()",
        )
        try:
            async with w1.connect() as c:
                await expect_sqlstate(
                    c.execute(
                        text(CLAIM), scopes["fault"].params() | {"current_until": bound}
                    ),
                    "23514",
                )
            assert (
                await quota(e) == 2
                and await state(e, scopes["fault"]) == "pending"
                and await count(e, "reuse_claim_witness_v2", scopes["fault"]) == 0
                and await count(e, "event", scopes["fault"]) == 1
            )
        finally:
            await exec_sql(
                e,
                "DROP TRIGGER z_synthetic_r1_fault ON publication_f6.reuse_claim_witness_v2",
            )
            await exec_sql(e, "DROP FUNCTION publication_f6.synthetic_r1_fault()")
        # Actual post-debit boundary recheck: delay only the fixture quota
        # UPDATE until a previously valid short bound has elapsed. The routine
        # must raise, rolling back the debit and every prospective witness.
        await exec_sql(
            e,
            "CREATE FUNCTION publication_f6.synthetic_r1_clock_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$",
        )
        await exec_sql(
            e,
            "CREATE TRIGGER z_synthetic_r1_clock_fault BEFORE UPDATE ON publication_f6.prep_budget FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_r1_clock_fault()",
        )
        try:
            short = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
                UTC
            ) + timedelta(seconds=2)
            async with w1.connect() as c:
                tx = await c.begin()
                try:
                    try:
                        await c.execute(
                            text(CLAIM),
                            scopes["fault"].params() | {"current_until": short},
                        )
                    except DBAPIError as err:
                        assert getattr(
                            err.orig, "sqlstate", None
                        ) == "23514" and "reuse claim boundary moved" in str(err.orig)
                    else:
                        raise AssertionError("post-debit expiration did not rollback")
                finally:
                    await tx.rollback()
            assert (
                await quota(e) == 2
                and await count(e, "reuse_claim_witness_v2", scopes["fault"]) == 0
                and await count(e, "event", scopes["fault"]) == 1
            )
        finally:
            await exec_sql(
                e,
                "DROP TRIGGER z_synthetic_r1_clock_fault ON publication_f6.prep_budget",
            )
            await exec_sql(e, "DROP FUNCTION publication_f6.synthetic_r1_clock_fault()")
        print("P03_POST_DEBIT_REAL_BOUNDARY_ROLLBACK_OK", flush=True)
        # Actual target drift and exact scope-ticket mismatch deny no debit.
        await exec_sql(
            e,
            "UPDATE publication_f6.target SET armed=false WHERE name=:target",
            {"target": s.target},
        )
        try:
            assert await claim_reuse_r1(w1, s, bound) == ("reuse_hold", None)
        finally:
            await exec_sql(
                e,
                "UPDATE publication_f6.target SET armed=true WHERE name=:target",
                {"target": s.target},
            )
        assert await claim_reuse_r1(w1, replace(s, scope_digest="f" * 64), bound) == (
            "reuse_hold",
            None,
        )
        # Actual overlapping transactions from distinct worker backends.
        # Winner's uncommitted target lock prevents contender before debit.
        async with w1.connect() as c1, w2.connect() as c2:
            t1 = await c1.begin()
            try:
                utc_hour = (
                    await c1.execute(
                        text(
                            "SELECT extract(hour FROM clock_timestamp() AT TIME ZONE 'UTC')"
                        )
                    )
                ).scalar_one()
                await c1.execute(
                    text(
                        "SET LOCAL timezone='"
                        + ("Pacific/Kiritimati" if utc_hour >= 10 else "Etc/GMT+12")
                        + "'"
                    )
                )
                one = (
                    await c1.execute(
                        text(
                            "SELECT pg_backend_pid(),current_user,session_user,current_date,(clock_timestamp() AT TIME ZONE 'UTC')::date"
                        )
                    )
                ).one()
                assert (
                    one[1:3] == ("catruler_queue_worker", "catruler_queue_worker")
                    and one[3] != one[4]
                )
                short_bound = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
                    UTC
                ) + timedelta(seconds=60)
                winner = (
                    await c1.execute(
                        text(CLAIM), s.params() | {"current_until": short_bound}
                    )
                ).one()
                assert (
                    winner.result == "reuse-prep-claimed-r1"
                    and winner.quota_day == one[4]
                    and winner.quota_used == 3
                    and winner.lease_until == short_bound
                    and winner.deployment_until == short_bound
                )
                t2 = await c2.begin()
                try:
                    two = (
                        await c2.execute(
                            text("SELECT pg_backend_pid(),current_user,session_user")
                        )
                    ).one()
                    assert two[0] != one[0] and two[1:] == (
                        "catruler_queue_worker",
                        "catruler_queue_worker",
                    )
                    try:
                        await c2.execute(
                            text(CLAIM), s.params() | {"current_until": short_bound}
                        )
                    except DBAPIError as err:
                        assert getattr(
                            err.orig, "sqlstate", None
                        ) == "55P03" and "target" in str(err.orig)
                    else:
                        raise AssertionError("actual target NOWAIT contention absent")
                finally:
                    await t2.rollback()
                await t1.commit()
            finally:
                if t1.is_active:
                    await t1.rollback()
        # Simulate lost ACK by discard of actual returned owner; separate exact
        # read-only proof resolves existing witness, no mutation or retry.
        result, ticket = await reconcile_reuse_claim_r1(w1, s)
        assert (
            result == "reuse-prep-current-r1"
            and ticket is not None
            and ticket.quota_used == 3
            and ticket.lease_until == short_bound
            and ticket.deployment_until == short_bound
        )
        assert await verify_reuse_claim_r1(w1, ticket)
        assert not await verify_reuse_claim_r1(w1, replace(ticket, owner=uid(999)))
        assert not await verify_reuse_claim_r1(
            w1, replace(ticket, lease_until=ticket.lease_until - timedelta(seconds=1))
        )
        for key, value in {
            "deployment_until": ticket.deployment_until + timedelta(seconds=1),
            "claimed_at": ticket.claimed_at + timedelta(seconds=1),
            "quota_day": ticket.quota_day - timedelta(days=1),
            "quota_used": ticket.quota_used + 1,
        }.items():
            assert not await verify_reuse_claim_r1(w1, replace(ticket, **{key: value}))

        for key, value in {
            "scope_id": uid(999),
            "occurrence": uid(999),
            "request_id": uid(999),
            "approval_id": uid(999),
            "plan_hash": "f" * 64,
            "scope_digest": "f" * 64,
        }.items():
            assert await reconcile_reuse_claim_r1(w1, replace(s, **{key: value})) == (
                "reuse_hold",
                None,
            )
        assert await claim_reuse_r1(w1, s, bound) == ("reuse_hold", None)
        assert await claim_reuse_r1(w2, scopes["cap"], bound) == (
            "prep_budget_exhausted",
            None,
        )
        assert (
            await quota(e) == 3
            and await count(e, "reuse_claim_witness_v2", s) == 1
            and await count(e, "event", s) == 2
        )
        assert (
            await count(e, "reuse_claim_witness_v2", scopes["cap"]) == 0
            and await count(e, "event", scopes["cap"]) == 1
        )
        print(
            "P03_ACTUAL_TARGET_NOWAIT_SINGLE_DEBIT_ACK_PROOF_CAP_ROLLBACK_OK",
            flush=True,
        )
        # Product wrapper independently refuses catalog drift and exact
        # worker read-only proof refuses unexpected durable child evidence.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "ALTER FUNCTION publication_f6.proof_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text) RENAME TO synthetic_proof_drift"
                    )
                )
                await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
                await rejected(_catalog(c))
            finally:
                await tx.rollback()
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                    ),
                    {"target": s.target, "due": s.due},
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (await c.execute(text(PROOF), s.params())).one_or_none() is None
            finally:
                await tx.rollback()
        assert await verify_reuse_claim_r1(w1, ticket)
        for stmt in (
            "UPDATE publication_f6.appointment SET state='ready' WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET prepare_started=true WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET prep_attempts=2 WHERE (target,due)=(:target,:due)",
            "DELETE FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
            "DELETE FROM publication_f6.reuse_claim_witness_v2 WHERE (target,due)=(:target,:due)",
        ):
            await rejected(exec_sql(e, stmt, {"target": s.target, "due": s.due}))
        for plan, _ in plans.values():
            await no_runtime(e, plan)
        assert await old_history(e, due) == old
        print("P04_P05_ACTUAL_PROOF_DRIFT_AND_STOCK_NORMAL_OK", flush=True)
        # Real elapsed claim lease BEFORE deadline cannot close the marker.
        await wait_until(e, ticket.lease_until + timedelta(seconds=1), 160)
        assert await reconcile_reuse_claim_r1(w1, s) == ("reuse_hold", None)
        assert await claim_reuse_r1(
            w1,
            s,
            (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
            + timedelta(minutes=2),
        ) == ("reuse_hold", None)
        assert await quota(e) == 3
        await rejected(
            exec_sql(
                e,
                "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)",
                {"target": s.target, "due": s.due},
            )
        )
        assert await state(e, s) == "preparing"
        print("P05_REAL_LEASE_ELAPSED_BEFORE_DEADLINE_HOLD", flush=True)
        await wait_until(e, stock_key["deadline"] + timedelta(seconds=1), 690)
        # Mixed actual stock sweep must transition unrelated stock, but exact
        # claimed R1 expiry state-only update no-ops (no event or audit).
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='r1-stock'",
            )
            == "missed"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='r1-stock' AND kind='missed'",
            )
            == 1
        )
        assert await state(e, s) == "preparing" and await count(e, "event", s) == 2
        expiry = engine(socket, "catruler_queue_expiry")
        try:
            destination = plans["exact"][0].destination
            assert (
                await scalar(
                    expiry,
                    "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                    dict(
                        target=s.target,
                        due=s.due,
                        prepare=destination.prepare_at,
                        deadline=destination.deadline,
                        plan=s.plan_hash,
                        epoch=destination.epoch,
                        occurrence=s.occurrence,
                    ),
                )
                == "expiry_deferred"
            )
        finally:
            await expiry.dispose()
        # Expired raw drift does not qualify as exact claim no-op.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                    ),
                    {"target": s.target, "due": s.due},
                )
                await expect_sqlstate(
                    c.execute(
                        text(
                            "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)"
                        ),
                        {"target": s.target, "due": s.due},
                    ),
                    "23514",
                )
            finally:
                await tx.rollback()
        for scope in [plan.destination for plan, _ in plans.values()] + [
            stale.destination
        ]:
            for table in (
                "generation_item",
                "caption_attempt",
                "generation_diagnostic",
                "vk_run",
                "vk_item",
                "vk_intent",
                "expiry_audit",
            ):
                assert await count(e, table, scope) == 0
        assert await old_history(e, due) == old and await quota(e) == 3
        print(
            "P05_P06_REAL_ELAPSED_MIXED_SWEEP_EXPIRY_DEFERRED_ZERO_EFFECTS_OK",
            flush=True,
        )
    finally:
        if w1 is not None:
            await w1.dispose()
        if w2 is not None:
            await w2.dispose()
        try:
            if granted:
                await exec_sql(
                    e,
                    "REVOKE USAGE ON SCHEMA publication_f6 FROM catruler_queue_worker",
                )
                assert await catalog_counter(e) == acl_before
                print("P03_FIXTURE_NAMESPACE_EXACT_COUNTER_RESTORED", flush=True)
        finally:
            await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        with common.exact_socket_fence(sys.argv[2]):
            asyncio.run(exercise(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    else:
        raise SystemExit(2)
