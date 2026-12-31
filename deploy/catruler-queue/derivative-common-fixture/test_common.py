"""Private synthetic DB fixture only; no host configuration or real services."""

# ruff: noqa: E402  # isolated -I process deliberately selects exact checkout before imports

import asyncio
import hashlib
import os
import socket as socket_module
import stat
import subprocess
import sys
import types
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import UUID

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.derivative_admission import (
    CurrentOwnerApprovalV2,
    DerivativeAdmissionError,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    materialize_derivative_v2,
    reconcile_derivative_v2,
)
from app.publication_queue.derivative_guard import DerivativeHoldError, derivative_key
from app.publication_queue.domain import Evidence
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import (
    DERIVATIVE_FIELDS,
    Runtime,
    RuntimeDeniedError,
    RuntimeSpec,
)
from app.publication_queue.vk_queue import VKQueue
from tools.catruler_queue_install import Plan
from tools.catruler_queue_run import parse_spec

ACCOUNT = "d" * 32
NAMES = ("exact", "remap", "missing", "accepted", "quarantine-source")


def uid(n):
    return UUID(f"00000000-0000-4000-8000-{n:012d}")


def original(due, n):
    return RuntimeSpec(
        source="b" * 40,
        image="sha256:" + "d" * 64,
        host="synthetic-host",
        schema="publication_f6",
        database="cancellation_fixture",
        db_role="catruler_queue_worker",
        restore_floor=1,
        target=NAMES[n - 1],
        owner=uid(11),
        channel=uid(12),
        group=600 + n,
        photo_account="12345",
        generation_account=ACCOUNT,
        occurrence=uid(100 + n),
        due=due,
        deadline=due + timedelta(seconds=30),
        epoch=1,
        photo_source="synthetic-photo",
        wall_source="synthetic-wall",
        reader_source="synthetic-reader",
        entry_source="app.publication_queue.deployment_resolver:resolve_runtime",
        enabled=True,
        identity_policy_version=1,
        identity_source_tree="c" * 40,
    )


def wire(spec):
    return {
        k: str(v) if type(v) in (UUID, datetime) else v
        for k, v in spec.protected_fields().items()
    }


def golden():
    base = replace(
        original(datetime.fromisoformat("2027-01-02T12:00:00+00:00"), 1),
        source="a" * 40,
        image="sha256:" + "b" * 64,
        occurrence=uid(13),
        deadline=datetime.fromisoformat("2027-01-02T12:02:00+00:00"),
        identity_policy_version=None,
        identity_source_tree=None,
    )
    assert (
        base.plan_hash()
        == "7edce763d0795206c2abda6100e218aad81df7cc9496a07dd58a2f9fd0c37f60"
    )
    assert not DERIVATIVE_FIELDS.intersection(base.protected_fields())
    raw = wire(base)
    assert parse_spec(raw) == base
    assert parse_spec(raw | {k: None for k in DERIVATIVE_FIELDS}) == base
    assert (
        parse_spec({k: v for k, v in raw.items() if not k.startswith("identity_")})
        == base
    )
    Plan(base, ()).validate()
    with_identity = replace(
        base, identity_policy_version=1, identity_source_tree="c" * 40
    )
    assert (
        with_identity.plan_hash()
        == "3e7c1e0a12c6bf2b5ef0ac2c824c9bcf53ea4fa139699b0042190f0657f25b72"
    )
    Plan(with_identity, ()).validate()
    derivative = replace(
        with_identity,
        derivative_version=2,
        derivative_mode="reuse",
        derivative_request_id=uid(91),
        derivative_request_digest="e" * 64,
        derivative_approval_id=uid(92),
    )
    assert (
        parse_spec(wire(derivative)) == derivative
        and derivative.plan_hash() != with_identity.plan_hash()
    )
    for bad in (
        wire(derivative) | {"derivative_version": 3},
        raw | {"derivative_mode": "reuse"},
        wire(derivative) | {"derivative_approval_id": None},
        raw | {"extra": "x"},
    ):
        try:
            parse_spec(bad)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid wire admitted")
    try:
        Plan(derivative, ()).validate()
    except Exception:
        pass
    else:
        raise AssertionError("derivative entered v1 installer")
    print("C01_GOLDEN_STOCK_OK", flush=True)


def seed_sql(due):
    # Synthetic historical fixture only. Start from the already-tested phase-one
    # fixture. Protected source plan hashes and complete final slots are real
    # typed spec values, independently reproducible from this fixture's inputs.
    sql = (D.parent / "derivative-fixture/seed.sql").read_text()
    sql = sql.replace("'synthetic-account'", f"'{ACCOUNT}'")
    sql = sql.replace("FOR n IN 1..4 LOOP", "FOR n IN 1..5 LOOP")
    sql = sql.replace(
        "'exact','remap','missing','accepted'",
        "'exact','remap','missing','accepted','quarantine-source'",
    )
    record_start = sql.index("SELECT a.target,a.due,gen_random_uuid() invocation")
    record_end = sql.index("RESET SESSION AUTHORIZATION;", record_start) + len(
        "RESET SESSION AUTHORIZATION;"
    )
    extra_record = sql[record_start:record_end].replace(
        "a.target='exact'", "a.target='quarantine-source'"
    )
    sql = sql.replace(
        "REVOKE EXECUTE ON FUNCTION publication_f6.reserve_vk_identity_read_v1",
        extra_record
        + "\n\nREVOKE EXECUTE ON FUNCTION publication_f6.reserve_vk_identity_read_v1",
        1,
    )
    sql = sql.replace("vk_identity_confirmed)<>3", "vk_identity_confirmed)<>4")
    sql = sql.replace(
        "t timestamptz:=clock_timestamp()+interval '5 seconds'",
        f"t timestamptz:='{due.isoformat()}'",
    )
    sql = sql.replace("occurrence uuid;", "source_occ uuid; plan text;", 1)
    cases = (
        "CASE n "
        + " ".join(
            f"WHEN {n} THEN '{original(due,n).plan_hash()}'" for n in range(1, 6)
        )
        + " END"
    )
    occurrences = (
        "CASE n "
        + " ".join(f"WHEN {n} THEN '{uid(100+n)}'::uuid" for n in range(1, 6))
        + " END"
    )
    sql = sql.replace(
        "occurrence=gen_random_uuid();", f"source_occ={occurrences}; plan={cases};", 1
    )
    sql = sql.replace("repeat('a',64)", "plan", 3)
    sql = sql.replace("plan,1,occurrence);", "plan,1,source_occ);", 1)
    sql = sql.replace("plan,occurrence,1,repeat", "plan,source_occ,1,repeat", 1)
    sql = sql.replace("interval '90 seconds'", "interval '30 seconds'")
    sql = sql.replace(
        "interval '30 seconds' THEN RAISE EXCEPTION 'synthetic history timing'",
        "interval '2 seconds' THEN RAISE EXCEPTION 'synthetic history timing'",
    )
    # Synthetic seed only: construct complete historical schedule matching the
    # protected source plan BEFORE any source recording or candidate append.
    sql = sql.replace(
        "    END LOOP;\n    -- Unrelated rows",
        """        UPDATE publication_f6.appointment SET prepare_at=t-interval '10 minutes' WHERE (target,due)=(target_name,t);
        IF NOT FOUND THEN RAISE EXCEPTION 'synthetic appointment bootstrap'; END IF;
        UPDATE publication_f6.expiry_scope SET prepare_at=t-interval '10 minutes' WHERE (target,due)=(target_name,t);
        IF NOT FOUND OR NOT EXISTS (
          SELECT FROM publication_f6.appointment a JOIN publication_f6.expiry_scope e USING(target,due)
          JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
          WHERE (a.target,a.due,a.prepare_at,a.deadline,e.prepare_at,e.deadline,e.plan_hash,e.occurrence)
          =(target_name,t,t-interval '10 minutes',t+interval '30 seconds',t-interval '10 minutes',t+interval '30 seconds',plan,source_occ)
          AND a.state='pending' AND a.owner IS NULL AND a.post_id IS NULL AND NOT a.prepare_started
        ) THEN RAISE EXCEPTION 'synthetic exact historical schedule bootstrap'; END IF;
    END LOOP;
    -- Unrelated rows""",
        1,
    )
    sql = sql.replace("least(6,extract", "least(15,extract")
    # Synthetic legacy missed and valid quarantined predecessors; neither
    # uses new expiry/identity scope. Only missed is supported in common.
    sql += f"""
    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state)
      VALUES('exact','2026-01-03 12:00+00','2026-01-03 11:50+00','2026-01-03 12:02+00','missed');
    INSERT INTO publication_f6.runtime_arm VALUES('exact','2026-01-03 12:00+00',repeat('a',64),false);
    INSERT INTO publication_f6.event(target,due,at,kind) VALUES
      ('exact','2026-01-03 12:00+00','2026-01-03 11:40+00','scheduled'),
      ('exact','2026-01-03 12:00+00','2026-01-03 12:02+00','missed');
    INSERT INTO publication_f6.retired_control VALUES('exact','2026-01-03 12:00+00',repeat('a',64),'{uid(903)}','2026-01-03 12:03+00','pre_dispatch_unstarted');
    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,owner,epoch,lease_until,prep_attempts,prepare_started,wall_group_id)
      VALUES('quarantine-source','2026-01-03 12:00+00','2026-01-03 11:50+00','2026-01-03 12:02+00','prep_unknown','{uid(904)}',1,'2026-01-03 11:55+00',1,true,605);
    INSERT INTO publication_f6.runtime_arm VALUES('quarantine-source','2026-01-03 12:00+00',repeat('b',64),false);
    INSERT INTO publication_f6.event(target,due,at,kind) VALUES
      ('quarantine-source','2026-01-03 12:00+00','2026-01-03 11:40+00','scheduled'),
      ('quarantine-source','2026-01-03 12:00+00','2026-01-03 11:50+00','preparing'),
      ('quarantine-source','2026-01-03 12:00+00','2026-01-03 11:50+00','prepare_started'),
      ('quarantine-source','2026-01-03 12:00+00','2026-01-03 11:55+00','prep_unknown');
    INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
      SELECT 'quarantine-source','2026-01-03 12:00+00',ord,repeat((ord+1)::text,64),'{ACCOUNT}','synthetic quarantine',
      CASE WHEN ord=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,
      CASE WHEN ord=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,
      CASE WHEN ord=0 THEN NULL ELSE ord END FROM generate_series(0,4) ord;
    UPDATE publication_f6.generation_item SET status='reserved',reserved_at='2026-01-03 11:51+00',utc_day='2026-01-03',reserved_owner='{uid(904)}'
      WHERE target='quarantine-source' AND due='2026-01-03 12:00+00' AND ordinal=0;
    INSERT INTO publication_f6.retired_control VALUES('quarantine-source','2026-01-03 12:00+00',repeat('b',64),'{uid(905)}','2026-01-03 12:03+00','prepublication_generation_unresolved');
    DO $$ BEGIN
      IF NOT EXISTS(SELECT FROM publication_f6.retired_control_valid WHERE target='exact' AND occurrence='{uid(903)}')
      OR NOT EXISTS(SELECT FROM publication_f6.retired_control_valid WHERE target='quarantine-source' AND occurrence='{uid(905)}') THEN
        RAISE EXCEPTION 'synthetic exact retired shapes'; END IF;
    END $$;
    """
    return sql


def engine(socket, user="cancellation_fixture_owner"):
    if (
        not Path(socket).is_absolute()
        or "catruler-synthetic-derivative-common-" not in socket
    ):
        raise RuntimeError("private synthetic socket required")
    return create_async_engine(
        "postgresql+asyncpg://" + user + "@/cancellation_fixture",
        connect_args={"host": socket, "port": 5432},
        hide_parameters=True,
        echo=False,
    )


async def scalar(e, sql, p=None):
    async with e.connect() as c:
        return (await c.execute(text(sql), p or {})).scalar_one()


async def exec_sql(e, sql, p=None):
    async with e.begin() as c:
        await c.execute(text(sql), p or {})


async def make_request(e, orig, mode, n, due):
    now = (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
    source_invocation = UUID(
        str(
            await scalar(
                e,
                "SELECT invocation FROM publication_f6.derivative_source_metadata_v1 WHERE target=:target",
                {"target": orig.target},
            )
        )
    )
    approved_destination = replace(
        orig, occurrence=uid(500 + n), due=due, deadline=due + timedelta(minutes=1)
    )
    approval = CurrentOwnerApprovalV2(
        uid(300 + n),
        uid(400 + n),
        mode,
        orig.plan_hash(),
        orig.occurrence,
        source_invocation,
        orig.owner,
        orig.channel,
        orig.target,
        orig.group,
        ACCOUNT,
        orig.photo_account,
        uid(500 + n),
        due,
        now,
        now + timedelta(minutes=5),
        approved_destination,
    )
    # Reuse exact phase-one canonical SQL commitment; bind values via SQL args.
    sql = (D.parent / "derivative-fixture/insert.sql").read_text()
    sql = sql.split("WITH p AS (", 1)[1]
    sql = "WITH p AS (" + sql
    sql = sql.format(n=n, key=n, mode=mode, target=orig.target)
    sql = sql.replace(
        "('00000000-0000-4001-8000-'||lpad(" + str(n) + "::text,12,'0'))::uuid",
        "CAST(:request AS uuid)",
    )
    sql = sql.replace(
        "s.due+interval '1 day'+" + str(n) + "*interval '1 hour'",
        "CAST(:destination_due AS timestamptz)",
    )
    sql = sql.replace(
        "('00000000-0000-4000-8000-'||lpad(" + str(n) + "::text,12,'0'))::uuid",
        "CAST(:occurrence AS uuid)",
    )
    sql = sql.replace(
        "encode(sha256(convert_to('synthetic approval '||"
        + str(n)
        + "::text,'UTF8')),'hex')",
        "CAST(:approval_digest AS text)",
    )
    async with e.begin() as c:
        await c.execute(
            text(sql),
            dict(
                request=approval.request_id,
                destination_due=due,
                occurrence=approval.destination_occurrence,
                approval_digest=approval.commitment(),
            ),
        )
    request_digest = await scalar(
        e,
        "SELECT request_digest FROM publication_f6.derivative_request_v1 WHERE request_id=:request",
        {"request": approval.request_id},
    )
    destination = replace(
        approved_destination,
        derivative_version=2,
        derivative_mode=mode,
        derivative_request_id=approval.request_id,
        derivative_request_digest=request_digest,
        derivative_approval_id=approval.approval_id,
    )
    return DerivativeJobPlanV2(destination), TrustedDerivativeScopeV2(
        orig, destination, approval
    )


def authority(proof):
    async def get(plan):
        return proof

    return get


async def rejected(call):
    try:
        await call
    except (
        DerivativeAdmissionError,
        DBAPIError,
        RuntimeDeniedError,
        DerivativeHoldError,
    ):
        return
    raise AssertionError("expected HOLD")


async def snapshot(e, due):
    return await scalar(
        e,
        """SELECT encode(sha256(convert_to(jsonb_agg(x ORDER BY x::text)::text,'UTF8')),'hex') FROM (
      SELECT to_jsonb(a) x FROM publication_f6.appointment a WHERE due<=:due OR target LIKE 'unrelated-%'
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.runtime_arm a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.event a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.prep_budget a
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.generation_item a WHERE due<=:due
      UNION ALL SELECT to_jsonb(a) FROM publication_f6.vk_identity_observation a WHERE due<=:due) u""",
        {"due": due},
    )


async def exercise(socket, due):
    golden()
    e = engine(socket)
    try:
        # Exact source deadline/lease horizon must have elapsed, not fixture clock.
        now = (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
        wait = (due + timedelta(seconds=31) - now).total_seconds()
        assert wait < 40
        if wait > 0:
            await asyncio.sleep(wait)
        old = await snapshot(e, due)
        future = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
            UTC
        ) + timedelta(minutes=11)
        common = []
        held, held_proof = await make_request(e, original(due, 5), "reuse", 5, future)
        await rejected(materialize_derivative_v2(e, held, authority(held_proof)))
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.derivative_admission_v2 WHERE target='quarantine-source'",
            )
            == 0
        )
        print("C04_EXACT_VALID_QUARANTINE_UNSUPPORTED_HOLD", flush=True)
        for n, mode in ((1, "reuse"), (2, "regenerate")):
            plan, proof = await make_request(e, original(due, n), mode, n, future)
            common.append((plan, proof))
            if n == 1:
                # A legacy retirement can appear after draft creation. Its raw
                # occurrence is globally reserved even without expiry_scope.
                await exec_sql(
                    e,
                    "UPDATE publication_f6.retired_control SET occurrence=:occurrence WHERE target='old-retired'",
                    {"occurrence": plan.destination.occurrence},
                )
                try:
                    await rejected(materialize_derivative_v2(e, plan, authority(proof)))
                finally:
                    await exec_sql(
                        e,
                        "UPDATE publication_f6.retired_control SET occurrence=:occurrence WHERE target='old-retired'",
                        {"occurrence": uid(99)},
                    )
                # An unresolved/future arm in the exact target roster prevents
                # admission, even with a valid draft and owner proof.
                spurious_due = plan.destination.due + timedelta(days=1)
                args = {
                    "target": plan.destination.target,
                    "due": spurious_due,
                    "prepare": spurious_due - timedelta(minutes=10),
                    "deadline": spurious_due + timedelta(minutes=1),
                }
                async with e.begin() as c:
                    await c.execute(
                        text(
                            "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(:target,:due,:prepare,:deadline)"
                        ),
                        args,
                    )
                    await c.execute(
                        text(
                            "INSERT INTO publication_f6.runtime_arm VALUES(:target,:due,:hash,true)"
                        ),
                        args | {"hash": "f" * 64},
                    )
                try:
                    await rejected(materialize_derivative_v2(e, plan, authority(proof)))
                finally:
                    async with e.begin() as c:
                        await c.execute(
                            text(
                                "DELETE FROM publication_f6.runtime_arm WHERE (target,due)=(:target,:due)"
                            ),
                            args,
                        )
                        await c.execute(
                            text(
                                "DELETE FROM publication_f6.appointment WHERE (target,due)=(:target,:due)"
                            ),
                            args,
                        )
                stale_due = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
                    UTC
                ) + timedelta(seconds=30)
                stale, stale_proof = await make_request(
                    e, proof.original, "reuse", 9, stale_due
                )
                await rejected(
                    materialize_derivative_v2(e, stale, authority(stale_proof))
                )
            # The injected failure occurs inside the actual append transaction,
            # after appointment/event/arm/expiry/identity but before admission.
            if n == 1:
                await exec_sql(
                    e,
                    "CREATE FUNCTION publication_f6.synthetic_d2_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic D2 rollback'; END $$",
                )
                await exec_sql(
                    e,
                    "CREATE TRIGGER z_synthetic_d2_fault BEFORE INSERT ON publication_f6.derivative_admission_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_d2_fault()",
                )
                await rejected(materialize_derivative_v2(e, plan, authority(proof)))
                assert (
                    await scalar(
                        e,
                        "SELECT count(*) FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                        {
                            "target": plan.destination.target,
                            "due": plan.destination.due,
                        },
                    )
                    == 0
                )
                assert (
                    await reconcile_derivative_v2(e, plan, authority(proof))
                    == "absent_hold"
                )
                await exec_sql(
                    e,
                    "DROP TRIGGER z_synthetic_d2_fault ON publication_f6.derivative_admission_v2",
                )
                await exec_sql(e, "DROP FUNCTION publication_f6.synthetic_d2_fault()")
            auth = authority(proof)
            for field, value in {
                "deadline": plan.destination.deadline + timedelta(seconds=30),
                "source": "f" * 40,
                "image": "sha256:" + "e" * 64,
                "host": "other-host",
                "database": "other-database",
                "restore_floor": 2,
                "photo_source": "other-photo",
                "wall_source": "other-wall",
                "reader_source": "other-reader",
            }.items():
                await rejected(
                    materialize_derivative_v2(
                        e,
                        DerivativeJobPlanV2(
                            replace(plan.destination, **{field: value})
                        ),
                        auth,
                    )
                )
            await rejected(
                materialize_derivative_v2(
                    e,
                    plan,
                    authority(
                        replace(
                            proof,
                            approval=replace(
                                proof.approval,
                                observed_at=proof.approval.observed_at
                                - timedelta(minutes=6),
                                expires_at=proof.approval.observed_at
                                - timedelta(minutes=1),
                            ),
                        )
                    ),
                )
            )
            assert await reconcile_derivative_v2(e, plan, auth) == "absent_hold"
            await rejected(materialize_derivative_v2(e, plan, authority(True)))
            await rejected(
                materialize_derivative_v2(
                    e,
                    plan,
                    authority(
                        replace(proof, original=replace(proof.original, owner=uid(999)))
                    ),
                )
            )
            await rejected(
                materialize_derivative_v2(
                    e,
                    plan,
                    authority(
                        replace(
                            proof, approval=replace(proof.approval, channel=uid(999))
                        )
                    ),
                )
            )
            await rejected(
                materialize_derivative_v2(
                    e,
                    plan,
                    authority(
                        replace(
                            proof,
                            approval=replace(proof.approval, approval_id=uid(999)),
                        )
                    ),
                )
            )
            # NOWAIT serializes concurrent exact app-owned appends; loser may
            # read exact existing receipt OR reject on lock, never create twice.
            results = await asyncio.gather(
                materialize_derivative_v2(e, plan, auth),
                materialize_derivative_v2(e, plan, auth),
                return_exceptions=True,
            )
            assert results.count("materialized_dormant") == 1, str(
                [type(x).__name__ for x in results]
            )
            assert all(
                x in ("materialized_dormant", "already_materialized")
                or isinstance(x, DBAPIError)
                for x in results
            )
            assert (
                await reconcile_derivative_v2(e, plan, auth) == "already_materialized"
            )
            assert (
                await materialize_derivative_v2(e, plan, auth) == "already_materialized"
            )
            spec = plan.destination
            args = {"target": spec.target, "due": spec.due}
            assert (
                await scalar(
                    e,
                    "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)",
                    args,
                )
                == "dormant_common_only"
            )
            assert (
                await scalar(
                    e,
                    "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due)",
                    args,
                )
                == 1
            )
            poison = AsyncMock(side_effect=AssertionError("derivative side effect"))
            runtime = Runtime(spec, e, poison, poison, transport_factory=poison)
            await rejected(runtime._preflight())
            assert await runtime.preflight() == "not_admitted"
            assert await runtime.preparation_preflight() == "not_admitted"
            assert await runtime.prepare_claim() == ("prep_unresolved", None)
            assert await runtime.once() == "not_admitted"
            assert await runtime.publish_once() == "not_admitted"
            assert poison.call_count == 0

            async def evidence():
                return Evidence(
                    target=spec.target,
                    epoch=spec.epoch,
                    group_id=spec.group,
                    account=ACCOUNT,
                    model="cf_flux_klein",
                    expires=spec.deadline,
                    free=True,
                    scoped=True,
                )

            vk = VKQueue(
                e, evidence, admin_send=poison, identity_policy=spec.identity_policy()
            )
            vk._lock = poison
            assert await vk.claim(spec.due) is None and poison.call_count == 0
            for statement in (
                "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)",
                "UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due)=(:target,:due)",
                "DELETE FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                "UPDATE publication_f6.derivative_admission_v2 SET mode='reuse' WHERE (target,due)=(:target,:due)",
            ):
                await rejected(exec_sql(e, statement, args))
            async with e.connect() as c:
                assert await derivative_key(c, spec.target, spec.due)
            for change in (
                "epoch=epoch+1",
                "armed=false",
                "restore_verified=false",
                "legacy_stopped=false",
                "bridge_fixture=true",
                "free_model='wrong-model'",
            ):
                async with e.connect() as c:
                    tx = await c.begin()
                    try:
                        await c.execute(
                            text(
                                "UPDATE publication_f6.target SET "
                                + change
                                + " WHERE name=:target"
                            ),
                            args,
                        )
                        assert (
                            await c.execute(
                                text(
                                    "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)"
                                ),
                                args,
                            )
                        ).scalar_one() == "drift_hold"
                        assert await derivative_key(c, spec.target, spec.due)
                    finally:
                        await tx.rollback()
            async with e.connect() as c:
                tx = await c.begin()
                try:
                    await c.execute(
                        text(
                            "INSERT INTO publication_f6.free_policy VALUES ('"
                            + ("f" * 32)
                            + "',3)"
                        )
                    )
                    await c.execute(
                        text(
                            "UPDATE publication_f6.target SET free_account=:account WHERE name=:target"
                        ),
                        args | {"account": "f" * 32},
                    )
                    assert (
                        await c.execute(
                            text(
                                "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)"
                            ),
                            args,
                        )
                    ).scalar_one() == "drift_hold"
                finally:
                    await tx.rollback()
            assert (
                await scalar(
                    e,
                    "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)",
                    args,
                )
                == "dormant_common_only"
            )
        assert old == await snapshot(e, due)
        assert (
            await scalar(
                e, "SELECT count(*) FROM publication_f6.derivative_admission_v2"
            )
            == 2
        )
        print("C02_C03_C05_C07_C08_CORE_OK", flush=True)
        await deeper_checks(e, socket, common, future, due)
    finally:
        await e.dispose()


def legacy_queue():
    # Read a local, pinned source object only. No checkout or config import.
    data = subprocess.check_output(
        [
            "/usr/bin/git",
            "-C",
            str(REPO),
            "show",
            "d5827590af9de6434fee1e71c93ef155205b175a:app/publication_queue/repository.py",
        ],
        env={"PATH": "/usr/bin:/bin", "HOME": "/tmp", "LANG": "C"},
        timeout=5,
    )
    assert (
        hashlib.sha256(data).hexdigest()
        == "b34a9ef3dafdd6eaaabed9286b05480ce5d2b68bc80104174a9b91e271fb3df9"
    )
    mod = types.ModuleType("app.publication_queue._legacy_repository_fixture")
    mod.__package__ = "app.publication_queue"
    exec(compile(data, "<pinned-stock-repository>", "exec"), mod.__dict__)
    return mod.Queue


async def role_marker_checks(e, spec, source_due):
    # All temporary worker rights, role switches and negative SQL assertions
    # are transaction-local. GRANT then REVOKE is NOT catalog-exact on a NULL ACL.
    async with e.connect() as c:
        tx = await c.begin()
        try:
            await c.execute(
                text("GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker")
            )
            await c.execute(
                text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
            )
            assert (
                await c.execute(text("SELECT current_user,session_user"))
            ).one() == ("catruler_queue_worker", "catruler_queue_worker")
            assert await derivative_key(c, spec.target, spec.due)
            assert not await derivative_key(c, spec.target, source_due)
            for table in ("derivative_admission_v2", "derivative_execution_report_v2"):
                nested = await c.begin_nested()
                try:
                    try:
                        await c.execute(
                            text("SELECT count(*) FROM publication_f6." + table)
                        )
                    except DBAPIError as err:
                        assert getattr(err.orig, "sqlstate", None) == "42501"
                    else:
                        raise AssertionError("private derivative relation exposed")
                finally:
                    await nested.rollback()
            await c.execute(text("RESET SESSION AUTHORIZATION"))
            await c.execute(
                text(
                    "REVOKE EXECUTE ON FUNCTION publication_f6.is_derivative_key_v2(text,timestamptz) FROM catruler_queue_worker"
                )
            )
            await c.execute(
                text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
            )
            await rejected(derivative_key(c, spec.target, spec.due))
        finally:
            await tx.rollback()
    # Synthetic catalog perturbation only in rollback transactions; invoke
    # the marker helper read-only, not any mutating path.
    for stmt in (
        "ALTER FUNCTION publication_f6.is_derivative_key_v2(text,timestamptz) RENAME TO synthetic_marker_drift",
        "CREATE OR REPLACE FUNCTION publication_f6.is_derivative_key_v2(wanted_target text,wanted_due timestamptz) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$ SELECT false $$",
    ):
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(text(stmt))
                await rejected(derivative_key(c, spec.target, spec.due))
            finally:
                await tx.rollback()
    print("C07_EXACT_WORKER_MARKER_AND_PRIVATE_ACL_ROLLBACK_OK", flush=True)


async def raw_child_check(e, spec):
    key = {"target": spec.target, "due": spec.due}
    # Actual existing-authorized writer analogue in one transaction. This
    # proves drift HOLD, NOT hostility isolation or automated repair.
    async with e.connect() as c:
        tx = await c.begin()
        try:
            for stmt in (
                "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker",
                "GRANT INSERT ON publication_f6.event TO catruler_queue_worker",
                "GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO catruler_queue_worker",
                "SET LOCAL SESSION AUTHORIZATION catruler_queue_worker",
            ):
                await c.execute(text(stmt))
            assert (
                await c.execute(text("SELECT current_user,session_user"))
            ).one() == ("catruler_queue_worker", "catruler_queue_worker")
            await c.execute(
                text(
                    "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                ),
                key,
            )
            await c.execute(text("RESET SESSION AUTHORIZATION"))
            assert (
                await c.execute(
                    text(
                        "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due)"
                    ),
                    key,
                )
            ).scalar_one() == 2
            assert (
                await c.execute(
                    text(
                        "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)"
                    ),
                    key,
                )
            ).scalar_one() == "drift_hold"
            assert await derivative_key(c, spec.target, spec.due)
        finally:
            await tx.rollback()
    assert (
        await scalar(
            e,
            "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due)",
            key,
        )
        == 1
    )
    assert (
        await scalar(
            e,
            "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)",
            key,
        )
        == "dormant_common_only"
    )
    print("C07_RAW_CHILD_DRIFT_HOLD_TRANSACTIONAL_ACL_AND_ROWS_ROLLBACK", flush=True)


async def acl_contract(socket, due):
    # Focused follow-up to the previous elapsed fixture's catalog failure.
    # Materialize only one real synthetic dormant key as necessary to exercise
    # the actual worker marker + private report. No long elapsed/core rerun.
    e = engine(socket)
    try:
        until = due + timedelta(seconds=31)
        await wait_until(e, until, 45)
        before = await snapshot(e, due)
        future = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
            UTC
        ) + timedelta(minutes=11)
        plan, proof = await make_request(e, original(due, 1), "reuse", 10, future)
        assert (
            await materialize_derivative_v2(e, plan, authority(proof))
            == "materialized_dormant"
        )
        await role_marker_checks(e, plan.destination, proof.original.due)
        await raw_child_check(e, plan.destination)
        assert (
            await reconcile_derivative_v2(e, plan, authority(proof))
            == "already_materialized"
        )
        assert await snapshot(e, due) == before
        print("FOCUSED_CORRECTED_ACL_RAW_CHILD_CONTRACT_OK", flush=True)
    finally:
        await e.dispose()


async def deeper_checks(e, socket, common, future, source_due):
    plan, proof = common[0]
    spec = plan.destination
    key = {"target": spec.target, "due": spec.due}
    await role_marker_checks(e, spec, proof.original.due)
    admin = engine(socket, "catruler_queue_admin")
    expiry = engine(socket, "catruler_queue_expiry")
    try:
        # A second prospective request for the same target cannot create an
        # additional dormant occurrence, even with exact typed approval.
        other, other_proof = await make_request(
            e, proof.original, "reuse", 8, future + timedelta(minutes=1)
        )
        await rejected(materialize_derivative_v2(e, other, authority(other_proof)))
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.derivative_admission_v2 WHERE target=:target",
                key,
            )
            == 1
        )
        # Actual v1 admin issue and direct owner grant fail; preserve existing
        # historic enabled source arm. Direct INSERT exercises the new trigger.
        params = key | dict(
            approval=uid(801),
            occurrence=spec.occurrence,
            prepare=spec.prepare_at,
            deadline=spec.deadline,
            group=spec.group,
            epoch=spec.epoch,
            sha=spec.source,
            image=spec.image,
            config="f" * 64,
            plan=spec.plan_hash(),
            account=ACCOUNT,
        )
        issue = """SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)"""
        assert await scalar(admin, issue, params) is False
        # Exact owner-controlled fixture transaction: remove the old-arm
        # rejection temporarily, observe actual v1 issue in admin role, roll
        # back immediately. No derivative guard or marker is disabled.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due)=(:target,:due)"
                    ),
                    {"target": proof.original.target, "due": proof.original.due},
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_admin")
                )
                assert (await c.execute(text(issue), params)).scalar_one() is False
            finally:
                await tx.rollback()
        assert (
            await scalar(
                e,
                "SELECT enabled FROM publication_f6.runtime_arm WHERE (target,due)=(:target,:due)",
                {"target": proof.original.target, "due": proof.original.due},
            )
            is True
        )
        await rejected(
            exec_sql(
                e,
                """INSERT INTO catruler_admin_prep.grant_v1(approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,account,model,source_sha,installed_oci,config_hash,plan_hash,worker,utc_day,expires_at)
          VALUES(:approval,:occurrence,:target,:due,:prepare,:deadline,:epoch,:group,:account,'cf_flux_klein',:sha,:image,:config,:plan,'catruler_queue_worker',CAST(:prepare AS date),:deadline)""",
                params,
            )
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM catruler_admin_prep.grant_v1 WHERE (target,due)=(:target,:due)",
                key,
            )
            == 0
        )
        # Stock admin issue stays functional with exact ordinary plan.
        stock = replace(
            proof.original,
            target="stock-admin",
            group=902,
            occurrence=uid(822),
            due=future,
            deadline=future + timedelta(minutes=1),
        )
        stockp = params | dict(
            target=stock.target,
            group=stock.group,
            occurrence=stock.occurrence,
            approval=uid(823),
            plan=stock.plan_hash(),
            prepare=stock.prepare_at,
        )
        async with e.begin() as c:
            for stmt in (
                "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES(:target,1,true,true,true,:account,'cf_flux_klein',:group)",
                "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(:target,:due,:prepare,:deadline)",
                "INSERT INTO publication_f6.runtime_arm VALUES(:target,:due,:plan,true)",
                "INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence) VALUES(:target,:due,:prepare,:deadline,:plan,1,:occurrence)",
                "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')",
            ):
                await c.execute(text(stmt), stockp)
        # Stock prepare is still in the future (one-minute lead slack).
        assert await scalar(admin, issue, stockp) is True
        print("C04_C07_V1_AND_ROLE_CORE_OK", flush=True)
        # Enter real preparation window. Never use fixture_clock or synthetic
        # trigger disable; the old code actually attempts the claim transaction.
        await wait_until(e, spec.prepare_at + timedelta(seconds=1), 120)
        limit_before = await scalar(
            e,
            "SELECT used FROM publication_f6.prep_budget WHERE account=:account AND utc_day=current_date",
            {"account": ACCOUNT},
        )
        evidence = Evidence(
            spec.target,
            spec.epoch,
            ACCOUNT,
            "cf_flux_klein",
            spec.deadline,
            True,
            True,
            spec.group,
        )
        assert await Queue(e).claim_prep(evidence, lease=timedelta(seconds=30)) is None
        await rejected(
            legacy_queue()(e).claim_prep(evidence, lease=timedelta(seconds=30))
        )
        assert (
            await scalar(
                e,
                "SELECT used FROM publication_f6.prep_budget WHERE account=:account AND utc_day=current_date",
                {"account": ACCOUNT},
            )
            == limit_before
        )
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                key,
            )
            == "pending"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due)",
                key,
            )
            == 1
        )
        await raw_child_check(e, spec)
        # Keep a drifted row for the full elapsed mixed sweep regression using
        # only the synthetic fixture owner; actual worker drift was observed
        # in the rolled-back transaction. No temporary ACL persists.
        await exec_sql(
            e,
            "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')",
            key,
        )
        assert (
            await scalar(
                e,
                "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE (target,due)=(:target,:due)",
                key,
            )
            == "drift_hold"
        )
        print("C07_ACTUAL_LEGACY_ROLLBACK_OK_WAITING_REAL_EXPIRY", flush=True)
        # Real elapsed time: no valid dormant append can start expired. Leave
        # both planned slots intact throughout the full window.
        await wait_until(e, spec.deadline + timedelta(seconds=1), 690)
        # Sweep all older unrelated slots first so the final batch actually
        # contains both derivative and stock due keys; no private marker edits.
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                {"target": stock.target, "due": stock.due},
            )
            == "missed"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due) AND kind='missed'",
                {"target": stock.target, "due": stock.due},
            )
            == 1
        )
        for plan, _ in common:
            s = plan.destination
            k = {
                "target": s.target,
                "due": s.due,
                "prepare": s.prepare_at,
                "deadline": s.deadline,
                "plan": s.plan_hash(),
                "epoch": s.epoch,
                "occurrence": s.occurrence,
            }
            assert (
                await scalar(
                    e,
                    "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                    k,
                )
                == "pending"
            )
            assert (
                await scalar(
                    e,
                    "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due) AND kind='missed'",
                    k,
                )
                == 0
            )
            assert (
                await scalar(
                    expiry,
                    "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                    k,
                )
                == "expiry_deferred"
            )
            assert (
                await scalar(
                    e,
                    "SELECT count(*) FROM publication_f6.expiry_audit WHERE (target,due)=(:target,:due)",
                    k,
                )
                == 0
            )
            assert (
                await scalar(
                    e,
                    "SELECT enabled FROM publication_f6.runtime_arm WHERE (target,due)=(:target,:due)",
                    k,
                )
                is True
            )
        assert (
            await scalar(
                e,
                "SELECT execution_status FROM publication_f6.derivative_execution_report_v2 WHERE target='remap'",
            )
            == "expired_dormant_hold"
        )
        print("C07_REAL_ELAPSED_MIXED_SWEEP_AND_EXPIRY_DEFERRED_OK", flush=True)
    finally:
        await admin.dispose()
        await expiry.dispose()


async def wait_until(e, until, bound):
    remaining = (
        until - (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
    ).total_seconds()
    assert remaining < bound
    while remaining > 0:
        await asyncio.sleep(min(remaining, 30))
        remaining = (
            until - (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
        ).total_seconds()


@contextmanager
def exact_socket_fence(path):
    directory = Path(path)
    parent = directory.parent
    d = directory.lstat()
    p = parent.lstat()
    sock = directory / ".s.PGSQL.5432"
    ss = sock.lstat()
    assert directory.name == "private-pg-socket" and parent.name.startswith(
        "catruler-synthetic-derivative-common-run-"
    )
    assert (
        parent.parent == Path("/dev/shm")
        and p.st_uid == os.getuid()
        and stat.S_ISDIR(p.st_mode)
        and stat.S_IMODE(p.st_mode) == 0o700
    )
    assert (
        stat.S_ISDIR(d.st_mode)
        and stat.S_ISSOCK(ss.st_mode)
        and directory.resolve() == directory
        and sock.resolve() == sock
    )
    anchor = (d.st_dev, d.st_ino)
    socket_anchor = (ss.st_dev, ss.st_ino)
    old_connect = socket_module.socket.connect
    old_connect_ex = socket_module.socket.connect_ex
    old_dns = socket_module.getaddrinfo

    def guard(original):
        def connect(s, address):
            now = directory.lstat()
            final = sock.lstat()
            owner = parent.lstat()
            if (
                s.family != socket_module.AF_UNIX
                or address != str(sock)
                or (now.st_dev, now.st_ino) != anchor
                or (final.st_dev, final.st_ino) != socket_anchor
                or (owner.st_dev, owner.st_ino) != (p.st_dev, p.st_ino)
            ):
                raise RuntimeError("non-fixture socket blocked")
            return original(s, address)

        return connect

    def no_dns(*args, **kwargs):
        raise RuntimeError("non-fixture DNS blocked")

    socket_module.socket.connect = guard(old_connect)
    socket_module.socket.connect_ex = guard(old_connect_ex)
    socket_module.getaddrinfo = no_dns
    try:
        # Negative proof: no actual external connect occurs.
        with socket_module.socket(
            socket_module.AF_INET, socket_module.SOCK_STREAM
        ) as s:
            try:
                s.connect(("127.0.0.1", 1))
            except RuntimeError as err:
                assert str(err) == "non-fixture socket blocked"
            else:
                raise AssertionError("socket fence not enforced")
        yield
    finally:
        socket_module.socket.connect = old_connect
        socket_module.socket.connect_ex = old_connect_ex
        socket_module.getaddrinfo = old_dns


async def legacy_marker(socket):
    e = engine(socket)
    try:
        async with e.connect() as c:
            assert not await derivative_key(c, "exact", datetime.now(UTC))
        print("C07_LEGACY_MARKER_ABSENT_STOCK", flush=True)
    finally:
        await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        with exact_socket_fence(sys.argv[2]):
            asyncio.run(exercise(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    elif len(sys.argv) == 4 and sys.argv[1] == "acl-contract":
        with exact_socket_fence(sys.argv[2]):
            asyncio.run(acl_contract(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    elif len(sys.argv) == 3 and sys.argv[1] == "legacy-marker":
        with exact_socket_fence(sys.argv[2]):
            asyncio.run(legacy_marker(sys.argv[2]))
    elif sys.argv[1:] == ["golden"]:
        golden()
    else:
        raise SystemExit(2)
