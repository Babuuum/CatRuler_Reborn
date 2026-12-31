"""Actual synthetic R2 Runtime copy/READY; no external service or real data."""

# ruff: noqa: E402  # isolated process selects exact checkout before imports
import asyncio
import importlib.util
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from sqlalchemy import text

from app.publication_queue.derivative_admission import materialize_derivative_v2
from app.publication_queue.derivative_reuse_r1 import (
    ReuseClaimTicketV2,
    _catalog,
    seal_reuse_scope_r1,
)
from app.publication_queue.derivative_reuse_r2 import (
    _begin_attempt,
    _finish_copy,
    _load_copy,
    _reserve_copy_identity,
    _validate_loaded,
    seal_reuse_scope_r2,
)
from app.publication_queue.domain import Evidence
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import DeploymentProof, RoleBindings, Runtime
from app.publication_queue.vk_queue import VKQueue

module_spec = importlib.util.spec_from_file_location(
    "r1_synthetic_fixture", D.parent / "derivative-reuse-r1-fixture/test_r1.py"
)
r1 = importlib.util.module_from_spec(module_spec)
module_spec.loader.exec_module(r1)
BASE_NAMES = r1.NAMES
EXTRA = (
    "r2-invalid",
    "r2-fault",
    "r2-shorter",
    "r2-concurrent",
    "r2-spoof",
    "r2-source-drift",
    "r2-deferred-time",
    "r2-sentinel-copy",
    "r2-pending",
)
NAMES = BASE_NAMES + EXTRA
r1.NAMES = NAMES
r1.common.NAMES = NAMES
engine = r1.engine
scalar = r1.scalar
exec_sql = r1.exec_sql
rejected = r1.rejected
expect_sqlstate = r1.expect_sqlstate
original = r1.original
make_request = r1.make_request
authority = r1.authority
wait_until = r1.wait_until
ACCOUNT = r1.ACCOUNT


def seed_sql(due):
    sql = r1.seed_sql(due)
    old = "'exact','cap','fault','stale','remap'"
    assert sql.count(old) == 1
    sql = sql.replace(old, old + "," + ",".join("'" + n + "'" for n in EXTRA))
    # Synthetic capacity only before migration/historical snapshot.
    return (
        sql
        + f"\nUPDATE publication_f6.free_policy SET daily_prep_limit=32 WHERE account='{ACCOUNT}';\n"
    )


def scope_params(scope):
    return {"target": scope.target, "due": scope.due}


async def count(e, scope, table):
    assert table in (
        "reuse_prepare_attempt_v2",
        "reuse_material_origin_v2",
        "reuse_claim_witness_v2",
        "event",
        "generation_item",
        "caption_attempt",
        "generation_diagnostic",
        "vk_run",
        "vk_intent",
        "vk_item",
        "expiry_audit",
    )
    return await scalar(
        e,
        f"SELECT count(*) FROM publication_f6.{table} WHERE (target,due)=(:target,:due)",
        scope_params(scope),
    )


async def snapshot(e, scope):
    return await scalar(
        e,
        "SELECT encode(sha256(convert_to(to_jsonb(a)::text,'UTF8')),'hex') FROM publication_f6.appointment a WHERE (target,due)=(:target,:due)",
        scope_params(scope),
    )


async def claim_still_unstarted(e, scope, old):
    assert await snapshot(e, scope) == old
    assert await count(e, scope, "reuse_prepare_attempt_v2") == 1
    assert await count(e, scope, "reuse_material_origin_v2") == 0
    assert await count(e, scope, "reuse_claim_witness_v2") == 1
    assert await count(e, scope, "event") == 2


def runtime_for(worker, plan, scope):
    poison = AsyncMock(
        side_effect=AssertionError("provider/role/token/transport unexpectedly called")
    )
    observations = []
    switch = {"short": False, "n": 0, "wrong": False}

    async def prove(spec):
        assert spec == plan.destination
        now = datetime.now(UTC)
        switch["n"] += 1
        limit = now + timedelta(minutes=4)
        if switch["short"] and switch["n"] >= 2:
            limit = now + timedelta(seconds=1)
        result = DeploymentProof(
            spec.plan_hash(),
            spec.source,
            spec.image,
            spec.host,
            spec.restore_floor,
            True,
            True,
            limit,
            spec.identity_source_tree,
        )
        observations.append((spec.plan_hash(), limit))
        if switch["wrong"]:
            return replace(result, **switch["wrong"])
        return result

    runtime = Runtime(
        plan.destination,
        worker,
        prove,
        RoleBindings(poison, poison, poison, poison),
        transport_factory=poison,
        bind_photo=poison,
        provider_trace_sink=poison,
    )
    runtime.bind_reuse_scope(scope)
    return runtime, poison, observations, switch


async def no_send(e, plan, runtime, poison):
    runtime.bind_diagnostic_run(r1.uid(919))
    assert await runtime.publish_once() == "not_admitted"
    assert await runtime.once() == "not_admitted"
    assert await runtime.publication_proof() == "not_admitted"
    s = plan.destination

    async def evidence():
        return Evidence(
            s.target, s.epoch, ACCOUNT, "cf_flux_klein", s.deadline, True, True, s.group
        )

    vk = VKQueue(e, evidence, admin_send=poison, identity_policy=s.identity_policy())
    vk._lock = poison
    assert await vk.claim(s.due) is None and poison.call_count == 0


async def create_attempt(worker, conn, ticket, until):
    identity = await _reserve_copy_identity(conn, ticket.scope)
    nonce = await _begin_attempt(worker, ticket, until, identity)
    return identity, nonce


async def copy_failure(e, worker, other, ticket, case):
    scope = ticket.scope
    old = await snapshot(e, scope)
    until = datetime.now(UTC) + (
        timedelta(seconds=4) if case == "deadline" else timedelta(minutes=4)
    )
    retained = None
    async with worker.connect() as conn:
        tx = await conn.begin()
        try:
            identity, nonce = await create_attempt(worker, conn, ticket, until)
            retained = nonce
            assert not await _finish_copy(conn, ticket, until, nonce)
            row = await _load_copy(conn, ticket, until, nonce)
            _validate_loaded(row)
            if case == "load-only":
                await expect_sqlstate(tx.commit(), "23514")
            elif case == "immediate":
                await expect_sqlstate(
                    conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE")), "23514"
                )
            elif case == "decode":
                wrong = SimpleNamespace(
                    caption=row.caption,
                    frames=[row.frames[0]] * 4,
                    caption_sha=row.caption_sha,
                    frame_hashes=row.frame_hashes,
                    frame_lengths=row.frame_lengths,
                    pixel_hashes=row.pixel_hashes,
                )
                await rejected(asyncio.to_thread(_validate_loaded, wrong))
                wrong_pixels = SimpleNamespace(
                    caption=row.caption,
                    frames=row.frames,
                    caption_sha=row.caption_sha,
                    frame_hashes=row.frame_hashes,
                    frame_lengths=row.frame_lengths,
                    pixel_hashes=["f" * 64] * 4,
                )
                await rejected(asyncio.to_thread(_validate_loaded, wrong_pixels))
            elif case == "fault":
                await expect_sqlstate(_finish_copy(conn, ticket, until, nonce), "23514")
            elif case == "deadline":
                assert await _finish_copy(conn, ticket, until, nonce)
                await wait_until(e, until + timedelta(milliseconds=100), 6)
                await expect_sqlstate(tx.commit(), "23514")
            else:
                raise AssertionError("known case only")
        finally:
            # SQLAlchemy may retain an inactive transaction after a failed
            # deferred COMMIT. Explicit connection rollback clears its handle
            # without changing the backend or retrying the original attempt.
            await conn.rollback()
        assert conn.get_transaction() is None and not conn.in_transaction()
        retry = await conn.begin()
        try:
            new_identity = await _reserve_copy_identity(conn, scope)
            assert new_identity.pid == identity.pid and new_identity.xid != identity.xid
            await rejected(_load_copy(conn, ticket, until, retained))
            await rejected(_begin_attempt(worker, ticket, until, new_identity))
        finally:
            await retry.rollback()
    async with other.connect() as conn:
        tx = await conn.begin()
        try:
            fresh = await _reserve_copy_identity(conn, scope)
            assert fresh.pid != identity.pid
            await rejected(_load_copy(conn, ticket, until, retained))
        finally:
            await tx.rollback()
    await claim_still_unstarted(e, scope, old)


async def concurrent_and_unknown(e, w1, w2, ticket):
    scope = ticket.scope
    old = await snapshot(e, scope)
    until = datetime.now(UTC) + timedelta(minutes=4)
    # A held source row must not block creator before durable fence.
    async with e.connect() as blocker, w1.connect() as c1, w2.connect() as c2:
        bt = await blocker.begin()
        tx1 = await c1.begin()
        tx2 = await c2.begin()
        try:
            await blocker.execute(
                text(
                    "SELECT 1 FROM publication_f6.appointment WHERE target=:target AND due<(SELECT min(due) FROM publication_f6.reuse_execution_scope_v2 WHERE target=:target) FOR UPDATE"
                ),
                {"target": scope.target},
            )
            i1 = await _reserve_copy_identity(c1, scope)
            i2 = await _reserve_copy_identity(c2, scope)
            assert i1.pid != i2.pid and i1.xid != i2.xid
            attempts = await asyncio.gather(
                _begin_attempt(w1, ticket, until, i1),
                _begin_attempt(w2, ticket, until, i2),
                return_exceptions=True,
            )
            wins = [x for x in attempts if not isinstance(x, BaseException)]
            assert len(wins) == 1
            del attempts, wins  # nonce intentionally not read back after ACK loss
        finally:
            await tx1.rollback()
            await tx2.rollback()
            await bt.rollback()
    async with w1.connect() as c:
        tx = await c.begin()
        try:
            i = await _reserve_copy_identity(c, scope)
            await rejected(_begin_attempt(w1, ticket, until, i))
        finally:
            await tx.rollback()
    await claim_still_unstarted(e, scope, old)


async def spoofed(e, worker, ticket):
    old = await snapshot(e, ticket.scope)
    until = datetime.now(UTC) + timedelta(minutes=4)
    async with worker.connect() as c:
        tx = await c.begin()
        try:
            i = await _reserve_copy_identity(c, ticket.scope)
            nonce = await _begin_attempt(
                worker,
                ticket,
                until,
                replace(i, backend_start=i.backend_start - timedelta(seconds=1)),
            )
            await rejected(_load_copy(c, ticket, until, nonce))
        finally:
            await tx.rollback()
    await claim_still_unstarted(e, ticket.scope, old)


async def source_drift(e, worker, ticket):
    old = await snapshot(e, ticket.scope)
    until = datetime.now(UTC) + timedelta(minutes=4)
    changed = False
    try:
        async with worker.connect() as c:
            tx = await c.begin()
            try:
                _, nonce = await create_attempt(worker, c, ticket, until)
                await exec_sql(
                    e,
                    "UPDATE publication_f6.target SET armed=false WHERE name=:target",
                    {"target": ticket.scope.target},
                )
                changed = True
                await rejected(_load_copy(c, ticket, until, nonce))
            finally:
                await tx.rollback()
    finally:
        if changed:
            await exec_sql(
                e,
                "UPDATE publication_f6.target SET armed=true WHERE name=:target",
                {"target": ticket.scope.target},
            )
    await claim_still_unstarted(e, ticket.scope, old)


async def exercise(socket, due):
    e = engine(socket)
    w1 = w2 = None
    acl_before = None
    granted = False
    try:
        await wait_until(e, due + timedelta(seconds=31), 45)
        old = await r1.old_history(e, due)
        future = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
            UTC
        ) + timedelta(minutes=11)
        admitted = ("exact", "cap", "fault", "stale", *EXTRA)
        selected = tuple(name for name in admitted if name != "r2-pending")
        plans = {}
        scopes = {}
        for name in admitted + ("remap",):
            n = NAMES.index(name) + 1
            mode = "regenerate" if name == "remap" else "reuse"
            plan, proof = await make_request(e, original(due, n), mode, n, future)
            assert (
                await materialize_derivative_v2(e, plan, authority(proof))
                == "materialized_dormant"
            )
            plans[name] = plan
            if mode == "reuse":
                if name == "exact":
                    await rejected(seal_reuse_scope_r1(e, plan, authority(proof)))
                scopes[name] = await seal_reuse_scope_r2(e, plan, authority(proof))
            else:
                await rejected(seal_reuse_scope_r2(e, plan, authority(proof)))
        assert await r1.old_history(e, due) == old and await r1.quota(e) == 2
        acl_before = await r1.catalog_counter(e)
        await exec_sql(
            e, "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker"
        )
        granted = True
        after = await r1.catalog_counter(e)
        minus = list((acl_before - after).elements())
        plus = list((after - acl_before).elements())
        assert (
            len(minus) == len(plus) == 1
            and '"schema", "publication_f6"' in minus[0]
            and "catruler_queue_worker=U/cancellation_fixture_owner" in plus[0]
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM information_schema.columns WHERE table_schema='publication_f6' AND table_name IN ('reuse_prepare_attempt_v2','reuse_material_origin_v2') AND column_name IN ('nonce','raw_nonce','copy_nonce')",
            )
            == 0
        )
        print("R2_T01_FIXTURE_NAMESPACE_ONLY", flush=True)
        w1 = engine(socket, "catruler_queue_worker")
        w2 = engine(socket, "catruler_queue_worker")
        for table in ("reuse_prepare_attempt_v2", "reuse_material_origin_v2"):
            for stmt in ("SELECT count(*) FROM ", "DELETE FROM ", "TRUNCATE "):
                await expect_sqlstate(
                    exec_sql(w1, stmt + "publication_f6." + table), "42501"
                )
        runtimes = {}
        for name in selected:
            rt, poison, proofs, switch = runtime_for(w1, plans[name], scopes[name])
            assert await rt.preflight() == "preflight_ok"
            for wrong in (
                {"plan_hash": "f" * 64},
                {"source": "e" * 40},
                {"image": "sha256:" + "e" * 64},
                {"host": "other-host"},
                {"identity_source_tree": "e" * 40},
                {"restore_generation": 0},
                {"old_publisher_disabled": False},
                {"exclusive_authority": False},
                {"valid_until": datetime.now(UTC) - timedelta(seconds=1)},
            ):
                switch["wrong"] = wrong
                assert await rt.preflight() == "not_admitted"
            switch["wrong"] = False
            assert await rt.prepare_claim() == ("prep_unresolved", None)
            assert await rt.preparation_ready_proof() == "not_admitted"
            assert poison.call_count == 0
            runtimes[name] = (rt, poison, proofs, switch)
        regen = Runtime(
            plans["remap"].destination,
            w1,
            AsyncMock(side_effect=AssertionError("regen proof")),
            AsyncMock(side_effect=AssertionError("regen roles")),
        )
        try:
            regen.bind_reuse_scope(scopes["exact"])
        except Exception:
            pass
        else:
            raise AssertionError("regen bound reuse")
        assert await regen.prepare_claim() == ("prep_unresolved", None)
        print("R2_T02_TYPED_RUNTIME_PROOF_ZERO_ROLES_OK", flush=True)
        stock = dict(
            target="r2-stock",
            due=future,
            prepare=future - timedelta(minutes=10),
            deadline=future + timedelta(minutes=1),
        )
        async with e.begin() as c:
            await c.execute(
                text("INSERT INTO publication_f6.free_policy VALUES(:account,3)"),
                {"account": "e" * 32},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('r2-stock',1,true,true,true,:account,'cf_flux_klein',990)"
                ),
                {"account": "e" * 32},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(:target,:due,:prepare,:deadline)"
                ),
                stock,
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                ),
                stock,
            )
        await wait_until(e, stock["prepare"] + timedelta(seconds=1), 120)
        ordinary = await Queue(e).claim_prep(
            Evidence("r2-stock", 1, "e" * 32, "cf_flux_klein", future, True, True, 990),
            lease=timedelta(seconds=30),
        )
        assert ordinary is not None
        tickets = {}
        for name, (rt, poison, proofs, switch) in runtimes.items():
            status, t = await rt.prepare_claim()
            assert status == "prep_claimed" and type(t) is ReuseClaimTicketV2
            assert await rt.verify_prepare_claim(t) == "prep_claim_current"
            tickets[name] = t
        assert await r1.quota(e) == 2 + len(selected)
        rt, poison, proofs, _ = runtimes["exact"]
        n = len(proofs)
        assert await rt.prepare_from_claim(tickets["exact"]) == "ready"
        assert (
            len(proofs) >= n + 2
            and await rt.preparation_ready_proof() == "ready_proven"
        )
        assert await rt.prepare_from_claim(tickets["exact"]) == "prep_unresolved"
        assert (
            await scalar(
                e,
                """SELECT (d.caption,d.frames,d.frame_hashes)=(src.caption,src.frames,src.frame_hashes)
          FROM publication_f6.appointment d JOIN publication_f6.reuse_material_origin_v2 o USING(target,due)
          JOIN publication_f6.appointment src ON (src.target,src.due)=(o.target,o.source_due)
          WHERE (d.target,d.due)=(:target,:due) AND d.state='ready' AND d.prepare_started AND NOT d.dispatch_started AND d.lease_until IS NULL""",
                scope_params(scopes["exact"]),
            )
            is True
        )
        assert (
            await count(e, scopes["exact"], "event") == 4
            and await count(e, scopes["exact"], "reuse_material_origin_v2") == 1
        )
        assert (
            await count(e, scopes["exact"], "reuse_prepare_attempt_v2") == 1
            and await count(e, scopes["exact"], "reuse_claim_witness_v2") == 1
        )
        await no_send(e, plans["exact"], rt, poison)
        print(
            "R2_T06_ACTUAL_RUNTIME_COPY_READY_PROOF_EXACT_BYTES_ZERO_ROLES_OK",
            flush=True,
        )
        await copy_failure(e, w1, w2, tickets["cap"], "load-only")
        await copy_failure(e, w1, w2, tickets["fault"], "immediate")
        await copy_failure(e, w1, w2, tickets["r2-invalid"], "decode")
        await copy_failure(e, w1, w2, tickets["r2-deferred-time"], "deadline")
        print("R2_T05_REAL_DEADLINE_BEFORE_DEFERRED_EVALUATION_ROLLBACK_OK", flush=True)
        await exec_sql(
            e,
            "CREATE FUNCTION publication_f6.synthetic_r2_finish_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.state='ready' AND NEW.target='r2-fault' THEN RAISE check_violation USING MESSAGE='synthetic finish rollback'; END IF; RETURN NEW; END $$",
        )
        await exec_sql(
            e,
            "CREATE TRIGGER z_synthetic_r2_finish_fault BEFORE UPDATE ON publication_f6.appointment FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_r2_finish_fault()",
        )
        try:
            await copy_failure(e, w1, w2, tickets["r2-fault"], "fault")
        finally:
            await exec_sql(
                e,
                "DROP TRIGGER z_synthetic_r2_finish_fault ON publication_f6.appointment",
            )
            await exec_sql(
                e, "DROP FUNCTION publication_f6.synthetic_r2_finish_fault()"
            )
        await concurrent_and_unknown(e, w1, w2, tickets["r2-concurrent"])
        await spoofed(e, w1, tickets["r2-spoof"])
        await source_drift(e, w1, tickets["r2-source-drift"])
        rt2, poison2, _, switch = runtimes["r2-shorter"]
        old_shape = await snapshot(e, scopes["r2-shorter"])
        switch["short"] = True
        switch["n"] = 0
        assert await rt2.prepare_from_claim(tickets["r2-shorter"]) == "prep_unresolved"
        assert poison2.call_count == 0
        await claim_still_unstarted(e, scopes["r2-shorter"], old_shape)
        restarted, poison3, _, _ = runtime_for(
            w2, plans["r2-shorter"], scopes["r2-shorter"]
        )
        assert (
            await restarted.prepare_from_claim(tickets["r2-shorter"])
            == "prep_unresolved"
            and poison3.call_count == 0
        )
        # Unknown creation ACK model using actual committed nonce discard.
        s = scopes["stale"]
        old_shape = await snapshot(e, s)
        async with w1.connect() as c:
            tx = await c.begin()
            try:
                i = await _reserve_copy_identity(c, s)
                await _begin_attempt(
                    w1, tickets["stale"], datetime.now(UTC) + timedelta(minutes=4), i
                )
            finally:
                await tx.rollback()
        restarted, poison4, _, _ = runtime_for(w2, plans["stale"], s)
        assert (
            await restarted.prepare_from_claim(tickets["stale"]) == "prep_unresolved"
            and poison4.call_count == 0
        )
        assert await restarted.preparation_preflight() == "not_admitted"
        assert (
            await restarted.verify_prepare_claim(tickets["stale"]) == "prep_unresolved"
        )
        assert await restarted.prepare_claim() == ("prep_unresolved", None)
        await claim_still_unstarted(e, s, old_shape)
        assert await r1.quota(e) == 2 + len(selected)
        print(
            "R2_T03_T04_T05_ONE_SHOT_ROLLBACK_DEFERRED_DECODE_AND_FRESH_BOUND_OK",
            flush=True,
        )
        ready = scopes["exact"]
        # Exact owner fixture rollback only; poison full source-byte helper.
        # Direct READY SQL must not call it; pending preflight must.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        """
                    CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2)
                    RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $f$
                    BEGIN RAISE check_violation USING MESSAGE='synthetic original material inaccessible'; END
                    $f$
                """
                    )
                )
                await rejected(_catalog(c, 2))
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                args = "(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
                until = {"current_until": datetime.now(UTC) + timedelta(minutes=4)}
                assert (
                    await c.execute(
                        text("SELECT publication_f6.proof_reuse_ready_r2_v2" + args),
                        ready.params() | until,
                    )
                ).scalar_one() is True
                for probe in ("r2-pending", "r2-sentinel-copy"):
                    save = await c.begin_nested()
                    try:
                        await expect_sqlstate(
                            c.execute(
                                text(
                                    "SELECT publication_f6.preflight_reuse_r2_v2" + args
                                ),
                                scopes[probe].params() | until,
                            ),
                            "23514",
                        )
                    finally:
                        await save.rollback()
            finally:
                await tx.rollback()
        print("R2_T06_READY_INDEPENDENT_FULL_SOURCE_SENTINEL_OK", flush=True)
        # Exact source historical arm drift (not payload TTL) invalidates READY.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                x = await c.execute(
                    text(
                        "UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due)=(:target,:due) AND enabled"
                    ),
                    {"target": ready.target, "due": due},
                )
                assert x.rowcount == 1
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (
                    await c.execute(
                        text("SELECT publication_f6.proof_reuse_ready_r2_v2" + args),
                        ready.params()
                        | {"current_until": datetime.now(UTC) + timedelta(minutes=4)},
                    )
                ).scalar_one() is False
            finally:
                await tx.rollback()
        for statement in (
            "UPDATE publication_f6.appointment SET caption='drift' WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET owner=gen_random_uuid() WHERE (target,due)=(:target,:due)",
        ):
            await rejected(exec_sql(e, statement, scope_params(ready)))
        print("R2_T06_HISTORICAL_ARM_DRIFT_AND_DESTINATION_MUTATION_HOLD", flush=True)
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                    ),
                    scope_params(ready),
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                sql = "SELECT publication_f6.proof_reuse_ready_r2_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
                assert (
                    await c.execute(
                        text(sql),
                        ready.params()
                        | {"current_until": datetime.now(UTC) + timedelta(minutes=4)},
                    )
                ).scalar_one() is False
            finally:
                await tx.rollback()
        rt, poison, _, _ = runtimes["exact"]
        assert await rt.preparation_ready_proof() == "ready_proven"
        await rejected(
            exec_sql(
                e,
                "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)",
                scope_params(ready),
            )
        )
        assert await r1.old_history(e, due) == old
        print("R2_T08_READY_PROOF_RAW_DRIFT_AND_EARLY_EXPIRY_HOLD_OK", flush=True)
        # At actual due every send remains denied even with valid READY.
        await wait_until(e, future + timedelta(seconds=1), 690)
        assert await rt.preparation_ready_proof() == "ready_proven"
        await no_send(e, plans["exact"], rt, poison)
        ev = Evidence(
            "exact", 1, ACCOUNT, "cf_flux_klein", stock["deadline"], True, True, 601
        )
        assert await Queue(e).claim_send(ev) is None
        await rejected(r1.common.legacy_queue()(e).claim_send(ev))
        admin = engine(socket, "catruler_queue_admin")
        try:
            rs = plans["exact"].destination
            assert (
                await scalar(
                    admin,
                    "SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)",
                    dict(
                        approval=r1.uid(909),
                        occurrence=rs.occurrence,
                        target=rs.target,
                        due=rs.due,
                        epoch=rs.epoch,
                        group=rs.group,
                        account=ACCOUNT,
                        sha=rs.source,
                        image=rs.image,
                        config="f" * 64,
                        plan=rs.plan_hash(),
                        deadline=rs.deadline,
                    ),
                )
                is False
            )
        finally:
            await admin.dispose()
        await wait_until(e, stock["deadline"] + timedelta(seconds=1), 75)
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='r2-stock'",
            )
            == "missed"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='r2-stock' AND kind='missed'",
            )
            == 1
        )
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                scope_params(ready),
            )
            == "ready"
        )
        assert await count(e, ready, "event") == 4
        expiry = engine(socket, "catruler_queue_expiry")
        try:
            rs = plans["exact"].destination
            assert (
                await scalar(
                    expiry,
                    "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                    dict(
                        target=rs.target,
                        due=rs.due,
                        prepare=rs.prepare_at,
                        deadline=rs.deadline,
                        plan=rs.plan_hash(),
                        epoch=rs.epoch,
                        occurrence=rs.occurrence,
                    ),
                )
                == "expiry_deferred"
            )
        finally:
            await expiry.dispose()
        assert await rt.preparation_ready_proof() == "not_admitted"
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                    ),
                    scope_params(ready),
                )
                await expect_sqlstate(
                    c.execute(
                        text(
                            "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)"
                        ),
                        scope_params(ready),
                    ),
                    "23514",
                )
            finally:
                await tx.rollback()
        for plan in plans.values():
            for table in (
                "generation_item",
                "caption_attempt",
                "generation_diagnostic",
                "vk_run",
                "vk_item",
                "vk_intent",
                "expiry_audit",
            ):
                assert await count(e, plan.destination, table) == 0
        assert await r1.old_history(e, due) == old and await r1.quota(e) == 2 + len(
            selected
        )
        print(
            "R2_T07_REAL_ELAPSED_READY_SWEEP_NO_SEND_NO_AUDIT_ZERO_FAKE_LEDGER_OK",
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
                assert await r1.catalog_counter(e) == acl_before
                print("R2_T01_NAMESPACE_EXACT_COUNTER_RESTORED", flush=True)
        finally:
            await e.dispose()


async def r1_catalog_only(socket):
    e = engine(socket)
    try:
        async with e.begin() as c:
            await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
            await _catalog(c, 1)
        print("R2_T01_EXPLICIT_R1_CATALOG_CONTRACT_OK", flush=True)
    finally:
        await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 3 and sys.argv[1] == "r1-catalog":
        with r1.common.exact_socket_fence(sys.argv[2]):
            asyncio.run(r1_catalog_only(sys.argv[2]))
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        with r1.common.exact_socket_fence(sys.argv[2]):
            asyncio.run(exercise(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    else:
        raise SystemExit(2)
