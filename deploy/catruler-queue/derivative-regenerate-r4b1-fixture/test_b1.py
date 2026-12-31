"""Exact B1 synthetic DB protocol; no provider/wire/READY or actual output."""

# ruff: noqa: E402
import asyncio
import copy
import hashlib
import importlib.util
import json
import pickle
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

import app.publication_queue.derivative_regenerate_r4b1 as b1
from app.publication_queue.derivative_admission import materialize_derivative_v2
from app.publication_queue.derivative_regenerate_r4a import (
    _catalog,
    claim_regeneration_r4a,
    reconcile_regeneration_r4a,
    seal_regeneration_scope_r4a,
    verify_regeneration_r4a,
)
from app.publication_queue.derivative_regenerate_r4b1 import (
    SyntheticB1RestrictionsV4,
    _claim_params,
    begin_and_start_regeneration_b1,
    claim_regeneration_b1,
    fence_regeneration_b1,
    report_regeneration_b1,
    reserve_regeneration_b1,
)
from app.publication_queue.domain import Claim, Evidence
from app.publication_queue.repository import Queue

spec = importlib.util.spec_from_file_location(
    "r4a_fixture", D.parent / "derivative-regenerate-r4a-fixture/test_r4a.py"
)
r4a = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r4a)
r1 = r4a.r1
common = r4a.common
NAMES = r4a.NAMES + (
    "fence-lost",
    "bad-xid",
    "race",
    "drift",
    "reserve-fault",
    "attempt-elapsed",
    "reserve-elapsed",
    "fence-elapsed",
    "fence-fault",
)
r4a.NAMES = r1.NAMES = common.NAMES = NAMES
ACCOUNT = r4a.ACCOUNT
uid = r4a.uid
engine = r4a.engine
scalar = r4a.scalar
exec_sql = r4a.exec_sql
rejected = r4a.rejected
wait_until = r4a.wait_until
old_history = r4a.old_history
catalog_counter = r4a.catalog_counter
quota = r4a.quota
expect_sqlstate = r4a.expect_sqlstate
authority = r4a.authority
ARCHIVE = r4a.ARCHIVE
TREE = r4a.TREE

TABLES = (
    "regeneration_prepare_attempt_v4",
    "regeneration_start_witness_v4",
    "regeneration_reservation_v4",
    "regeneration_dispatch_admission_v4",
)
ARGS = ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:owner,:claim_at,:lease,:claim_deployment_until,:day,:used"
LIMITS = ":deployment_until,:free_until,:billing_until"
BEGIN = (
    "SELECT publication_f6.begin_regeneration_prepare_b1_v4("
    + ARGS
    + ","
    + LIMITS
    + ",:pid,:xid,:backend_start)"
)
START = (
    "SELECT publication_f6.start_regeneration_prepare_b1_v4("
    + ARGS
    + ","
    + LIMITS
    + ",:attempt_nonce)"
)
RESERVE = (
    "SELECT publication_f6.reserve_regeneration_caption_b1_v4("
    + ARGS
    + ","
    + LIMITS
    + ",:attempt_nonce,:start_id,:ordinal)"
)
FENCE = (
    "SELECT publication_f6.fence_regeneration_dispatch_b1_v4("
    + ARGS
    + ","
    + LIMITS
    + ",:attempt_nonce,:start_id,:reservation_nonce,:ordinal)"
)
REPORT = "SELECT * FROM publication_f6.report_regeneration_b1_v4(" + ARGS + ")"
HOLD = ("regeneration_b1_hold", None)


def compact(v):
    return hashlib.sha256(
        json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


async def now(e):
    return (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)


def params(ticket, limits=None):
    p = _claim_params(ticket)
    if limits is not None:
        p |= limits.params()
    return p


async def restrict(e, secs=90):
    until = await now(e) + timedelta(seconds=secs)
    return SyntheticB1RestrictionsV4(until, until, until)


async def identity(c):
    row = (
        await c.execute(
            text(
                "SELECT pg_backend_pid(),pg_current_xact_id()::text,backend_start,current_user,session_user FROM pg_stat_activity WHERE pid=pg_backend_pid()"
            )
        )
    ).one()
    assert row[3:] == ("catruler_queue_worker", "catruler_queue_worker")
    return dict(pid=row[0], xid=row[1], backend_start=row[2])


async def query_scalar(c, sql, p):
    return (await c.execute(text(sql), p)).scalar_one()


async def counts(e, ticket):
    s = ticket.scope
    names = TABLES + (
        "generation_item",
        "caption_attempt",
        "event",
        "generation_diagnostic",
        "vk_run",
        "vk_item",
        "vk_intent",
        "expiry_audit",
    )
    return tuple(
        [
            await scalar(
                e,
                f"SELECT count(*) FROM publication_f6.{table} WHERE (target,due)=(:target,:due)",
                {"target": s.target, "due": s.due},
            )
            for table in names
        ]
    )


async def start_state(e, ticket):
    s = ticket.scope
    async with e.connect() as c:
        return (
            await c.execute(
                text(
                    "SELECT state,prepare_started,owner,lease_until,prep_attempts,caption IS NULL,frames IS NULL,post_id IS NULL FROM publication_f6.appointment WHERE (target,due)=(:target,:due)"
                ),
                {"target": s.target, "due": s.due},
            )
        ).one()


async def durable(e, ticket):
    # Full synthetic row hash, no raw prompt or nonce output.
    s = ticket.scope
    queries = [
        "SELECT to_jsonb(x) k FROM publication_f6."
        + t
        + " x WHERE (target,due)=(:target,:due)"
        for t in TABLES
        + ("generation_item", "caption_attempt", "event", "appointment", "expiry_audit")
    ]
    return await scalar(
        e,
        "SELECT encode(sha256(convert_to(jsonb_agg(k ORDER BY k::text)::text,'UTF8')),'hex') FROM ("
        + " UNION ALL ".join(queries)
        + ") x",
        {"target": s.target, "due": s.due},
    )


async def inspect_plan(e, ticket, authority_proof, stage):
    s = ticket.scope
    a = authority_proof.policy_approval
    old_prompts = r4a.archived(authority_proof.derivative.original.due)[1]
    item_hashes = []
    for i in range(5):
        item = (
            ["text", "cf_glm_flash", "@cf/zai-org/glm-4.7-flash", None]
            if i == 0
            else [
                "image",
                "cf_flux_klein",
                "@cf/black-forest-labs/flux-2-klein-4b",
                a.seeds[i - 1],
            ]
        )
        item_hashes.append(
            compact(
                [
                    "catruler-derivative-regeneration-item-v4",
                    4,
                    a.new_recipe_sha,
                    str(s.occurrence),
                    s.plan_hash,
                    i,
                    a.prompt_sha[i],
                    ACCOUNT,
                    item,
                ]
            )
        )
    profile = compact(
        [
            "catruler-derivative-regeneration-direct-caption-v4",
            4,
            a.new_recipe_sha,
            str(s.occurrence),
            s.plan_hash,
            0,
            ACCOUNT,
            "cloudflare",
            "cf_glm_flash",
            "@cf/zai-org/glm-4.7-flash",
            "no_fallback",
        ]
    )
    async with e.connect() as c:
        p = {"target": s.target, "due": s.due}
        rows = (
            await c.execute(
                text(
                    "SELECT ordinal,recipe_hash,account,prompt,route,model,seed,status,reserved_at,utc_day,reserved_owner,payload IS NULL,payload_hash IS NULL FROM publication_f6.generation_item WHERE (target,due)=(:target,:due) ORDER BY ordinal"
                ),
                p,
            )
        ).all()
        assert len(rows) == 5
        for i, row in enumerate(rows):
            assert row[:7] == (
                i,
                item_hashes[i],
                ACCOUNT,
                old_prompts[i],
                "cf_glm_flash" if i == 0 else "cf_flux_klein",
                (
                    "@cf/zai-org/glm-4.7-flash"
                    if i == 0
                    else "@cf/black-forest-labs/flux-2-klein-4b"
                ),
                None if i == 0 else a.seeds[i - 1],
            )
            assert row[-2:] == (True, True)
            if i == 0 and stage in ("reserved", "fenced"):
                assert (
                    row.status == "reserved"
                    and UUID(str(row.reserved_owner)) == ticket.owner
                    and row.utc_day == row.reserved_at.astimezone(UTC).date()
                )
            else:
                assert row.status == "planned" and row[8:11] == (None, None, None)
        caption = (
            await c.execute(
                text(
                    "SELECT rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,reserved_at,valid_until,state,atomic_rank0,handler_entered,http_status,finished_at FROM publication_f6.caption_attempt WHERE (target,due)=(:target,:due)"
                ),
                p,
            )
        ).one_or_none()
        if stage == "started":
            assert caption is None
        else:
            assert caption[:7] == (
                0,
                profile,
                item_hashes[0],
                "cf_glm_flash",
                "cloudflare",
                ACCOUNT,
                "@cf/zai-org/glm-4.7-flash",
            )
            assert (
                UUID(str(caption.owner)) == ticket.owner
                and caption.reserved_at == rows[0].reserved_at
                and caption.state == "reserved"
                and caption.atomic_rank0 is True
                and caption[-3:] == (None, None, None)
            )
        f = (
            await c.execute(
                text(
                    "SELECT status,ordinal,item_hash,profile_hash FROM publication_f6.regeneration_dispatch_admission_v4 WHERE (target,due)=(:target,:due)"
                ),
                p,
            )
        ).one_or_none()
        assert (
            f == ("fixture_only_fenced", 0, item_hashes[0], profile)
            if stage == "fenced"
            else f is None
        )
    assert (await start_state(e, ticket))[:2] == ("preparing", True)
    assert (await counts(e, ticket))[6:] == (3, 0, 0, 0, 0, 0)


async def new_attempt(w, conn, ticket, limits, *, override=None):
    ident = await identity(conn)
    if override is not None:
        ident |= override
    async with w.begin() as creator:
        value = await query_scalar(creator, BEGIN, params(ticket, limits) | ident)
        return UUID(str(value)) if value is not None else None


async def actual_start(conn, ticket, limits, nonce):
    value = await query_scalar(
        conn, START, params(ticket, limits) | dict(attempt_nonce=nonce)
    )
    return UUID(str(value)) if value is not None else None


async def expected_deferred(call):
    try:
        await call
    except DBAPIError as err:
        assert getattr(
            err.orig, "sqlstate", None
        ) == "23514" and "B1 deferred stage HOLD" in str(err.orig)
    else:
        raise AssertionError("deferred stage unexpectedly accepted")


async def no_db(engine, call):
    with patch.object(
        type(engine), "begin", side_effect=AssertionError("unexpected DB begin")
    ) as db:
        assert await call == HOLD and db.call_count == 0


async def exercise(socket, due):
    e = engine(socket)
    w = w2 = None
    granted = False
    acl_before = None
    try:
        common.golden()
        await wait_until(e, due + timedelta(seconds=31), 45)
        old = await old_history(e, due)
        await exec_sql(
            e,
            "UPDATE publication_f6.free_policy SET daily_prep_limit=40 WHERE account=:a",
            {"a": ACCOUNT},
        )
        original_quota = await quota(e)
        future = await now(e) + timedelta(minutes=11)
        scopes = {}
        proofs = {}
        plans = {}
        # Existing canonical plus extra exact synthetic targets. Each actual claim
        # consumes its own one R4A prep debit; B1 cannot add a debit.
        for n in (1, 2, 6, 7, 8, 10, 12, 13, 14, 15, 16, 17, 18, 19, 20):
            orig = r4a.original(due, n)
            plan, proof = await r4a.make_request(e, orig, "regenerate", n, future)
            a = await r4a.adjunct(e, proof, n)
            assert (
                await materialize_derivative_v2(e, plan, authority(proof))
                == "materialized_dormant"
            )
            if n == 1:
                await rejected(seal_regeneration_scope_r4a(e, plan, authority(a)))
                await rejected(
                    seal_regeneration_scope_r4a(
                        e, plan, authority(a), catalog_version="unknown"
                    )
                )
                await rejected(
                    seal_regeneration_scope_r4a(
                        e, plan, authority(a), catalog_version=None
                    )
                )
            scope = await seal_regeneration_scope_r4a(
                e, plan, authority(a), catalog_version="r4b1"
            )
            scopes[orig.target] = scope
            proofs[orig.target] = a
            plans[orig.target] = plan
            await r1.no_runtime(e, plan)
        assert await quota(e) == original_quota and await old_history(e, due) == old
        print("C02_FRESH_B1_SCOPE_EXPLICIT_CATALOG_DEFAULT_DENIED", flush=True)
        # Exact ordinary stock path is separate from B1 target and quota.
        stock_due = future
        stock_account = "e" * 32
        stock = dict(
            target="b1-stock",
            due=stock_due,
            prepare=stock_due - timedelta(minutes=10),
            deadline=stock_due + timedelta(minutes=1),
        )
        async with e.begin() as c:
            await c.execute(
                text("INSERT INTO publication_f6.free_policy VALUES(:account,3)"),
                {"account": stock_account},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('b1-stock',1,true,true,true,:account,'cf_flux_klein',990)"
                ),
                {"account": stock_account},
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
        acl_before = await catalog_counter(e)
        await exec_sql(
            e, "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker"
        )
        granted = True
        after = await catalog_counter(e)
        removed = list((acl_before - after).elements())
        added = list((after - acl_before).elements())
        assert len(removed) == len(added) == 1
        x, y = json.loads(removed[0]), json.loads(added[0])
        assert (
            x[:3] == y[:3] == ["schema", "publication_f6", "cancellation_fixture_owner"]
            and y[3]
            == x[3][:-1] + ",catruler_queue_worker=U/cancellation_fixture_owner}"
        )
        print("C01_EXACT_FIXTURE_NAMESPACE_ONLY", flush=True)
        w = engine(socket, "catruler_queue_worker")
        w2 = engine(socket, "catruler_queue_worker")
        await wait_until(e, stock["prepare"] + timedelta(seconds=1), 120)
        pre_claim = await now(e) + timedelta(seconds=145)
        assert await claim_regeneration_r4a(w, scopes["exact"], pre_claim) == (
            "regeneration_hold",
            None,
        )
        assert await claim_regeneration_r4a(
            w, scopes["exact"], pre_claim, catalog_version="wrong"
        ) == ("regeneration_hold", None)
        ev = Evidence(
            "exact", 1, ACCOUNT, "cf_flux_klein", stock["due"], True, True, 601
        )
        assert await Queue(e).claim_prep(ev, lease=timedelta(seconds=30)) is None
        await rejected(
            common.legacy_queue()(e).claim_prep(ev, lease=timedelta(seconds=30))
        )
        tickets = {}
        caps = {}
        limits = SyntheticB1RestrictionsV4(pre_claim, pre_claim, pre_claim)
        for key, scope in scopes.items():
            if key == "bad-pixels":
                # Simulated lost known claim ACK: deliberately discard direct
                # claim result, read-only reconciliation cannot mint authority.
                assert (
                    await claim_regeneration_r4a(
                        w, scope, pre_claim, catalog_version="r4b1"
                    )
                )[0] == "regen-prep-claimed-r4a"
                result, ticket = await reconcile_regeneration_r4a(
                    w, scope, catalog_version="r4b1"
                )
                assert result == "regen-prep-current-r4a" and ticket is not None
                await no_db(w, begin_and_start_regeneration_b1(w, ticket, limits))
            else:
                result, cap = await claim_regeneration_b1(w, scope, limits)
                assert result == "regen-prep-claimed-r4a" and cap is not None
                caps[key] = cap
                ticket = cap.claim
            assert await verify_regeneration_r4a(w, ticket, catalog_version="r4b1")
            tickets[key] = ticket
        debit = original_quota + len(tickets)
        assert await quota(e) == debit
        print(
            "C02_SCOPED_ACTUAL_R4A_CLAIMS_ONE_DEBIT_EACH_KNOWN_CLAIM_CAP_ONLY",
            flush=True,
        )
        # Private identity capability cannot be copied or serialized, no generic
        # ticket conversion even with exact valid metadata.
        for clone in (copy.copy, copy.deepcopy, pickle.dumps):
            try:
                clone(caps["exact"])
            except TypeError:
                pass
            else:
                raise AssertionError("private capability copied or serialized")
        exact = tickets["exact"]
        await no_db(w, begin_and_start_regeneration_b1(w, exact, limits))
        await no_db(
            w,
            begin_and_start_regeneration_b1(w, replace(exact, owner=uid(999)), limits),
        )
        await no_db(e, begin_and_start_regeneration_b1(e, caps["exact"], limits))
        # Preexisting current target drift prevents creator even with valid ticket.
        drift = tickets["drift"]
        await exec_sql(
            e, "UPDATE publication_f6.target SET armed=false WHERE name='drift'"
        )
        try:
            assert (
                await begin_and_start_regeneration_b1(w, caps["drift"], limits) == HOLD
            )
        finally:
            await exec_sql(
                e, "UPDATE publication_f6.target SET armed=true WHERE name='drift'"
            )
        await no_db(w, begin_and_start_regeneration_b1(w, caps["drift"], limits))
        assert (await counts(e, drift))[:4] == (0, 0, 0, 0)
        # Actual narrow definer invalid finite role/scope/timestamps before attempt.
        async with w.connect() as c:
            tx = await c.begin()
            try:
                ident = await identity(c)
                for field in (":deployment_until", ":free_until", ":billing_until"):
                    for expr in (
                        "NULL::timestamptz",
                        "'infinity'::timestamptz",
                        "'-infinity'::timestamptz",
                        "clock_timestamp()",
                        "clock_timestamp()+interval '6 minutes'",
                    ):
                        async with w.begin() as creator:
                            assert (
                                await query_scalar(
                                    creator,
                                    BEGIN.replace(field, expr),
                                    params(exact, limits) | ident,
                                )
                                is None
                            )
                async with w.begin() as creator:
                    assert (
                        await query_scalar(
                            creator,
                            BEGIN,
                            params(exact, limits) | ident | dict(owner=uid(999)),
                        )
                        is None
                    )
                    assert (
                        await query_scalar(
                            creator,
                            BEGIN,
                            params(exact, limits) | ident | dict(digest="0" * 64),
                        )
                        is None
                    )
                async with e.begin() as creator:
                    assert (
                        await query_scalar(
                            creator, BEGIN, params(exact, limits) | ident
                        )
                        is None
                    )
            finally:
                await tx.rollback()
        assert (await counts(e, exact))[:4] == (0, 0, 0, 0)
        print("C02_INVALID_ROLE_SCOPE_TIME_PREEXISTING_DRIFT_NO_ATTEMPT", flush=True)
        # Creator unlocked metadata read must not wait on source row lock.
        # Then concurrent drift burns own attempt but locked start HOLDs.
        async with e.connect() as locked, w.connect() as c:
            lt = await locked.begin()
            tx = await c.begin()
            try:
                await locked.execute(
                    text(
                        "SELECT ordinal FROM publication_f6.generation_item WHERE target='drift' AND due=:due ORDER BY ordinal FOR UPDATE NOWAIT"
                    ),
                    {"due": due},
                )
                nonce = await new_attempt(w, c, drift, limits)
                assert nonce is not None
                await lt.rollback()
                await exec_sql(
                    e, "UPDATE publication_f6.target SET armed=false WHERE name='drift'"
                )
                try:
                    assert await actual_start(c, drift, limits, nonce) is None
                finally:
                    await tx.rollback()
                    await exec_sql(
                        e,
                        "UPDATE publication_f6.target SET armed=true WHERE name='drift'",
                    )
            finally:
                if lt.is_active:
                    await lt.rollback()
                if tx.is_active:
                    await tx.rollback()
        assert (await counts(e, drift))[:7] == (1, 0, 0, 0, 0, 0, 2)
        assert await report_regeneration_b1(w, drift) == (
            "attempt_fenced_db_only",
            True,
        )
        assert await begin_and_start_regeneration_b1(w, caps["drift"], limits) == HOLD
        print(
            "C03_UNLOCKED_CREATOR_SOURCE_ROW_LOCK_AND_POST_FENCE_DRIFT_HOLD", flush=True
        )
        # Lost begin ACK: discard committed private nonce; report cannot mint it.
        lost = tickets["bad-pixels"]
        async with w.connect() as c:
            tx = await c.begin()
            try:
                assert await new_attempt(w, c, lost, limits) is not None
            finally:
                await tx.rollback()
        assert await report_regeneration_b1(w, lost) == ("attempt_fenced_db_only", True)
        await no_db(w, begin_and_start_regeneration_b1(w, lost, limits))
        assert (await counts(e, lost))[:7] == (1, 0, 0, 0, 0, 0, 2)
        # Forged inactive PID restriction can only burn this one exact claim.
        forged = tickets["bad-xid"]
        async with w.connect() as c:
            tx = await c.begin()
            try:
                actual = await identity(c)
                nonce = await new_attempt(
                    w, c, forged, limits, override={"pid": actual["pid"] + 100000}
                )
                assert (
                    nonce is not None
                    and await actual_start(c, forged, limits, nonce) is None
                )
            finally:
                await tx.rollback()
        assert await begin_and_start_regeneration_b1(
            w, caps["bad-xid"], limits
        ) == HOLD and (await counts(e, forged))[:7] == (1, 0, 0, 0, 0, 0, 2)
        # Two actual independent creators overlap on unique attempt; no source/target locks
        # until exact winner's original start transaction. Distinct pids/xids.
        raced = tickets["race"]
        async with (
            w.connect() as c1,
            w2.connect() as c2,
            w.connect() as a1,
            w2.connect() as a2,
        ):
            t1 = await c1.begin()
            t2 = await c2.begin()
            at1 = await a1.begin()
            at2 = await a2.begin()
            try:
                one = await identity(c1)
                two = await identity(c2)
                assert one["pid"] != two["pid"] and one["xid"] != two["xid"]
                pids = (
                    await a1.execute(text("SELECT pg_backend_pid()"))
                ).scalar_one(), (
                    await a2.execute(text("SELECT pg_backend_pid()"))
                ).scalar_one()
                assert len(set((one["pid"], two["pid"], *pids))) == 4
                nonce = await query_scalar(a1, BEGIN, params(raced, limits) | one)
                assert nonce is not None
                try:
                    await query_scalar(a2, BEGIN, params(raced, limits) | two)
                except DBAPIError as err:
                    assert getattr(err.orig, "sqlstate", None) == "55P03"
                else:
                    raise AssertionError("actual unique attempt contention absent")
                await at2.rollback()
                await at1.commit()
                # Explicit wrong nonce and wrong backend produce no start; exact
                # known nonce on actual reserved original xid succeeds once.
                assert await actual_start(c2, raced, limits, UUID(str(nonce))) is None
                await t2.rollback()
                assert await actual_start(c1, raced, limits, uid(999)) is None
                start_id = await actual_start(c1, raced, limits, UUID(str(nonce)))
                assert start_id is not None
                await t1.commit()
                # Discard start ACK, report metadata only; no restart.
            finally:
                for c in (a2, a1, c2, c1):
                    await c.rollback()
        assert await report_regeneration_b1(w, raced) == ("started_db_only", True)
        assert await begin_and_start_regeneration_b1(w, caps["race"], limits) == HOLD
        await inspect_plan(e, raced, proofs["race"], "started")
        print(
            "C03_ACTUAL_DISTINCT_UNIQUE_CREATOR_CONFLICT_WRONG_NONCE_BACKEND_LOST_ACK",
            flush=True,
        )
        # Actual new deferred start trigger immediate failure before start effects;
        # committed attempt persists and retained nonce same backend/new xid or
        # new backend is useless. No retry through same valid original attempt.
        fail = tickets["fault"]
        async with w.connect() as c:
            tx = await c.begin()
            ident = await identity(c)
            nonce = await new_attempt(w, c, fail, limits)
            assert nonce is not None
            try:
                await c.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                await expected_deferred(actual_start(c, fail, limits, nonce))
            finally:
                await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()
            tx = await c.begin()
            try:
                new = await identity(c)
                assert new["pid"] == ident["pid"] and new["xid"] != ident["xid"]
                assert await actual_start(c, fail, limits, nonce) is None
            finally:
                await c.rollback()
        async with w2.connect() as c:
            tx = await c.begin()
            try:
                assert await actual_start(c, fail, limits, nonce) is None
            finally:
                await c.rollback()
        assert (await counts(e, fail))[:7] == (1, 0, 0, 0, 0, 0, 2)
        # Real bound expires before actual deferred COMMIT. Retain attempt only.
        stale = tickets["stale"]
        async with w.connect() as c:
            tx = await c.begin()
            try:
                nonce = await new_attempt(w, c, stale, limits)
                assert nonce is not None
                short = await restrict(e, 4)
                assert await actual_start(c, stale, short, nonce) is not None
                await wait_until(
                    e, short.deployment_until + timedelta(milliseconds=100), 8
                )
                await expected_deferred(tx.commit())
            finally:
                await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()
            tx = await c.begin()
            try:
                assert await actual_start(c, stale, limits, nonce) is None
            finally:
                await c.rollback()
        assert (await counts(e, stale))[:7] == (1, 0, 0, 0, 0, 0, 2)
        assert await quota(e) == debit
        expired = tickets["attempt-elapsed"]
        async with w.connect() as c:
            tx = await c.begin()
            try:
                ident = await identity(c)
                short = await restrict(e, 4)
                nonce = await new_attempt(w, c, expired, short)
                assert nonce is not None
                await wait_until(
                    e, short.deployment_until + timedelta(milliseconds=100), 8
                )
                assert (
                    await identity(c) == ident
                    and await actual_start(c, expired, limits, nonce) is None
                )
            finally:
                await c.rollback()
        assert (await counts(e, expired))[:7] == (1, 0, 0, 0, 0, 0, 2)
        assert await report_regeneration_b1(w, expired) == (
            "attempt_fenced_db_only",
            False,
        )
        assert await quota(e) == debit
        print("C03_ACTUAL_SAME_START_XID_AFTER_ATTEMPT_EXPIRY_HOLD", flush=True)
        print(
            "C03_ACTUAL_DEFERRED_IMMEDIATE_ELAPSED_COMMIT_NO_REPLAY_SINGLE_DEBIT",
            flush=True,
        )
        # Known typed wrapper start and exact independent item/profile oracle.
        result, started = await begin_and_start_regeneration_b1(
            w, caps["exact"], limits
        )
        assert result == "started_db_only" and started is not None
        await inspect_plan(e, exact, proofs["exact"], "started")
        assert str(started.attempt_nonce) not in repr(started)
        for i in range(1, 5):
            assert await reserve_regeneration_b1(w, started, limits, ordinal=i) == HOLD
            async with w.begin() as c:
                assert (
                    await query_scalar(
                        c,
                        RESERVE,
                        params(exact, limits)
                        | dict(
                            attempt_nonce=started.attempt_nonce,
                            start_id=started.start_id,
                            ordinal=i,
                        ),
                    )
                    is None
                )
        async with w.begin() as c:
            assert (
                await query_scalar(
                    c,
                    RESERVE,
                    params(exact, limits)
                    | dict(
                        attempt_nonce=uid(999), start_id=started.start_id, ordinal=0
                    ),
                )
                is None
            )
            assert (
                await query_scalar(
                    c,
                    RESERVE,
                    params(exact, limits)
                    | dict(
                        attempt_nonce=started.attempt_nonce,
                        start_id=uid(999),
                        ordinal=0,
                    ),
                )
                is None
            )
        # Stock generation item immutable recipe metadata mutation denies even owner;
        # separately demonstrate raw planned→reserved child poison detectable HOLD,
        # rollback it and prove pristine original state. No fake READY row.
        for col, val in (
            ("route", "'wrong'"),
            ("account", "'wrong'"),
            ("seed", "1"),
            ("recipe_hash", "repeat('0',64)"),
        ):
            await expect_sqlstate(
                exec_sql(
                    e,
                    f"UPDATE publication_f6.generation_item SET {col}={val} WHERE target='exact' AND due=:due AND ordinal=1",
                    {"due": future},
                ),
                "23514",
            )
        before = await durable(e, exact)
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "UPDATE publication_f6.generation_item SET status='reserved',reserved_at=clock_timestamp(),utc_day=current_date,reserved_owner=:owner WHERE target='exact' AND due=:due AND ordinal=1"
                    ),
                    {"due": future, "owner": exact.owner},
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (await c.execute(text(REPORT), params(exact))).one() == (
                    "drift_hold",
                    False,
                )
                assert (
                    await query_scalar(
                        c,
                        RESERVE,
                        params(exact, limits)
                        | dict(
                            attempt_nonce=started.attempt_nonce,
                            start_id=started.start_id,
                            ordinal=0,
                        ),
                    )
                    is None
                )
            finally:
                await c.rollback()
        assert await durable(e, exact) == before
        # Reserve using actual non-UTC session to prove explicit DB UTC-day (not a
        # simulated midnight). Known ACK nonce converted, never reported/logged.
        async with w.connect() as c:
            tx = await c.begin()
            try:
                utc_hour = await query_scalar(
                    c,
                    "SELECT extract(hour FROM clock_timestamp() AT TIME ZONE 'UTC')",
                    {},
                )
                await c.execute(
                    text(
                        "SET LOCAL timezone='"
                        + ("Pacific/Kiritimati" if utc_hour >= 10 else "Etc/GMT+12")
                        + "'"
                    )
                )
                day = (
                    await c.execute(
                        text(
                            "SELECT current_date,(clock_timestamp() AT TIME ZONE 'UTC')::date"
                        )
                    )
                ).one()
                assert day[0] != day[1]
                rn = await query_scalar(
                    c,
                    RESERVE,
                    params(exact, limits)
                    | dict(
                        attempt_nonce=started.attempt_nonce,
                        start_id=started.start_id,
                        ordinal=0,
                    ),
                )
                assert rn is not None
                await tx.commit()
            finally:
                await c.rollback()
        await inspect_plan(e, exact, proofs["exact"], "reserved")
        assert (
            await scalar(
                e,
                "SELECT utc_day FROM publication_f6.regeneration_reservation_v4 WHERE target='exact' AND due=:due",
                {"due": future},
            )
            == day[1]
        )
        # Known wrapper can't reserve twice from same start. Direct wrong nonce
        # and wrong ordinal cannot create a fixture-only fence.
        assert await reserve_regeneration_b1(w, started, limits) == HOLD
        p = params(exact, limits) | dict(
            attempt_nonce=started.attempt_nonce,
            start_id=started.start_id,
            reservation_nonce=UUID(str(rn)),
            ordinal=0,
        )
        async with w.begin() as c:
            assert (
                await query_scalar(c, FENCE, p | dict(reservation_nonce=uid(998)))
                is None
            )
            assert (
                await query_scalar(c, FENCE, p | dict(attempt_nonce=uid(998))) is None
            )
            assert await query_scalar(c, FENCE, p | dict(ordinal=1)) is None
            fid = await query_scalar(c, FENCE, p)
            assert fid is not None
        # Exact positive fixture fence commits, but returned value has no provider
        # consumer; simulated lost ACK use read-only report and no repeat.
        assert await report_regeneration_b1(w, exact) == ("fixture_only_fenced", True)
        async with w.begin() as c:
            assert await query_scalar(c, FENCE, p) is None
        await inspect_plan(e, exact, proofs["exact"], "fenced")
        print(
            "C04_ATOMIC_RANK0_UTC_INDEPENDENT_ITEM_PROFILE_PREFIX_NEGATIVES", flush=True
        )
        # Actual typed known ACK all stages in another exact claim; receipt
        # non-executable and carries no nonce. No duplicate reservation/fence.
        full = tickets["fence-lost"]
        status, st = await begin_and_start_regeneration_b1(
            w, caps["fence-lost"], limits
        )
        assert status == "started_db_only"
        status, res = await reserve_regeneration_b1(w, st, limits)
        assert status == "reserved_db_only" and str(res.reservation_nonce) not in repr(
            res
        )
        status, receipt = await fence_regeneration_b1(w, res, limits)
        assert (
            status == "fixture_only_fenced"
            and receipt.status == status
            and not hasattr(receipt, "reservation_nonce")
            and not hasattr(receipt, "attempt_nonce")
        )
        assert (
            await fence_regeneration_b1(w, res, limits) == HOLD
            and await reserve_regeneration_b1(w, st, limits) == HOLD
        )
        await inspect_plan(e, full, proofs["fence-lost"], "fenced")
        # Lost reservation ACK; stage persists, readback cannot produce nonce.
        cap = tickets["cap"]
        status, st = await begin_and_start_regeneration_b1(w, caps["cap"], limits)
        assert status == "started_db_only"
        async with w.begin() as c:
            assert (
                await query_scalar(
                    c,
                    RESERVE,
                    params(cap, limits)
                    | dict(
                        attempt_nonce=st.attempt_nonce, start_id=st.start_id, ordinal=0
                    ),
                )
                is not None
            )
        assert await report_regeneration_b1(w, cap) == ("reserved_db_only", True)
        assert await reserve_regeneration_b1(w, st, limits) == HOLD
        assert (
            await fence_regeneration_b1(w, ("reserved_db_only", True), limits) == HOLD
        )
        await inspect_plan(e, cap, proofs["cap"], "reserved")
        # Actual wrapper deferred atomic reservation failure: inject only
        # SET CONSTRAINTS before actual narrow SQL, assert actual 23514, consumed
        # private receipt cannot reach DB again even after known rollback.
        rf = tickets["reserve-fault"]
        status, st = await begin_and_start_regeneration_b1(
            w, caps["reserve-fault"], limits
        )
        assert status == "started_db_only"
        original_call = b1._call
        errors = []

        async def reservation_fault(c, name, args, p):
            assert name == "reserve_regeneration_caption_b1_v4"
            await c.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
            try:
                return await original_call(c, name, args, p)
            except DBAPIError as err:
                errors.append(
                    (
                        getattr(err.orig, "sqlstate", None),
                        "B1 deferred stage HOLD" in str(err.orig),
                    )
                )
                raise

        with patch.object(b1, "_call", reservation_fault):
            assert await reserve_regeneration_b1(w, st, limits) == HOLD
        assert errors == [("23514", True)]
        await no_db(w, reserve_regeneration_b1(w, st, limits))
        await inspect_plan(e, rf, proofs["reserve-fault"], "started")
        assert (await counts(e, rf))[:7] == (1, 1, 0, 0, 5, 0, 3)
        # Actual reservation bound expires before default deferred COMMIT.
        re = tickets["reserve-elapsed"]
        status, st = await begin_and_start_regeneration_b1(
            w, caps["reserve-elapsed"], limits
        )
        assert status == "started_db_only"
        async with w.connect() as c:
            tx = await c.begin()
            try:
                short = await restrict(e, 4)
                assert (
                    await query_scalar(
                        c,
                        RESERVE,
                        params(re, short)
                        | dict(
                            attempt_nonce=st.attempt_nonce,
                            start_id=st.start_id,
                            ordinal=0,
                        ),
                    )
                    is not None
                )
                await wait_until(
                    e, short.deployment_until + timedelta(milliseconds=100), 8
                )
                await expected_deferred(tx.commit())
            finally:
                await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()
        assert (await counts(e, re))[:7] == (1, 1, 0, 0, 5, 0, 3)
        await inspect_plan(e, re, proofs["reserve-elapsed"], "started")
        print("C04_ACTUAL_RESERVATION_ELAPSED_DEFERRED_COMMIT_ROLLBACK", flush=True)
        # Separate actual fence deferred COMMIT expiry, upstream known reservation
        # remains exact. No retry through same direct SQL or wrapper.
        fe = tickets["fence-elapsed"]
        status, st = await begin_and_start_regeneration_b1(
            w, caps["fence-elapsed"], limits
        )
        assert status == "started_db_only"
        status, res = await reserve_regeneration_b1(w, st, limits)
        assert status == "reserved_db_only"
        before = await durable(e, fe)
        async with w.connect() as c:
            tx = await c.begin()
            try:
                short = await restrict(e, 4)
                assert (
                    await query_scalar(
                        c,
                        FENCE,
                        params(fe, short)
                        | dict(
                            attempt_nonce=st.attempt_nonce,
                            start_id=st.start_id,
                            reservation_nonce=res.reservation_nonce,
                            ordinal=0,
                        ),
                    )
                    is not None
                )
                await wait_until(
                    e, short.deployment_until + timedelta(milliseconds=100), 8
                )
                await expected_deferred(tx.commit())
            finally:
                await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()
        assert await durable(e, fe) == before
        await inspect_plan(e, fe, proofs["fence-elapsed"], "reserved")
        # Actual wrapper fence rollback after SQL succeeds but transaction faults;
        # local cap permanently consumed. Direct synthetic SQL retaining nonce
        # could replay rollback, not a hostile-worker guarantee; never retry it.
        ff = tickets["fence-fault"]
        status, st = await begin_and_start_regeneration_b1(
            w, caps["fence-fault"], limits
        )
        assert status == "started_db_only"
        status, res = await reserve_regeneration_b1(w, st, limits)
        assert status == "reserved_db_only"
        before = await durable(e, ff)
        errors = []

        async def fence_fault(c, name, args, p):
            assert name == "fence_regeneration_dispatch_b1_v4"
            assert await original_call(c, name, args, p) is not None
            try:
                await c.execute(text("SELECT 1/0"))
            except DBAPIError as err:
                errors.append(getattr(err.orig, "sqlstate", None))
                raise
            raise AssertionError("synthetic fault unexpectedly succeeded")

        with patch.object(b1, "_call", fence_fault):
            assert await fence_regeneration_b1(w, res, limits) == HOLD
        assert errors == ["22012"] and await durable(e, ff) == before
        await no_db(w, fence_regeneration_b1(w, res, limits))
        await inspect_plan(e, ff, proofs["fence-fault"], "reserved")
        print(
            "C05_ACTUAL_FENCE_ELAPSED_DEFERRED_COMMIT_AND_LOCAL_ONE_SHOT_ROLLBACK",
            flush=True,
        )
        # A separate known started claim left planned; both wrapper and report
        # cannot provide any provider/wire path.
        remap = tickets["remap"]
        status, _ = await begin_and_start_regeneration_b1(w, caps["remap"], limits)
        assert status == "started_db_only"
        await inspect_plan(e, remap, proofs["remap"], "started")
        assert await quota(e) == debit
        print(
            "C05_FIXTURE_ONLY_FENCE_KNOWN_LOST_ACK_PRIVATE_NONCES_ATOMIC_ROLLBACK",
            flush=True,
        )
        # Actual CLI/supervisor reject derivative before provision/fence. Each
        # old R1/R2/R3 exact catalog gate rejects the new B1 composition.
        from app.publication_queue.derivative_reuse_r1 import _catalog as legacy_catalog
        from tools import catruler_queue_run as cli
        from tools import catruler_queue_supervisor as supervisor

        deny = AsyncMock(side_effect=AssertionError("unexpected provisioning"))
        with (
            patch.object(cli, "read_spec", return_value=plans["exact"].destination),
            patch.object(cli, "_diagnostic_sender", return_value=None),
            patch.object(cli, "resolve_runtime", deny),
        ):
            args = SimpleNamespace(
                mode="run-once", spec_fd=3, provision_fd=4, resolver=None, ticks=1
            )
            assert await cli.execute(args) == "not_admitted" and deny.await_count == 0
        with patch.object(
            supervisor,
            "_effect_fence",
            side_effect=AssertionError("unexpected supervisor fence"),
        ):
            assert supervisor.run_tick(plans["exact"].destination) == "not_admitted"
        async with e.connect() as c:
            await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
            for version in (1, 2, 3):
                await rejected(legacy_catalog(c, version=version))
        print("C06_ACTUAL_CLI_SUPERVISOR_LEGACY_CATALOG_HOLD", flush=True)
        # Actual private ACL and old admin/Runtime/generic deny. Existing stock
        # schema catalogue gate cannot be silently reinterpreted as B1.
        for table in (
            "regeneration_scope_v4",
            "regeneration_claim_witness_v4",
        ) + TABLES:
            async with w.connect() as c:
                assert (
                    await query_scalar(
                        c,
                        "SELECT has_table_privilege(current_user,:rel,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE')",
                        {"rel": "publication_f6." + table},
                    )
                    is False
                )
            await expect_sqlstate(
                scalar(w, "SELECT count(*) FROM publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(w, "DELETE FROM publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(w, "TRUNCATE publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(
                    w,
                    "INSERT INTO publication_f6."
                    + table
                    + "(target,due) VALUES(:target,:due)",
                    {"target": "exact", "due": future},
                ),
                "42501",
            )
            await expect_sqlstate(
                exec_sql(
                    w,
                    "UPDATE publication_f6."
                    + table
                    + " SET target=target WHERE (target,due)=(:target,:due)",
                    {"target": "exact", "due": future},
                ),
                "42501",
            )
        await expect_sqlstate(
            scalar(w, "SELECT count(*) FROM publication_f6.generation_item"), "42501"
        )
        await expect_sqlstate(
            scalar(
                w,
                "SELECT count(*) FROM publication_f6.regeneration_archive_meta_v4(:target,:due)",
                {"target": "exact", "due": due},
            ),
            "42501",
        )
        for table in TABLES:
            await expect_sqlstate(
                exec_sql(
                    e,
                    "DELETE FROM publication_f6."
                    + table
                    + " WHERE target='exact' AND due=:due",
                    {"due": future},
                ),
                "23514",
            )
        for key, ticket in tickets.items():
            await r1.no_runtime(e, plans[key])

        d = plans["bad-xid"].destination
        await rejected(
            Queue(e).prep_fence(
                Claim(d.target, d.due, forged.owner, d.epoch, d.group),
                Evidence(
                    d.target,
                    d.epoch,
                    ACCOUNT,
                    "cf_flux_klein",
                    d.deadline,
                    True,
                    True,
                    d.group,
                ),
            )
        )
        d = plans["exact"].destination
        p = dict(
            approval=uid(801),
            occurrence=d.occurrence,
            target=d.target,
            due=d.due,
            epoch=d.epoch,
            group=d.group,
            account=ACCOUNT,
            sha=d.source,
            image=d.image,
            config="f" * 64,
            plan=d.plan_hash(),
            deadline=d.deadline,
        )
        admin = engine(socket, "catruler_queue_admin")
        try:
            assert (
                await scalar(
                    admin,
                    "SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)",
                    p,
                )
                is False
            )
        finally:
            await admin.dispose()
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM catruler_admin_prep.grant_v1 WHERE (target,due)=(:target,:due)",
                p,
            )
            == 0
        )
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "ALTER FUNCTION publication_f6.report_regeneration_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer) RENAME TO synthetic_report_drift"
                    )
                )
                await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
                await rejected(_catalog(c, worker=True, catalog_version="r4b1"))
            finally:
                await tx.rollback()
        # Direct read-only old-material sentinel separate from actual wrapper
        # catalog check. No unsupported payload erasure or old trigger disables.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='forbidden old payload helper'; END $$"
                    )
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (await c.execute(text(REPORT), params(exact))).one() == (
                    "fixture_only_fenced",
                    True,
                )
            finally:
                await tx.rollback()
        # Early malformed derivative transition denied even with stage witnesses.
        for statement in (
            "UPDATE publication_f6.appointment SET state='prep_unknown' WHERE target='exact' AND due=:due",
            "UPDATE publication_f6.appointment SET state='ready' WHERE target='exact' AND due=:due",
            "UPDATE publication_f6.appointment SET prep_attempts=2 WHERE target='exact' AND due=:due",
            "DELETE FROM publication_f6.appointment WHERE target='exact' AND due=:due",
        ):
            await expect_sqlstate(exec_sql(e, statement, {"due": future}), "23514")
        print(
            "C07_PRIVATE_ACL_CATALOG_DRIFT_NO_OLD_PAYLOAD_HELPER_GENERIC_DENY",
            flush=True,
        )
        # Actual stock ordinary start and mixed sweep before deadline, including
        # B1 lease-only predicate. Stock fate prep_unknown; derivative no-op.
        stock_ev = Evidence(
            "b1-stock", 1, stock_account, "cf_flux_klein", stock["due"], True, True, 990
        )
        stock_claim = await Queue(e).claim_prep(stock_ev, lease=timedelta(seconds=30))
        assert stock_claim is not None
        assert await Queue(e).prep_fence(stock_claim, stock_ev)
        snapshots = {key: await durable(e, t) for key, t in tickets.items()}
        stock_lease = await scalar(
            e,
            "SELECT lease_until FROM publication_f6.appointment WHERE target='b1-stock'",
        )
        await wait_until(e, max(pre_claim, stock_lease) + timedelta(seconds=1), 160)
        assert await now(e) < future
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='b1-stock'",
            )
            == "prep_unknown"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='b1-stock' AND kind='prep_unknown'",
            )
            == 1
        )
        for key, t in tickets.items():
            assert await durable(e, t) == snapshots[key]
        for t, stage in (
            (exact, "fixture_only_fenced"),
            (full, "fixture_only_fenced"),
            (cap, "reserved_db_only"),
            (raced, "started_db_only"),
            (rf, "started_db_only"),
            (remap, "started_db_only"),
        ):
            assert await report_regeneration_b1(w, t) == (stage, False)
        # Raw child drift after exact lease expiry cannot authorize advance, but
        # recognized appointment state-only no-op avoids mixed stock rollback.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES('exact',:due,clock_timestamp(),'scheduled')"
                    ),
                    {"due": future},
                )
                assert (
                    await c.execute(
                        text(
                            "UPDATE publication_f6.appointment SET state='prep_unknown' WHERE target='exact' AND due=:due"
                        ),
                        {"due": future},
                    )
                ).rowcount == 0
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (await c.execute(text(REPORT), params(exact))).one() == (
                    "drift_hold",
                    False,
                )
            finally:
                await tx.rollback()
        await expect_sqlstate(
            exec_sql(
                e,
                "UPDATE publication_f6.appointment SET state='prep_unknown',prep_attempts=2 WHERE target='exact' AND due=:due",
                {"due": future},
            ),
            "23514",
        )
        print(
            "C06_REAL_LEASE_ONLY_MIXED_STOCK_SWEEP_DERIVATIVE_NO_OP_RAW_DRIFT_HOLD",
            flush=True,
        )
        await wait_until(e, stock["deadline"] + timedelta(seconds=1), 690)
        expiry = engine(socket, "catruler_queue_expiry")
        try:
            for key, ticket in tickets.items():
                d = plans[key].destination
                result = await scalar(
                    expiry,
                    "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                    dict(
                        target=d.target,
                        due=d.due,
                        prepare=d.prepare_at,
                        deadline=d.deadline,
                        plan=d.plan_hash(),
                        epoch=d.epoch,
                        occurrence=d.occurrence,
                    ),
                )
                assert result == "expiry_deferred"
        finally:
            await expiry.dispose()
        for key, t in tickets.items():
            assert await durable(e, t) == snapshots[key]
            c = await counts(e, t)
            assert c[-5:] == (0, 0, 0, 0, 0)
        # Atomic caption close attempted by stock expiry has rolled back with
        # suppressed appointment update, actual reserved rows remain unchanged.
        await inspect_plan(e, exact, proofs["exact"], "fenced")
        await inspect_plan(e, cap, proofs["cap"], "reserved")
        await inspect_plan(e, remap, proofs["remap"], "started")
        assert await quota(e) == debit and await old_history(e, due) == old
        print(
            "C06_C07_REAL_DEADLINE_EXPIRY_DEFERRED_ZERO_EFFECTS_HISTORY_QUOTA_PARITY",
            flush=True,
        )
    finally:
        if w is not None:
            await w.dispose()
        if w2 is not None:
            await w2.dispose()
        try:
            if granted:
                await exec_sql(
                    e,
                    "REVOKE USAGE ON SCHEMA publication_f6 FROM catruler_queue_worker",
                )
                assert await catalog_counter(e) == acl_before
                print("C07_FIXTURE_NAMESPACE_FULL_COUNTER_RESTORED", flush=True)
        finally:
            await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(r4a.seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        with common.exact_socket_fence(sys.argv[2]):
            asyncio.run(exercise(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    else:
        raise SystemExit(2)
