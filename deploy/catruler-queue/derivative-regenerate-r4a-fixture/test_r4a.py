"""Synthetic canonical archived metadata, actual scoped regeneration claims only."""

# ruff: noqa: E402
import asyncio
import hashlib
import importlib.util
import json
import random
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID
from zoneinfo import ZoneInfo

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.derivative_admission import (
    CurrentOwnerApprovalV2,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    materialize_derivative_v2,
)
from app.publication_queue.derivative_regenerate_r4a import (
    RegenerationPolicyApprovalV4,
    TrustedRegenerationScopeV4,
    _catalog,
    _first_available,
    claim_regeneration_r4a,
    derive_seeds_v4,
    reconcile_regeneration_r4a,
    seal_regeneration_scope_r4a,
    verify_regeneration_r4a,
)
from app.publication_queue.domain import Evidence
from app.publication_queue.repository import Queue
from app.services.catruler_daily import cat_caption_prompt, cat_prompt

spec = importlib.util.spec_from_file_location(
    "r1_fixture", D.parent / "derivative-reuse-r1-fixture/test_r1.py"
)
r1 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r1)
common = r1.common
ACCOUNT = r1.ACCOUNT
uid = r1.uid
engine = r1.engine
scalar = r1.scalar
exec_sql = r1.exec_sql
rejected = r1.rejected
authority = r1.authority
wait_until = r1.wait_until
old_history = r1.old_history
catalog_counter = r1.catalog_counter
quota = r1.quota
state = r1.state
expect_sqlstate = r1.expect_sqlstate
NAMES = r1.NAMES + ("bad-seed",)
r1.NAMES = common.NAMES = NAMES
original_raw = r1.original
ARCHIVE = "d5827590af9de6434fee1e71c93ef155205b175a"
TREE = "ec240f2208d348a98e35496c8207ef85c46d3500"


def original(due, n):
    return replace(original_raw(due, n), source=ARCHIVE, identity_source_tree=TREE)


r1.original = common.original = original


def compact(v):
    return hashlib.sha256(
        json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def archived(due):
    slot = due.astimezone(ZoneInfo("Europe/Moscow")).strftime("%Y%m%d-%H")
    prompts = (cat_caption_prompt(slot),) + (cat_prompt(slot),) * 4
    seeds = tuple(
        random.Random(
            int.from_bytes(
                hashlib.sha256(("catruler:image:" + slot).encode()).digest()[:8], "big"
            )
        ).sample(range(1, 2147483648), 4)
    )
    hashes = []
    for i, prompt in enumerate(prompts):
        item = (
            ["text", "cf_glm_flash", "@cf/zai-org/glm-4.7-flash", None]
            if i == 0
            else [
                "image",
                "cf_flux_klein",
                "@cf/black-forest-labs/flux-2-klein-4b",
                seeds[i - 1],
            ]
        )
        hashes.append(
            compact(
                [
                    (
                        "catruler-workers-free-caption-v2"
                        if i == 0
                        else "catruler-workers-free-v1"
                    ),
                    ACCOUNT,
                    slot,
                    prompt,
                    item,
                    i,
                ]
            )
        )
    return slot, prompts, seeds, tuple(hashes)


def sql_lit(v):
    return "'" + v.replace("'", "''") + "'"


def seed_sql(due):
    # Fabricated canonical historical source admission and stock identity recording;
    # never claim a real archived provider execution. Do not remove stock payloads.
    sql = r1.seed_sql(due)
    slot, prompts, seeds, hashes = archived(due)
    assert slot
    wrong_seed = next(x for x in range(1, 6) if x not in seeds)
    wrong_fingerprint = compact(
        [
            "catruler-workers-free-v1",
            ACCOUNT,
            slot,
            prompts[1],
            [
                "image",
                "cf_flux_klein",
                "@cf/black-forest-labs/flux-2-klein-4b",
                wrong_seed,
            ],
            1,
        ]
    )
    sql = sql.replace(
        "repeat('b',40),repeat('c',40)", sql_lit(ARCHIVE) + "," + sql_lit(TREE)
    )

    def cases(values):
        return (
            "CASE k "
            + " ".join(f"WHEN {k} THEN {sql_lit(v)}" for k, v in enumerate(values))
            + " END"
        )

    old = "repeat((k+1)::text,64),'" + ACCOUNT + "','synthetic recipe '||k::text"
    assert sql.count(old) == 1
    # bad-decode fixture remains intentionally noncanonical, metadata-shaped only.
    sql = sql.replace(
        old,
        "CASE WHEN target_name='bad-decode' THEN repeat((k+1)::text,64) WHEN target_name='bad-seed' AND k=1 THEN "
        + sql_lit(wrong_fingerprint)
        + " ELSE "
        + cases(hashes)
        + " END,'"
        + ACCOUNT
        + "',CASE WHEN target_name='bad-decode' THEN 'synthetic recipe '||k::text ELSE "
        + cases(prompts)
        + " END",
    )
    old = "CASE WHEN k=0 THEN NULL ELSE k END);"
    assert sql.count(old) == 1
    sql = sql.replace(
        old,
        "CASE WHEN k=0 THEN NULL WHEN target_name='bad-decode' THEN k WHEN target_name='bad-seed' AND k=1 THEN "
        + str(wrong_seed)
        + " ELSE (ARRAY["
        + ",".join(map(str, seeds))
        + "])[k] END);",
    )
    sql = sql.replace(
        "owner,reserved_at,valid_until,state)\n            VALUES(target_name,a.due,0,repeat('e',64),repeat('1',64)",
        "owner,reserved_at,valid_until,state,atomic_rank0)\n            VALUES(target_name,a.due,0,repeat('e',64),CASE WHEN target_name='bad-decode' THEN repeat('1',64) ELSE "
        + sql_lit(hashes[0])
        + " END",
    )
    sql = sql.replace(
        "stamp+interval '10 seconds','reserved');",
        "stamp+interval '10 seconds','reserved',true);",
    )
    old = """            UPDATE publication_f6.caption_attempt SET state='winner',finished_at=clock_timestamp(),stage='response',reason='caption_accepted',handler_entered=true,http_status=200
            WHERE (target,due,rank)=(target_name,a.due,0);"""
    assert sql.count(old) == 1

    def fallback(rank, route, provider, model, final):
        return f"""stamp=clock_timestamp();
          INSERT INTO publication_f6.caption_attempt(target,due,rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,reserved_at,valid_until,state,atomic_rank0)
          VALUES(target_name,a.due,{rank},repeat('e',64),{sql_lit(hashes[0])},'{route}','{provider}','archived-synthetic-{rank}','{model}',prep_owner,stamp,stamp+interval '10 seconds','reserved',false);
          UPDATE publication_f6.caption_attempt SET state='{('winner' if final else 'unknown')}',finished_at=clock_timestamp(),stage='response',reason='{('caption_accepted' if final else 'response_invalid_or_unconfirmed')}',handler_entered=true,http_status=200 WHERE (target,due,rank)=(target_name,a.due,{rank});"""

    sql = sql.replace(
        old,
        """IF target_name IN ('remap','fault') THEN
          UPDATE publication_f6.caption_attempt SET state='unknown',finished_at=clock_timestamp(),stage='response',reason='response_invalid_or_unconfirmed',handler_entered=true,http_status=200 WHERE (target,due,rank)=(target_name,a.due,0);
          IF target_name='fault' THEN
          """
        + fallback(1, "gigachat_2", "gigachat", "GigaChat-2", True)
        + "\n ELSE \n"
        + fallback(1, "gigachat_2", "gigachat", "GigaChat-2", False)
        + "\n"
        + fallback(2, "or_glm53_free", "open_router", "z-ai/glm-5.3:free", True)
        + "\n END IF; ELSE \n"
        + old
        + "\n END IF;",
    )
    assert "atomic_rank0)\n            VALUES(target_name,a.due,0" in sql
    return sql


MAX = 2147483647


def independent_seeds(occurrence, digest, old):
    selected = []
    for ordinal in range(1, 5):
        for counter in range(32):
            v = (
                1
                + int.from_bytes(
                    hashlib.sha256(
                        b"catruler-derivative-regenerate-seed-v4\x00"
                        + occurrence.bytes
                        + bytes.fromhex(digest)
                        + bytes([ordinal])
                        + counter.to_bytes(2, "big")
                    ).digest(),
                    "big",
                )
                % MAX
            )
            if v not in old and v not in selected:
                selected.append(v)
                break
        else:
            raise AssertionError("fixture oracle candidate exhaustion")
    return tuple(selected)


async def make_request(e, orig, mode, n, due, *, seconds=300):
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
        now + timedelta(seconds=seconds),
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


async def adjunct(e, proof, n):
    dest = proof.destination
    prior = proof.original
    slot, prompts, old, _ = archived(prior.due)
    sha = await scalar(
        e,
        "SELECT source_recipe_sha FROM publication_f6.derivative_request_v1 WHERE request_id=:request",
        {"request": dest.derivative_request_id},
    )
    new = independent_seeds(dest.occurrence, sha, old)
    prompt_sha = tuple(hashlib.sha256(x.encode()).hexdigest() for x in prompts)
    policy = (
        "cloudflare-direct-free-v4",
        ACCOUNT,
        ("text", "cf_glm_flash", "@cf/zai-org/glm-4.7-flash"),
        ("image", "cf_flux_klein", "@cf/black-forest-labs/flux-2-klein-4b"),
        "no_fallback",
        MAX,
    )
    recipe = compact(
        [
            "catruler-derivative-regeneration-recipe-v4",
            4,
            sha,
            prior.plan_hash(),
            str(prior.occurrence),
            slot,
            prompt_sha,
            policy,
            new,
            str(dest.occurrence),
            dest.plan_hash(),
        ]
    )
    return TrustedRegenerationScopeV4(
        proof,
        RegenerationPolicyApprovalV4(
            uid(2000 + n),
            dest.derivative_request_id,
            dest.derivative_approval_id,
            prior.plan_hash(),
            prior.occurrence,
            proof.approval.source_invocation,
            sha,
            dest.occurrence,
            dest.plan_hash(),
            dest.owner,
            dest.channel,
            dest.target,
            dest.group,
            ACCOUNT,
            prompt_sha,
            policy,
            new,
            recipe,
            proof.approval.observed_at,
            proof.approval.expires_at,
        ),
    )


async def count(e, table, s):
    assert table in (
        "event",
        "generation_item",
        "caption_attempt",
        "generation_diagnostic",
        "vk_run",
        "vk_item",
        "vk_intent",
        "expiry_audit",
        "regeneration_claim_witness_v4",
    )
    return await scalar(
        e,
        f"SELECT count(*) FROM publication_f6.{table} WHERE (target,due)=(:target,:due)",
        {"target": s.target, "due": s.due},
    )


CLAIM = "SELECT * FROM publication_f6.claim_regeneration_r4a_v4(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
PROOF = "SELECT * FROM publication_f6.proof_regeneration_r4a_v4(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest)"


async def exercise(socket, due):
    e = engine(socket)
    w1 = w2 = None
    granted = False
    acl_before = None
    try:
        common.golden()
        for occ, sha, old, expected in (
            (
                UUID("00000000-0000-0000-0000-000000000001"),
                "00" * 32,
                (1, 2, 3, 4),
                (1505150876, 1092633958, 1011160567, 282614573),
            ),
            (
                UUID("00000000-0000-0000-0000-000000000001"),
                "00" * 32,
                (1505150876, 679313089, 2, 3),
                (799857382, 1092633958, 1011160567, 282614573),
            ),
            (
                UUID("12345678-1234-5678-9abc-123456789abc"),
                "ab" * 32,
                (1, 2, 3, 4),
                (866261263, 1537787445, 1447526478, 1853593469),
            ),
            (
                UUID("12345678-1234-5678-9abc-123456789abc"),
                "ab" * 32,
                (866261263, 1053591438, 2, 3),
                (500620361, 1537787445, 1447526478, 1853593469),
            ),
        ):
            assert (
                independent_seeds(occ, sha, old)
                == derive_seeds_v4(occ, sha, old)
                == expected
            )
            async with e.connect() as c:
                value = (
                    await c.execute(
                        text(
                            "SELECT publication_f6.regeneration_seeds_v4(:occ,:sha,CAST(:old AS bigint[]))"
                        ),
                        {"occ": occ, "sha": sha, "old": list(old)},
                    )
                ).scalar_one()
            assert tuple(value) == expected
        consumed = []

        def collisions():
            for i in range(33):
                consumed.append(i)
                yield 1

        try:
            _first_available(collisions(), {1})
        except Exception as exc:
            assert "regeneration_seed_exhaustion_hold" in str(exc)
        else:
            raise AssertionError("bounded candidate exhaustion missing")
        assert len(consumed) == 32
        print("A03_FIXED_INDEPENDENT_SEED_VECTORS_COLLISION_EXHAUSTION_OK", flush=True)
        await wait_until(e, due + timedelta(seconds=31), 45)
        old = await old_history(e, due)
        future = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
            UTC
        ) + timedelta(minutes=11)
        plans = {}
        scopes = {}
        for n in (1, 2, 6, 7, 8, 9, 10, 11):
            orig = original(due, n)
            mode = "reuse" if n == 8 else "regenerate"
            plan, proof = await make_request(
                e,
                orig,
                mode,
                n,
                future,
                seconds=45 if n == 1 else 5 if n == 10 else 300,
            )
            assert (
                await materialize_derivative_v2(e, plan, authority(proof))
                == "materialized_dormant"
            )
            plans[orig.target] = (plan, proof)
            if mode == "reuse":
                await rejected(
                    seal_regeneration_scope_r4a(
                        e, plan, authority(TrustedRegenerationScopeV4(proof, None))
                    )
                )
                continue
            a = await adjunct(e, proof, n)
            if n == 10:
                await wait_until(
                    e, proof.approval.expires_at + timedelta(milliseconds=100), 10
                )
                await rejected(seal_regeneration_scope_r4a(e, plan, authority(a)))
                continue
            if n == 11:
                slot, prompts, seeds, hashes = archived(due)
                async with e.connect() as c:
                    rows = (
                        await c.execute(
                            text(
                                "SELECT ordinal,prompt,seed,recipe_hash FROM publication_f6.generation_item WHERE target=:target ORDER BY ordinal"
                            ),
                            {"target": orig.target},
                        )
                    ).all()
                assert len(rows) == 5 and tuple(r.prompt for r in rows) == prompts
                assert rows[1].seed not in seeds and 1 <= rows[1].seed <= MAX
                assert (
                    rows[1].recipe_hash
                    == compact(
                        [
                            "catruler-workers-free-v1",
                            ACCOUNT,
                            slot,
                            prompts[1],
                            [
                                "image",
                                "cf_flux_klein",
                                "@cf/black-forest-labs/flux-2-klein-4b",
                                rows[1].seed,
                            ],
                            1,
                        ]
                    )
                    and rows[1].recipe_hash != hashes[1]
                )
                assert (
                    all(rows[i].recipe_hash == hashes[i] for i in (0, 2, 3, 4))
                    and tuple(rows[i].seed for i in (2, 3, 4)) == seeds[1:]
                )
                assert (
                    await scalar(
                        e,
                        "SELECT regenerate_metadata FROM publication_f6.derivative_source_metadata_v1 WHERE target=:target",
                        {"target": orig.target},
                    )
                    == "metadata_candidate_only"
                )
                await rejected(seal_regeneration_scope_r4a(e, plan, authority(a)))
                print("A02_ISOLATED_WRONG_OLD_SEED_METADATA_CANDIDATE_HOLD", flush=True)
                continue
            if n == 9:
                # Phase-one metadata candidate does not prove canonical prompts/seeds.
                await rejected(seal_regeneration_scope_r4a(e, plan, authority(a)))
                continue
            for bad in (
                True,
                replace(
                    a,
                    derivative=replace(
                        proof, destination=replace(plan.destination, host="forged")
                    ),
                ),
                replace(
                    a, policy_approval=replace(a.policy_approval, app_channel=uid(999))
                ),
                replace(
                    a,
                    policy_approval=replace(
                        a.policy_approval, prompt_sha=("0" * 64,) * 5
                    ),
                ),
                replace(
                    a, policy_approval=replace(a.policy_approval, seeds=(1, 2, 3, 4))
                ),
                replace(
                    a,
                    policy_approval=replace(
                        a.policy_approval, expires_at=a.policy_approval.observed_at
                    ),
                ),
                replace(
                    a,
                    policy_approval=replace(
                        a.policy_approval, source_recipe_sha="0" * 64
                    ),
                ),
                replace(
                    a, policy_approval=replace(a.policy_approval, policy=("paid",))
                ),
            ):
                await rejected(seal_regeneration_scope_r4a(e, plan, authority(bad)))
            # Exact R4A seal only, no old source payload/material helper. Its
            # catalog guard normally rejects helper body drift; direct SQL
            # sentinel later verifies source metadata independence separately.
            scope = await seal_regeneration_scope_r4a(e, plan, authority(a))
            assert await seal_regeneration_scope_r4a(e, plan, authority(a)) == scope
            scopes[orig.target] = scope
            async with e.connect() as c:
                row = (
                    await c.execute(
                        text(
                            "SELECT old_caption_winner,old_prompt_sha,old_seeds,new_seeds,new_recipe_sha FROM publication_f6.regeneration_scope_v4 WHERE target=:target"
                        ),
                        {"target": orig.target},
                    )
                ).one()
            assert row.old_caption_winner == ({2: 2, 7: 1}.get(n, 0))
            assert (
                tuple(row.old_prompt_sha) == a.policy_approval.prompt_sha
                and tuple(row.old_seeds) == archived(due)[2]
                and tuple(row.new_seeds) == a.policy_approval.seeds
                and row.new_recipe_sha == a.policy_approval.new_recipe_sha
            )
        assert (
            len(scopes) == 4
            and await quota(e) == 2
            and await old_history(e, due) == old
        )
        assert (
            await scalar(
                e, "SELECT count(*) FROM publication_f6.regeneration_claim_witness_v4"
            )
            == 0
        )
        for plan, _ in plans.values():
            await r1.no_runtime(e, plan)
        print("A02_ACTUAL_ARCHIVED_CANONICAL_RANK0_1_2_TYPED_AUTHORITY_OK", flush=True)
        s = scopes["exact"]
        dest = plans["exact"][0].destination
        params = dict(
            target=s.target,
            due=s.due,
            approval=uid(801),
            occurrence=s.occurrence,
            prepare=dest.prepare_at,
            deadline=dest.deadline,
            group=dest.group,
            epoch=dest.epoch,
            sha=dest.source,
            image=dest.image,
            config="f" * 64,
            plan=dest.plan_hash(),
            account=ACCOUNT,
        )
        issue = "SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)"
        admin = engine(socket, "catruler_queue_admin")
        try:
            assert await scalar(admin, issue, params) is False
        finally:
            await admin.dispose()
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due)=(:target,:due)"
                    ),
                    {"target": s.target, "due": due},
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
                "SELECT count(*) FROM catruler_admin_prep.grant_v1 WHERE (target,due)=(:target,:due)",
                params,
            )
            == 0
        )
        print("A05_ACTUAL_ADMIN_V1_DERIVATIVE_DENIED", flush=True)
        await rejected(
            exec_sql(
                e,
                "UPDATE publication_f6.regeneration_scope_v4 SET scope_digest=repeat('0',64) WHERE target=:target",
                {"target": s.target},
            )
        )
        await rejected(
            exec_sql(
                e,
                "DELETE FROM publication_f6.regeneration_scope_v4 WHERE target=:target",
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
                    "A04_FIXTURE_NAMESPACE_ONLY": True,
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
                        "SELECT has_table_privilege(current_user,'publication_f6.regeneration_scope_v4','SELECT,INSERT,UPDATE,DELETE,TRUNCATE') OR has_table_privilege(current_user,'publication_f6.regeneration_claim_witness_v4','SELECT,INSERT,UPDATE,DELETE,TRUNCATE')"
                    )
                )
            ).scalar_one() is False
        for table in ("regeneration_scope_v4", "regeneration_claim_witness_v4"):
            await expect_sqlstate(
                scalar(w1, "SELECT count(*) FROM publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(w1, "DELETE FROM publication_f6." + table), "42501"
            )
            await expect_sqlstate(
                exec_sql(w1, "TRUNCATE publication_f6." + table), "42501"
            )

        await expect_sqlstate(
            scalar(
                w1,
                "SELECT count(*) FROM publication_f6.regeneration_archive_meta_v4(:target,:due)",
                {"target": s.target, "due": due},
            ),
            "42501",
        )
        await expect_sqlstate(
            exec_sql(
                w1,
                "INSERT INTO publication_f6.regeneration_scope_v4(target,due) VALUES(:target,:due)",
                {"target": s.target, "due": s.due},
            ),
            "42501",
        )
        await expect_sqlstate(
            exec_sql(
                w1,
                "UPDATE publication_f6.regeneration_scope_v4 SET old_prompts=ARRAY['forged'] WHERE (target,due)=(:target,:due)",
                {"target": s.target, "due": s.due},
            ),
            "42501",
        )
        await expect_sqlstate(
            exec_sql(
                w1,
                "INSERT INTO publication_f6.regeneration_claim_witness_v4(target,due) VALUES(:target,:due)",
                {"target": s.target, "due": s.due},
            ),
            "42501",
        )
        assert await claim_regeneration_r4a(
            w1,
            s,
            (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
            + timedelta(minutes=2),
        ) == (
            "regeneration_hold",
            None,
        )  # before prep
        assert await claim_regeneration_r4a(
            e,
            s,
            (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
            + timedelta(minutes=2),
        ) == (
            "regeneration_hold",
            None,
        )  # wrong owner role
        assert await reconcile_regeneration_r4a(w1, s) == ("regeneration_hold", None)
        print("A06_PRIVATE_WORKER_RIGHTS_AND_EARLY_HOLD_OK", flush=True)
        # Exact old stock unaffected, separate quota policy. Its actual ordinary
        # claim and later mixed sweep must still work without derivative scope.
        stock_due = future
        stock_key = dict(
            target="r4a-stock",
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
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('r4a-stock',1,true,true,true,:account,'cf_flux_klein',990)"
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
        assert await claim_regeneration_r4a(w1, s) == ("regeneration_hold", None)
        assert await claim_regeneration_r4a(w1, s, "malformed") == (
            "regeneration_hold",
            None,
        )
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
            and await count(e, "regeneration_claim_witness_v4", s) == 0
            and await count(e, "event", s) == 1
        )

        actual = await Queue(e).claim_prep(
            Evidence(
                "r4a-stock",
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
        # Old generic paths (new and exact pinned original) cannot acquire R4A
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
            "CREATE FUNCTION publication_f6.synthetic_r4a_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic rollback'; END $$",
        )
        await exec_sql(
            e,
            "CREATE TRIGGER z_synthetic_r4a_fault BEFORE INSERT ON publication_f6.regeneration_claim_witness_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_r4a_fault()",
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
                and await count(e, "regeneration_claim_witness_v4", scopes["fault"])
                == 0
                and await count(e, "event", scopes["fault"]) == 1
            )
        finally:
            await exec_sql(
                e,
                "DROP TRIGGER z_synthetic_r4a_fault ON publication_f6.regeneration_claim_witness_v4",
            )
            await exec_sql(e, "DROP FUNCTION publication_f6.synthetic_r4a_fault()")
        # Actual post-debit boundary recheck: delay only the fixture quota
        # UPDATE until a previously valid short bound has elapsed. The routine
        # must raise, rolling back the debit and every prospective witness.
        await exec_sql(
            e,
            "CREATE FUNCTION publication_f6.synthetic_r4a_clock_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$",
        )
        await exec_sql(
            e,
            "CREATE TRIGGER z_synthetic_r4a_clock_fault BEFORE UPDATE ON publication_f6.prep_budget FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_r4a_clock_fault()",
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
                        ) == "23514" and "regeneration claim boundary moved" in str(
                            err.orig
                        )
                    else:
                        raise AssertionError("post-debit expiration did not rollback")
                finally:
                    await tx.rollback()
            assert (
                await quota(e) == 2
                and await count(e, "regeneration_claim_witness_v4", scopes["fault"])
                == 0
                and await count(e, "event", scopes["fault"]) == 1
            )
        finally:
            await exec_sql(
                e,
                "DROP TRIGGER z_synthetic_r4a_clock_fault ON publication_f6.prep_budget",
            )
            await exec_sql(
                e, "DROP FUNCTION publication_f6.synthetic_r4a_clock_fault()"
            )
        print("A04_POST_DEBIT_REAL_BOUNDARY_ROLLBACK_OK", flush=True)
        # Actual new deferred witness trigger, not a synthetic fault trigger.
        fail_scope = scopes["fault"]
        async with w1.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                try:
                    await c.execute(
                        text(CLAIM), fail_scope.params() | {"current_until": bound}
                    )
                except DBAPIError as err:
                    assert getattr(
                        err.orig, "sqlstate", None
                    ) == "23514" and "regeneration deferred claim HOLD" in str(err.orig)
                else:
                    raise AssertionError(
                        "immediate witness constraints unexpectedly accepted"
                    )
            finally:
                await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()
        assert (
            await quota(e) == 2
            and await count(e, "regeneration_claim_witness_v4", fail_scope) == 0
            and await count(e, "event", fail_scope) == 1
            and await state(e, fail_scope) == "pending"
        )
        async with w1.connect() as c:
            tx = await c.begin()
            try:
                short = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
                    UTC
                ) + timedelta(seconds=4)
                row = (
                    await c.execute(
                        text(CLAIM), fail_scope.params() | {"current_until": short}
                    )
                ).one()
                assert (
                    row.result == "regen-prep-claimed-r4a" and row.lease_until == short
                )
                await wait_until(e, short + timedelta(milliseconds=100), 8)
                try:
                    await tx.commit()
                except DBAPIError as err:
                    assert getattr(
                        err.orig, "sqlstate", None
                    ) == "23514" and "regeneration deferred claim HOLD" in str(err.orig)
                else:
                    raise AssertionError(
                        "expired deferred witness commit unexpectedly accepted"
                    )
            finally:
                await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()
        assert (
            await quota(e) == 2
            and await count(e, "regeneration_claim_witness_v4", fail_scope) == 0
            and await count(e, "event", fail_scope) == 1
            and await state(e, fail_scope) == "pending"
        )
        print("A04_ACTUAL_DEFERRED_IMMEDIATE_AND_ELAPSED_COMMIT_ROLLBACK", flush=True)

        # Actual target drift and exact scope-ticket mismatch deny no debit.
        await exec_sql(
            e,
            "UPDATE publication_f6.target SET armed=false WHERE name=:target",
            {"target": s.target},
        )
        try:
            assert await claim_regeneration_r4a(w1, s, bound) == (
                "regeneration_hold",
                None,
            )
        finally:
            await exec_sql(
                e,
                "UPDATE publication_f6.target SET armed=true WHERE name=:target",
                {"target": s.target},
            )
        assert await claim_regeneration_r4a(
            w1, replace(s, scope_digest="f" * 64), bound
        ) == (
            "regeneration_hold",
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
                    winner.result == "regen-prep-claimed-r4a"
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
        result, ticket = await reconcile_regeneration_r4a(w1, s)
        assert (
            result == "regen-prep-current-r4a"
            and ticket is not None
            and ticket.quota_used == 3
            and ticket.lease_until == short_bound
            and ticket.deployment_until == short_bound
        )
        assert await verify_regeneration_r4a(w1, ticket)
        assert not await verify_regeneration_r4a(w1, replace(ticket, owner=uid(999)))
        assert not await verify_regeneration_r4a(
            w1, replace(ticket, lease_until=ticket.lease_until - timedelta(seconds=1))
        )
        for key, value in {
            "deployment_until": ticket.deployment_until + timedelta(seconds=1),
            "claimed_at": ticket.claimed_at + timedelta(seconds=1),
            "quota_day": ticket.quota_day - timedelta(days=1),
            "quota_used": ticket.quota_used + 1,
        }.items():
            assert not await verify_regeneration_r4a(
                w1, replace(ticket, **{key: value})
            )

        for key, value in {
            "scope_id": uid(999),
            "occurrence": uid(999),
            "request_id": uid(999),
            "approval_id": uid(999),
            "plan_hash": "f" * 64,
            "scope_digest": "f" * 64,
        }.items():
            assert await reconcile_regeneration_r4a(w1, replace(s, **{key: value})) == (
                "regeneration_hold",
                None,
            )
        assert await claim_regeneration_r4a(w1, s, bound) == ("regeneration_hold", None)
        assert await claim_regeneration_r4a(w2, scopes["cap"], bound) == (
            "prep_budget_exhausted",
            None,
        )
        assert (
            await quota(e) == 3
            and await count(e, "regeneration_claim_witness_v4", s) == 1
            and await count(e, "event", s) == 2
        )
        assert (
            await count(e, "regeneration_claim_witness_v4", scopes["cap"]) == 0
            and await count(e, "event", scopes["cap"]) == 1
        )
        print(
            "A04_ACTUAL_TARGET_NOWAIT_SINGLE_DEBIT_ACK_PROOF_CAP_ROLLBACK_OK",
            flush=True,
        )
        # Product wrapper independently refuses catalog drift and exact
        # worker read-only proof refuses unexpected durable child evidence.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "ALTER FUNCTION publication_f6.proof_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text) RENAME TO synthetic_proof_drift"
                    )
                )
                await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
                await rejected(_catalog(c, worker=True))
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
        assert await verify_regeneration_r4a(w1, ticket)
        for stmt in (
            "UPDATE publication_f6.appointment SET state='ready' WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET prepare_started=true WHERE (target,due)=(:target,:due)",
            "UPDATE publication_f6.appointment SET prep_attempts=2 WHERE (target,due)=(:target,:due)",
            "DELETE FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
            "DELETE FROM publication_f6.regeneration_claim_witness_v4 WHERE (target,due)=(:target,:due)",
        ):
            await rejected(exec_sql(e, stmt, {"target": s.target, "due": s.due}))
        for plan, _ in plans.values():
            await r1.no_runtime(e, plan)
        assert await old_history(e, due) == old
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='forbidden old material helper'; END $$"
                    )
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (
                    await c.execute(text(PROOF), s.params())
                ).one().result == "regen-prep-current-r4a"
            finally:
                await tx.rollback()
        assert await verify_regeneration_r4a(w1, ticket)
        print("A06_METADATA_ONLY_PROOF_NO_OLD_MATERIAL_HELPER_OK", flush=True)
        print("A06_A05_ACTUAL_PROOF_DRIFT_AND_STOCK_NORMAL_OK", flush=True)
        # Real elapsed claim lease BEFORE deadline cannot close the marker.
        await wait_until(e, ticket.lease_until + timedelta(seconds=1), 160)
        assert await reconcile_regeneration_r4a(w1, s) == ("regeneration_hold", None)
        assert await claim_regeneration_r4a(
            w1,
            s,
            (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
            + timedelta(minutes=2),
        ) == ("regeneration_hold", None)
        assert await quota(e) == 3
        await rejected(
            exec_sql(
                e,
                "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)",
                {"target": s.target, "due": s.due},
            )
        )
        assert await state(e, s) == "preparing"
        print("A05_REAL_LEASE_ELAPSED_BEFORE_DEADLINE_HOLD", flush=True)
        await wait_until(e, stock_key["deadline"] + timedelta(seconds=1), 690)
        # Mixed actual stock sweep must transition unrelated stock, but exact
        # claimed R1 expiry state-only update no-ops (no event or audit).
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='r4a-stock'",
            )
            == "missed"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='r4a-stock' AND kind='missed'",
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
        for scope in [plan.destination for plan, _ in plans.values()]:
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
            "A05_A06_REAL_ELAPSED_MIXED_SWEEP_EXPIRY_DEFERRED_ZERO_EFFECTS_OK",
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
                print("A04_FIXTURE_NAMESPACE_EXACT_COUNTER_RESTORED", flush=True)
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
