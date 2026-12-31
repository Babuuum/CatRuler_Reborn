"""Owner-only archive of an accepted READY transfer with independently observed remap.

This never reclassifies the original publication/read receipt or replays it.
"""

import argparse
import asyncio
import hashlib
import json
import os
import re
from contextlib import ExitStack
from uuid import UUID

from sqlalchemy import text

from tools import catruler_queue_install as installer


def _flat_refs(refs):
    installer.require(type(refs) in (list,) and len(refs) == 4)
    installer.require(
        all(
            type(pair) in (list,)
            and len(pair) == 2
            and type(pair[0]) in (int,)
            and -(2**63) < pair[0] < 2**63
            and pair[0] != 0
            and type(pair[1]) in (int,)
            and 0 < pair[1] < 2**63
            for pair in refs
        )
        and len({tuple(pair) for pair in refs}) == 4
    )
    return [v for pair in refs for v in pair]


def verify_evidence(spec, evidence):
    installer.require(
        type(evidence) in (dict,)
        and set(evidence)
        == {
            "occurrence",
            "group",
            "post_id",
            "caption_hash",
            "provider_post_date",
            "saved_refs",
            "observed_refs",
        }
        and evidence["occurrence"] == str(spec.occurrence)
        and type(evidence["group"]) in (int,)
        and evidence["group"] == spec.group
        and all(
            type(evidence[k]) in (int,) and 0 < evidence[k] < 2**63
            for k in ("post_id", "provider_post_date")
        )
        and type(evidence["caption_hash"]) in (str,)
        and re.fullmatch(r"[a-f0-9]{64}", evidence["caption_hash"])
    )
    expected, observed = _flat_refs(evidence["saved_refs"]), _flat_refs(
        evidence["observed_refs"]
    )
    installer.require(expected != observed)
    digest = hashlib.sha256(
        json.dumps(
            evidence, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
    ).hexdigest()
    return expected, observed, digest


async def archive(conn, admin, plan, evidence, operation):
    """One caller-owned transaction; an identical committed receipt is readback only."""
    plan.validate()
    old = plan.control
    installer.require(
        not plan.run and old.marked_stock() and old.database == admin["database"]
    )
    expected, observed, digest = verify_evidence(old, evidence)
    operation = UUID(str(operation))
    installer.require(operation.int != 0)
    p = dict(
        target=old.target,
        due=old.due,
        plan_hash=old.plan_hash(),
        occurrence=old.occurrence,
        operation=operation,
        group_id=old.group,
        post_id=evidence["post_id"],
        caption_hash=evidence["caption_hash"],
        provider_post_date=evidence["provider_post_date"],
        expected_refs=expected,
        observed_refs=observed,
        evidence_sha=digest,
    )
    await conn.execute(text("SET LOCAL timezone='UTC'"))
    await installer._admission(conn, old, admin, locked=True)
    receipt = (
        await conn.execute(
            text(
                """SELECT i.operation_id,i.occurrence,i.forensic_evidence_sha,
      EXISTS(SELECT FROM publication_f6.accepted_incident_valid_v1 v WHERE (v.target,v.due,v.occurrence)=(i.target,i.due,i.occurrence)) valid
      FROM publication_f6.accepted_incident_v1 i WHERE i.operation_id=:operation OR (i.target,i.due)=(:target,:due)"""
            ),
            p,
        )
    ).all()
    if receipt:
        installer.require(
            len(receipt) == 1
            and tuple(receipt[0]) == (operation, old.occurrence, digest, True)
        )
        await installer._history(conn, old.target)
        return "already_archived"
    active, retired = await installer._history(conn, old.target)
    installer.require(
        len(active) == 1
        and active[0].due == old.due
        and all(r.due < old.due for r in retired)
    )
    candidate = (
        await conn.execute(
            text(
                """SELECT post_id,caption_hash,expected_refs,source_digest
      FROM publication_f6.accepted_incident_candidate_v1 WHERE (target,due,plan_hash,occurrence,group_id)=(:target,:due,:plan_hash,:occurrence,:group_id)"""
            ),
            p,
        )
    ).one()
    installer.require(
        (candidate.post_id, candidate.caption_hash, list(candidate.expected_refs))
        == (evidence["post_id"], evidence["caption_hash"], expected)
    )
    p["source_digest"] = candidate.source_digest
    await conn.execute(
        text(
            """INSERT INTO publication_f6.retired_control(target,due,plan_hash,occurrence,retired_at,reason)
      VALUES(:target,:due,:plan_hash,:occurrence,clock_timestamp(),'accepted_identity_mismatch_v1')"""
        ),
        p,
    )
    await conn.execute(
        text(
            """INSERT INTO publication_f6.accepted_incident_v1(target,due,plan_hash,occurrence,operation_id,group_id,post_id,accepted_at,caption_hash,source_digest,
      expected_refs,observed_refs,provider_post_date,forensic_evidence_sha,retirement_binding)
      SELECT :target,:due,:plan_hash,:occurrence,:operation,:group_id,:post_id,c.accepted_at,:caption_hash,:source_digest,
      CAST(:expected_refs AS bigint[]),CAST(:observed_refs AS bigint[]),:provider_post_date,:evidence_sha,to_jsonb(r)
      FROM publication_f6.accepted_incident_candidate_v1 c JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
      WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(:target,:due,:plan_hash,:occurrence)"""
        ),
        p,
    )
    await conn.execute(
        text(
            """UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due,plan_hash)=(:target,:due,:plan_hash)"""
        ),
        p,
    )
    await conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
    active, retired = await installer._history(conn, old.target)
    installer.require(not active and any(r.due == old.due for r in retired))
    return "archived"


async def execute(args):
    installer.require(os.geteuid() == 0)
    plan = installer.load_plan(args.source_fd)
    admin = installer._db(
        json.loads(
            installer.read_protected_fd(args.admin_fd, 8192),
            object_pairs_hook=installer._pairs,
        )
    )
    evidence = json.loads(
        installer.read_protected_fd(args.evidence_fd, 8192),
        object_pairs_hook=installer._pairs,
    )
    from tools import catruler_queue_supervisor as sup

    with ExitStack() as stack, sup._effect_fence() as fence:
        installer._stopped(sup)
        fence.vacant()
        installer.require(
            installer.load_plan(sup.open_fd(sup.CONFIG / "plan.json", stack)) == plan
        )
        engine = installer._engine(admin)
        try:
            async with asyncio.timeout(30), engine.begin() as conn:
                result = await archive(conn, admin, plan, evidence, args.operation)
            fence.vacant()
            installer._stopped(sup)
            return result
        finally:
            await engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("source", "admin", "evidence"):
        parser.add_argument(f"--{name}-fd", type=int, required=True)
    parser.add_argument("--operation", type=UUID, required=True)
    try:
        result = asyncio.run(execute(parser.parse_args()))
    except Exception:
        result = "archive_not_admitted"
    print(result)
    return 0 if result in ("archived", "already_archived") else 1


if __name__ == "__main__":
    raise SystemExit(main())
