"""Owner-only single-source READY recovery; no provider or publication calls."""

import argparse
import asyncio
import hashlib
import json
import os
from contextlib import ExitStack
from dataclasses import replace
from uuid import UUID

from sqlalchemy import text

from app.publication_queue.generation_adapter import image_fingerprint
from tools import catruler_queue_install as installer


def verify_material(caption, frames, caption_hash, frame_hashes, pixel_hashes):
    frames = tuple(bytes(frame) for frame in frames)
    installer.require(len(frames) == 4)
    installer.require(len(caption.encode()) + sum(map(len, frames)) <= 4 * 1024 * 1024)
    installer.require(hashlib.sha256(caption.encode()).hexdigest() == caption_hash)
    installer.require(
        tuple(hashlib.sha256(f).hexdigest() for f in frames) == tuple(frame_hashes)
    )
    pixels = tuple(image_fingerprint(f) for f in frames)
    installer.require(len(set(pixels)) == 4 and pixels == tuple(pixel_hashes))


async def transfer(conn, engine, admin, source, destination, operation):
    """Caller owns transaction and commit; retry this exact operation after ACK loss."""
    source.validate()
    destination.validate()
    old, new = source.control, destination.control
    installer.require(not source.run and not destination.run)
    installer.require(old.marked_stock() and new.marked_stock())
    installer.require(
        old.target == new.target and old.database == new.database == admin["database"]
    )
    installer.require(old.due < new.due and old.occurrence != new.occurrence)
    installer.require(
        replace(
            new,
            occurrence=old.occurrence,
            due=old.due,
            deadline=old.deadline,
            source=old.source,
            identity_source_tree=old.identity_source_tree,
            image=old.image,
        )
        == old
    )
    operation = str(UUID(str(operation)))
    fingerprint = hashlib.sha256(
        json.dumps(
            [
                operation,
                old.plan_hash(),
                str(old.occurrence),
                new.plan_hash(),
                str(new.occurrence),
            ],
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    p = dict(
        target=old.target,
        old_due=old.due,
        new_due=new.due,
        old_plan=old.plan_hash(),
        old_occurrence=old.occurrence,
        new_plan=new.plan_hash(),
        new_occurrence=new.occurrence,
        operation_id=operation,
        input_digest=fingerprint,
        new_prepare=new.prepare_at,
        new_deadline=new.deadline,
        epoch=new.epoch,
        group_id=new.group,
        new_source=new.source,
        new_tree=new.identity_source_tree,
        new_image=new.image,
        policy_version=new.identity_policy_version,
    )
    # Match the SQL receipt guard's lock order before target admission.
    await conn.execute(
        text(
            """SELECT root.provider FROM publication_f6.stock_allowance root
        JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
        WHERE (s.target,s.due)=(:target,:old_due) FOR UPDATE OF root"""
        ),
        p,
    )
    await installer._admission(conn, old, admin, locked=True)
    await installer._admission(conn, new, admin, locked=True)
    receipt = (
        await conn.execute(
            text(
                """SELECT operation_id::text,input_digest,
        EXISTS(SELECT FROM publication_f6.ready_transfer_valid_v1 v
               WHERE v.operation_id=q.operation_id) AS valid
        FROM publication_f6.stock_ready_transfer_v1 q
        WHERE operation_id=CAST(:operation_id AS uuid) OR input_digest=:input_digest
           OR (target=:target AND (old_due=:old_due OR new_due=:new_due))"""
            ),
            p,
        )
    ).all()
    if receipt:
        installer.require(
            len(receipt) == 1 and tuple(receipt[0]) == (operation, fingerprint, True)
        )
        await installer._history(conn, old.target)
        return "already_transferred"
    active, retired = await installer._history(conn, old.target)
    installer.require(len(active) == 1 and active[0].due == old.due)
    installer.require(all(r.due < old.due for r in retired))
    await conn.execute(
        text(
            """SELECT a.target FROM publication_f6.appointment a
        JOIN publication_f6.runtime_arm arm USING(target,due)
        WHERE (a.target,a.due)=(:target,:old_due) FOR UPDATE OF a,arm"""
        ),
        p,
    )
    material = (
        await conn.execute(
            text(
                """SELECT a.caption,a.frames,a.frame_hashes,
        encode(sha256(convert_to(a.caption,'UTF8')),'hex') AS caption_hash,
        (SELECT array_agg(d.pixel_hash ORDER BY d.ordinal) FROM publication_f6.stock_attempt d
         WHERE (d.target,d.due)=(a.target,a.due) AND d.ordinal>0 AND d.fate='winner') AS pixels
        FROM publication_f6.ready_transfer_candidate_v1 c
        JOIN publication_f6.appointment a USING(target,due)
        WHERE (c.target,c.due,c.plan_hash,c.occurrence)=
              (:target,:old_due,:old_plan,:old_occurrence)"""
            ),
            p,
        )
    ).one()
    verify_material(
        material.caption,
        material.frames,
        material.caption_hash,
        material.frame_hashes,
        material.pixels,
    )
    await conn.execute(
        text(
            """INSERT INTO publication_f6.retired_control
        (target,due,plan_hash,occurrence,retired_at,reason)
        VALUES (:target,:old_due,:old_plan,:old_occurrence,clock_timestamp(),'missed_ready_transfer_v1')"""
        ),
        p,
    )
    await conn.execute(
        text(
            """INSERT INTO publication_f6.stock_ready_transfer_v1
        (operation_id,input_digest,target,old_due,new_due,old_plan,old_occurrence,
         new_plan,new_occurrence,new_prepare,new_deadline,new_predecessor,epoch,group_id,
         new_source,new_tree,new_image,policy_version,source_proof,retirement_binding,
         root_binding,opening_spent,caption_hash,frame_hashes,pixel_hashes)
        SELECT CAST(:operation_id AS uuid),:input_digest,:target,:old_due,:new_due,:old_plan,:old_occurrence,
         :new_plan,:new_occurrence,:new_prepare,:new_deadline,NULL,:epoch,:group_id,
         :new_source,:new_tree,:new_image,:policy_version,c.source_proof,to_jsonb(r),
         to_jsonb(root),root.spent,:caption_hash,:frames,:pixels
        FROM publication_f6.ready_transfer_candidate_v1 c
        JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
        JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
        JOIN publication_f6.stock_allowance root USING(provider,account,pool,utc_day)
        WHERE (c.target,c.due)=(:target,:old_due)"""
        ),
        p
        | dict(
            caption_hash=material.caption_hash,
            frames=list(material.frame_hashes),
            pixels=list(material.pixels),
        ),
    )
    await conn.execute(
        text(
            """UPDATE publication_f6.runtime_arm SET enabled=false
        WHERE (target,due,plan_hash)=(:target,:old_due,:old_plan)"""
        ),
        p,
    )
    await installer._materialize(conn, engine, admin, destination)
    await conn.execute(
        text(
            """INSERT INTO publication_f6.photo_retention_hold(target,due,occurrence,reason)
        VALUES(:target,:new_due,:new_occurrence,'incident')"""
        ),
        p,
    )
    await conn.execute(
        text(
            """UPDATE publication_f6.appointment dst SET state='ready',
        epoch=q.epoch,wall_group_id=q.group_id,caption=src.caption,frames=src.frames,frame_hashes=src.frame_hashes
        FROM publication_f6.stock_ready_transfer_v1 q
        JOIN publication_f6.appointment src ON (src.target,src.due)=(q.target,q.old_due)
        WHERE q.operation_id=CAST(:operation_id AS uuid) AND (dst.target,dst.due)=(q.target,q.new_due)"""
        ),
        p,
    )
    await conn.execute(
        text(
            """INSERT INTO publication_f6.event(target,due,kind,at)
        SELECT target,new_due,'ready',recorded_at FROM publication_f6.stock_ready_transfer_v1
        WHERE operation_id=CAST(:operation_id AS uuid)"""
        ),
        p,
    )
    await conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
    await installer._history(conn, old.target)
    return "transferred"


async def execute(args):
    installer.require(os.geteuid() == 0)
    source = installer.load_plan(args.source_fd)
    destination = installer.load_plan(args.destination_fd)
    admin = installer._db(
        json.loads(
            installer.read_protected_fd(args.admin_fd, 8192),
            object_pairs_hook=installer._pairs,
        )
    )
    from tools import catruler_queue_supervisor as sup

    with ExitStack() as stack, sup._effect_fence() as fence:
        installer._stopped(sup)
        current = installer.load_plan(sup.open_fd(sup.CONFIG / "plan.json", stack))
        installer.require(current == source)
        fence.vacant()
        engine = installer._engine(admin)
        try:
            async with asyncio.timeout(30), engine.begin() as conn:
                result = await transfer(
                    conn, engine, admin, source, destination, args.operation
                )
            fence.vacant()
            installer._stopped(sup)
            return result
        finally:
            await engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("source", "destination", "admin"):
        parser.add_argument(f"--{name}-fd", type=int, required=True)
    parser.add_argument("--operation", type=UUID, required=True)
    try:
        result = asyncio.run(execute(parser.parse_args()))
    except Exception:
        result = "transfer_not_admitted"
    print(result)
    return 0 if result in ("transferred", "already_transferred") else 1


if __name__ == "__main__":
    raise SystemExit(main())
