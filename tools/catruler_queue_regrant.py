"""Atomic owner-only daily regrant; never activates or exchanges a runtime."""

import argparse
import asyncio
import json
import os
from datetime import date
from types import SimpleNamespace
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.deployment_resolver import (
    _check_db,
    _datetime,
    _db,
    _engine,
    _pairs,
    read_protected_fd,
)
from app.publication_queue.runtime import require
from app.publication_queue.stock_authority import (
    cost_contract,
    grant_fields,
    request_profile,
    validate_grant,
)
from tools.catruler_queue_install import (
    UNSTARTED,
    _admission,
    _materialize,
    _retire_control,
    _retire_marked_control_v2,
    _sha_json,
    _stopped,
    load_plan,
)


def _wire(value):
    if isinstance(value, dict):
        return {k: _wire(v) for k, v in value.items()}
    if isinstance(value, date | UUID):
        return str(value) if isinstance(value, UUID) else value.isoformat()
    return value


def _receipt_scope(receipt):
    scope = SimpleNamespace(
        **(
            dict(receipt)
            | dict(
                allocation_digest=receipt["regrant_digest"],
                allocation_expires=receipt["effective_expiry"],
                grant_expires=receipt["effective_expiry"],
                profile=receipt["new_profile"],
            )
        )
    )
    # Balance is an owner-observed input bound by evidence_digest/input_digest.
    return scope


async def regrant(engine, admin, prior, successor, evidence, operation_id):
    """Commit once, or independently read back an exact already committed input.

    Callers must hold the deployment effect fence; this helper does no activation.
    Evidence is an owner assertion, never fetched from an external API.
    """
    old, new = prior.validate().control, successor.validate().control
    require(
        not prior.run
        and not successor.run
        and old.marked_stock()
        and new.marked_stock()
    )
    require(isinstance(operation_id, UUID) and operation_id.int > 0)
    require(admin["database"] == old.database == new.database)
    require(
        old.target == new.target and old.generation_account == new.generation_account
    )
    require(old.due < new.due and old.occurrence != new.occurrence)
    require(
        set(evidence)
        == {
            "provider",
            "account",
            "pool",
            "day",
            "units",
            "balance",
            "spent",
            "coverage",
            "observed",
            "expires",
            "absolute_ceiling",
            "predecessor_mode",
        }
    )
    require(
        evidence["predecessor_mode"]
        in (
            "marked_quarantined",
            "confirmed_exact",
            "unstarted_exact",
            "prewall_closed",
        )
    )
    require(evidence["coverage"] in ("isolated", "all_consumers"))
    require(
        all(
            type(evidence[k]) in (int,)
            for k in ("balance", "spent", "absolute_ceiling")
        )
    )
    observed, expiry = (_datetime(evidence[k]) for k in ("observed", "expires"))
    require(
        observed.date() == old.due.date() == new.due.date() == expiry.date()
        or (
            observed.date() == old.due.date() == new.due.date()
            and expiry.hour == expiry.minute == expiry.second == expiry.microsecond == 0
            and (expiry.date() - observed.date()).days == 1
        )
    )
    require(evidence["day"] == observed.date().isoformat())
    require(observed < expiry <= new.deadline and new.prepare_at < expiry)
    require(
        0 <= evidence["spent"] <= evidence["absolute_ceiling"] - 2410
        and evidence["absolute_ceiling"] <= evidence["balance"]
    )
    binding = dict(
        operation=str(operation_id),
        old=old.plan_hash(),
        new=new.plan_hash(),
        evidence=evidence,
        database=admin["database"],
        marker=admin["marker"],
        role=admin["role"],
    )
    input_digest = _sha_json(binding)
    lookup = text(
        "SELECT * FROM publication_f6.stock_daily_regrant_v2 WHERE operation_id=:op OR input_digest=:digest"
    )
    params = dict(op=operation_id, digest=input_digest)

    def result(row):
        require(
            row["operation_id"] == operation_id and row["input_digest"] == input_digest
        )
        scope = _receipt_scope(row)
        scope.balance = evidence["balance"]
        grant = grant_fields(new, scope)
        require(_sha_json(grant) == row["grant_digest"])
        return dict(grant=grant, receipt=_wire(dict(row)))

    async def readback():
        async with engine.connect() as conn, conn.begin():
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            await _check_db(conn, admin)
            row = (await conn.execute(lookup, params)).mappings().one_or_none()
            return None if row is None else result(row)

    existing = await readback()
    if existing is not None:
        return existing
    committing = False
    try:
        async with engine.begin() as conn:
            await conn.execute(text("SET LOCAL synchronous_commit=on"))
            await conn.execute(text("SET LOCAL timezone='UTC'"))
            await conn.execute(text("SET LOCAL lock_timeout='3s'"))
            await conn.execute(text("SET LOCAL statement_timeout='5s'"))
            await _check_db(conn, admin)
            root = (
                (
                    await conn.execute(
                        text(
                            """SELECT x.*,s.profile AS old_profile
                FROM publication_f6.stock_allowance x
                JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
                WHERE (s.target,s.due,s.plan_hash,s.occurrence,s.source_tree,s.installed_oci)=
                (:target,:due,:plan,:occurrence,:tree,:image) FOR UPDATE OF x"""
                        ),
                        dict(
                            target=old.target,
                            due=old.due,
                            plan=old.plan_hash(),
                            occurrence=old.occurrence,
                            tree=old.identity_source_tree,
                            image=old.image,
                        ),
                    )
                )
                .mappings()
                .one()
            )
            # Root is always locked before the target, including reconciliation races.
            await _admission(conn, new, admin, locked=True)
            found = (await conn.execute(lookup, params)).mappings().one_or_none()
            if found is not None:
                return result(found)
            require(not root["denied"])
            require(
                all(
                    root[k] == evidence[k]
                    for k in (
                        "provider",
                        "account",
                        "pool",
                        "units",
                        "balance",
                        "spent",
                    )
                )
            )
            require(root["utc_day"].isoformat() == evidence["day"])
            require(root["account"] == new.generation_account)
            require((root["caption_cost"], root["image_cost"]) == (730, 420))
            require(root["old_profile"] == request_profile(old))
            now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
            require(
                observed <= now < expiry
                and now.date() == observed.date()
                and now < new.prepare_at
            )
            charged = (
                await conn.execute(
                    text(
                        """SELECT coalesce(sum(a.charge),0)
                FROM publication_f6.stock_attempt a JOIN publication_f6.stock_scope s USING(target,due)
                WHERE (s.provider,s.account,s.pool,s.utc_day)=(:provider,:account,:pool,:utc_day)"""
                    ),
                    dict(root),
                )
            ).scalar_one()
            require(charged == root["spent"])
            p = dict(
                operation_id=operation_id,
                input_digest=input_digest,
                provider=root["provider"],
                account=root["account"],
                pool=root["pool"],
                utc_day=root["utc_day"],
                target=new.target,
                old_due=old.due,
                new_due=new.due,
                base_digest=root["allocation_digest"],
                old_plan=old.plan_hash(),
                new_plan=new.plan_hash(),
                old_occurrence=old.occurrence,
                new_occurrence=new.occurrence,
                old_tree=old.identity_source_tree,
                new_tree=new.identity_source_tree,
                old_image=old.image,
                new_image=new.image,
                old_profile=request_profile(old),
                new_profile=request_profile(new),
                units=root["units"],
                cost_digest=cost_contract(new, root["units"], 730, 420),
                image_cost=420,
                caption_cost=730,
                evidence_digest=_sha_json(evidence),
                coverage=evidence["coverage"],
                observed_at=observed,
                effective_expiry=expiry,
                predecessor_mode=evidence["predecessor_mode"],
                opening_spent=root["spent"],
                absolute_ceiling=evidence["absolute_ceiling"],
            )
            require(p["cost_digest"] == cost_contract(old, root["units"], 730, 420))
            if p["predecessor_mode"] == "marked_quarantined":
                await _retire_marked_control_v2(conn, admin, prior)
                proof_sql = """SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex')
                    FROM publication_f6.marked_retirement_v2 m
                    JOIN publication_f6.marked_retirement_valid_v2 v USING(target,due)
                    WHERE m.target=:target AND m.due=:old_due"""
            elif p["predecessor_mode"] == "unstarted_exact":
                # Hold the exact old scope through retirement and receipt insertion.
                # No generation or publication authority was issued for this slot.
                require(
                    (
                        await conn.execute(
                            text(
                                """
                        SELECT 1 FROM publication_f6.stock_scope s
                        WHERE (s.target,s.due,s.plan_hash,s.occurrence)=
                            (:target,:old_due,:old_plan,:old_occurrence)
                        AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
                        AND s.grant_expires<=clock_timestamp()
                        FOR UPDATE OF s
                    """
                            ),
                            p,
                        )
                    ).scalar_one_or_none()
                    == 1
                )
                require(
                    await _retire_control(conn, admin, prior, UNSTARTED) == "retired"
                )
                proof_sql = """SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(r),to_jsonb(s))::text,'UTF8')),'hex')
                    FROM publication_f6.retired_control r
                    JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash,occurrence)
                    JOIN publication_f6.retire_control_candidate a USING(target,due)
                    JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
                    WHERE (r.target,r.due,r.plan_hash,r.occurrence)=(:target,:old_due,:old_plan,:old_occurrence)
                    AND r.reason='pre_dispatch_unstarted' AND a.state='missed'
                    AND r.retired_at>=a.deadline AND a.deadline<=:observed_at AND s.grant_expires<=:observed_at
                    AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
                    AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt x WHERE (x.target,x.due)=(s.target,s.due))
                    AND NOT EXISTS (SELECT FROM publication_f6.stock_probe x WHERE (x.target,x.due)=(s.target,s.due))
                    AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))
                    AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
                    AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
                    AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(s.target,s.due))
                    AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(s.target,s.due))"""
            elif p["predecessor_mode"] == "prewall_closed":
                # Close only an expired, durably terminal prewall occurrence.
                # All original upload/generation records remain unchanged.
                require(
                    (
                        await conn.execute(
                            text(
                                """
                    INSERT INTO publication_f6.retired_control
                        (target,due,plan_hash,occurrence,retired_at,reason)
                    SELECT target,due,plan_hash,occurrence,clock_timestamp(),'prewall_closed_v1'
                    FROM publication_f6.prewall_archive_candidate_v1
                    WHERE (target,due,plan_hash,occurrence)=(:target,:old_due,:old_plan,:old_occurrence)
                      AND greatest(deadline,lease_until,grant_expires)<=:observed_at
                    """
                            ),
                            p,
                        )
                    ).rowcount
                    == 1
                )
                require(
                    (
                        await conn.execute(
                            text(
                                """
                    INSERT INTO publication_f6.prewall_archive_receipt_v1
                       (target,due,plan_hash,occurrence,operation_id,source_digest,observed_at,retirement_binding)
                    SELECT c.target,c.due,c.plan_hash,c.occurrence,:operation_id,c.source_digest,:observed_at,to_jsonb(r)
                    FROM publication_f6.prewall_archive_candidate_v1 c
                    JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
                    WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(:target,:old_due,:old_plan,:old_occurrence)
                    """
                            ),
                            p,
                        )
                    ).rowcount
                    == 1
                )
                require(
                    (
                        await conn.execute(
                            text(
                                """
                    UPDATE publication_f6.runtime_arm SET enabled=false
                    WHERE (target,due,plan_hash)=(:target,:old_due,:old_plan) AND enabled
                    """
                            ),
                            p,
                        )
                    ).rowcount
                    == 1
                )
                proof_sql = """SELECT encode(sha256(convert_to(to_jsonb(i)::text,'UTF8')),'hex')
                   FROM publication_f6.prewall_archive_receipt_v1 i
                   JOIN publication_f6.prewall_archive_valid_v1 v USING(target,due,plan_hash,occurrence)
                   WHERE (i.target,i.due,i.plan_hash,i.occurrence)=(:target,:old_due,:old_plan,:old_occurrence)
                   AND i.observed_at<=:observed_at"""
            else:
                proof_sql = """SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(c),to_jsonb(p))::text,'UTF8')),'hex')
                    FROM publication_f6.vk_identity_confirmed c
                    JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
                    JOIN publication_f6.appointment a USING(target,due)
                    WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(:target,:old_due,:old_plan,:old_occurrence)
                    AND c.content_status='exact_ref_match' AND a.state='confirmed' AND c.known_post=a.post_id"""
            p["proof_digest"] = (await conn.execute(text(proof_sql), p)).scalar_one()
            p["regrant_digest"] = _sha_json(["stock-daily-regrant-v2", _wire(p)])
            scope = _receipt_scope(p)
            scope.balance = root["balance"]
            scope.spent = root["spent"]
            grant = grant_fields(new, scope)
            p["grant_digest"] = scope.grant_digest = _sha_json(grant)
            validate_grant(new, grant, scope, now)
            require(
                await _materialize(conn, engine, admin, successor) == "materialized"
            )
            await conn.execute(
                text(
                    """INSERT INTO publication_f6.stock_scope
                (target,due,plan_hash,occurrence,source_tree,installed_oci,provider,account,pool,utc_day,units,profile,allocation_digest,grant_digest,grant_expires)
                VALUES (:target,:new_due,:new_plan,:new_occurrence,:new_tree,:new_image,:provider,:account,:pool,:utc_day,:units,:new_profile,:regrant_digest,:grant_digest,:effective_expiry)"""
                ),
                p,
            )
            await conn.execute(
                text(
                    "INSERT INTO publication_f6.stock_daily_regrant_v2 ("
                    + ",".join(p)
                    + ") VALUES ("
                    + ",".join(":" + k for k in p)
                    + ")"
                ),
                p,
            )
            committing = True
        return await readback()
    except (DBAPIError, TimeoutError, OSError):
        if committing:
            reconciled = await readback()
            if reconciled is not None:
                return reconciled
        raise


async def execute(args):
    from tools import catruler_queue_supervisor as sup

    require(os.geteuid() == 0)
    require(
        len({args.prior_fd, args.successor_fd, args.admin_fd, args.evidence_fd}) == 4
    )
    prior, successor = load_plan(args.prior_fd), load_plan(args.successor_fd)
    admin = _db(
        json.loads(read_protected_fd(args.admin_fd, 8192), object_pairs_hook=_pairs)
    )
    evidence = json.loads(
        read_protected_fd(args.evidence_fd, 65536), object_pairs_hook=_pairs
    )
    with sup._effect_fence() as fence:
        _stopped(sup)
        fence.vacant()
        engine = _engine(admin)
        try:
            async with asyncio.timeout(30):
                return await regrant(
                    engine, admin, prior, successor, evidence, args.operation_id
                )
        finally:
            await engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("prior", "successor", "admin", "evidence"):
        parser.add_argument("--" + name + "-fd", type=int, required=True)
    parser.add_argument("--operation-id", type=UUID, required=True)
    try:
        result = asyncio.run(execute(parser.parse_args()))
    except Exception:
        print("daily_regrant_not_admitted_or_unreconciled")
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
