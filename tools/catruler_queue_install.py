"""Administrative materialization of exactly one control, then an exact nine-post plan."""

import argparse
import asyncio
import ctypes
import fcntl
import json
import os
import pwd
import stat
import subprocess
from contextlib import ExitStack
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.deployment_resolver import (
    RESOLVER,
    _check_db,
    _datetime,
    _db,
    _engine,
    _pairs,
    read_protected_fd,
)
from app.publication_queue.domain import Slot, digest, recurring
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import RuntimeSpec, require
from app.publication_queue.stock_authority import (
    canonical,
    cost_contract,
    grant_fields,
    request_profile,
    validate_grant,
)
from app.publication_queue.stock_repository import StockRepository
from tools.catruler_queue_run import parse_spec

MOSCOW = ZoneInfo("Europe/Moscow")


UNSTARTED = "pre_dispatch_unstarted"
GENERATION_UNRESOLVED = "prepublication_generation_unresolved"


@dataclass(frozen=True)
class Plan:
    control: RuntimeSpec
    run: tuple[RuntimeSpec, ...]

    def validate(self):
        for spec in (self.control, *self.run):
            require(spec.valid() and spec.stock() and spec.entry_source == RESOLVER)
            require(
                replace(
                    spec,
                    occurrence=self.control.occurrence,
                    due=self.control.due,
                    deadline=self.control.deadline,
                )
                == self.control
            )
        require(len(self.run) in (0, 9))
        if self.control.marked_stock():
            require(not self.run)
        require(
            len({x.occurrence for x in (self.control, *self.run)}) == len(self.run) + 1
        )
        if self.run:
            first = self.run[0]
            lead = timedelta(minutes=10)
            window = first.deadline - first.due
            slots = recurring(
                first.target,
                first.due.astimezone(MOSCOW).date(),
                3,
                (time(12), time(16), time(20)),
                MOSCOW,
                lead=lead,
                window=window,
                predecessor=self.control.due,
            )
            require(self.control.deadline <= first.prepare_at)
            require(
                all(
                    (spec.due, spec.deadline) == (slot.due, slot.deadline)
                    for spec, slot in zip(self.run, slots, strict=True)
                )
            )
        return self

    def rows(self):
        prev = None
        for spec in (self.control, *self.run):
            yield spec, Slot(
                spec.target, spec.due, spec.prepare_at, spec.deadline, prev
            )
            prev = spec.due


def load_plan(fd):
    raw = json.loads(read_protected_fd(fd, 65536), object_pairs_hook=_pairs)
    require(type(raw) in (dict,) and set(raw) == {"control", "run"})
    require(type(raw["run"]) in (list,) and len(raw["run"]) in (0, 9))
    return Plan(
        parse_spec(raw["control"]), tuple(map(parse_spec, raw["run"]))
    ).validate()


async def _acl(conn, spec, admin):
    # No implicit role ownership/membership or column grant may grant roster writes.
    acl = await conn.execute(
        text(
            """
        SELECT pg_has_role(:worker,current_user,'MEMBER'),
          has_schema_privilege(:worker,'publication_f6','CREATE'),
          NOT has_table_privilege(:worker,'publication_f6.retired_control','SELECT'),
          NOT has_table_privilege(:worker,'publication_f6.retired_control_valid','SELECT'),
          EXISTS (
            SELECT 1 FROM pg_roles r
            WHERE (r.rolname=:worker OR pg_has_role(:worker,r.oid,'MEMBER'))
              AND (r.rolsuper OR r.rolcreaterole OR r.rolbypassrls
                OR has_table_privilege(r.oid,'publication_f6.retired_control','INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
                OR has_any_column_privilege(r.oid,'publication_f6.retired_control','INSERT,UPDATE,REFERENCES'))
          ),
          has_table_privilege(:worker,'publication_f6.runtime_arm','INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'),
          has_any_column_privilege(:worker,'publication_f6.runtime_arm','INSERT,UPDATE,REFERENCES'),
          has_table_privilege(:worker,'publication_f6.target','INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'),
          has_any_column_privilege(:worker,'publication_f6.target','INSERT,UPDATE,REFERENCES'),
          has_table_privilege(:worker,'publication_f6.free_policy','INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER'),
          has_any_column_privilege(:worker,'publication_f6.free_policy','INSERT,UPDATE,REFERENCES'),
          NOT has_function_privilege(
            :worker,'publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text)','EXECUTE'
          ),
          has_table_privilege(:worker,'publication_f6.appointment','INSERT,DELETE,TRUNCATE,TRIGGER'),
          has_any_column_privilege(:worker,'publication_f6.appointment','INSERT,REFERENCES'),
          EXISTS (
            SELECT 1 FROM unnest(ARRAY['target','due','prepare_at','deadline','predecessor']) col
            WHERE has_column_privilege(:worker,'publication_f6.appointment',col,'UPDATE')
          ),
          EXISTS (SELECT 1 FROM pg_roles WHERE rolname=:worker
                  AND (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls))
    """
        ),
        dict(worker=spec.db_role),
    )
    require(admin["role"] != spec.db_role and not any(acl.one()))


async def _admission(conn, spec, admin, *, locked):
    await conn.execute(text("SET LOCAL lock_timeout='3s'"))
    await conn.execute(text("SET LOCAL statement_timeout='5s'"))
    await _check_db(conn, admin)
    await _acl(conn, spec, admin)
    if spec.marked_stock():
        require(
            (
                await conn.execute(
                    text(
                        """
            SELECT to_regclass('publication_f6.stock_scope') IS NOT NULL
              AND to_regclass('publication_f6.stock_allowance') IS NOT NULL
        """
                    )
                )
            ).scalar_one()
            is True
        )
    stmt = """
        SELECT epoch,wall_group_id,armed,legacy_stopped,restore_verified,free_account,
               free_model,bridge_fixture FROM publication_f6.target
        WHERE name=:target
    """
    row = (
        await conn.execute(
            text(stmt + (" FOR UPDATE" if locked else "")), dict(target=spec.target)
        )
    ).one_or_none()
    require(
        row
        == (
            spec.epoch,
            spec.group,
            True,
            True,
            True,
            spec.generation_account,
            "cf_flux_klein",
            False,
        )
    )


async def _history(conn, target):
    rows = (
        await conn.execute(
            text(
                """
        SELECT a.due,a.plan_hash,a.enabled,p.prepare_at,p.deadline,p.predecessor,p.state,
               r.occurrence AS retired_occurrence, v.occurrence AS valid_retired,r.reason AS retired_reason
        FROM publication_f6.runtime_arm a
        JOIN publication_f6.appointment p USING (target,due)
        LEFT JOIN publication_f6.retired_control r USING (target,due)
        LEFT JOIN publication_f6.retired_control_valid v USING (target,due)
        WHERE a.target=:target ORDER BY a.due
    """
            ),
            dict(target=target),
        )
    ).all()
    counts = (
        await conn.execute(
            text(
                """
        SELECT (SELECT count(*) FROM publication_f6.runtime_arm WHERE target=:target),
               (SELECT count(*) FROM publication_f6.appointment WHERE target=:target),
               (SELECT count(*) FROM publication_f6.retired_control WHERE target=:target)
    """
            ),
            dict(target=target),
        )
    ).one()
    # Supplemental receipts share the base retirement identity, never count twice.
    # Keep compatibility with installations before the additive v2 migration.
    if (
        await conn.execute(
            text("SELECT to_regclass('publication_f6.marked_retirement_v2')")
        )
    ).scalar_one() is not None:
        marked = (
            await conn.execute(
                text(
                    """
            SELECT (SELECT count(*) FROM publication_f6.marked_retirement_v2 WHERE target=:target),
                   (SELECT count(*) FROM publication_f6.marked_retirement_valid_v2 WHERE target=:target)
        """
                ),
                dict(target=target),
            )
        ).one()
        require(marked[0] == marked[1])
    if (
        await conn.execute(
            text("SELECT to_regclass('publication_f6.stock_ready_transfer_v1')")
        )
    ).scalar_one() is not None:
        transfer_counts = (
            await conn.execute(
                text(
                    """
                SELECT (SELECT count(*) FROM publication_f6.stock_ready_transfer_v1 WHERE target=:target),
                       (SELECT count(*) FROM publication_f6.ready_transfer_retired_valid_v1 WHERE target=:target)
                """
                ),
                dict(target=target),
            )
        ).one()
        require(transfer_counts[0] == transfer_counts[1])
    retired = [r for r in rows if r.retired_occurrence is not None]
    require(tuple(counts) == (len(rows), len(rows), len(retired)))
    require(all(r.retired_occurrence == r.valid_retired for r in retired))
    return [r for r in rows if r.retired_occurrence is None], retired


async def materialize(engine, admin, plan):
    async with engine.begin() as conn:
        return await _materialize(conn, engine, admin, plan)


async def _materialize(conn, engine, admin, plan):
    plan.validate()
    spec = plan.control
    require(admin["database"] == spec.database)
    await _admission(conn, spec, admin, locked=True)
    init = list(plan.rows())
    existing, retired = await _history(conn, spec.target)
    if spec.marked_stock():
        earlier = [r for r in existing if r.due < spec.due]
        require(all(r.state == "confirmed" for r in earlier))
        for row in earlier:
            require(
                (
                    await conn.execute(
                        text(
                            """
                SELECT EXISTS(SELECT 1 FROM publication_f6.vk_identity_confirmed
                WHERE target=:target AND due=:due AND plan_hash=:plan_hash
                  AND content_status='exact_ref_match')
            """
                        ),
                        dict(target=spec.target, due=row.due, plan_hash=row.plan_hash),
                    )
                ).scalar_one()
            )
        existing = [r for r in existing if r.due >= spec.due]
        if earlier:
            planned, slot = init[0]
            init[0] = (planned, replace(slot, predecessor=earlier[-1].due))
    require(all(r.due < spec.due for r in retired))
    taken = (
        await conn.execute(
            text(
                """
        SELECT 1 FROM publication_f6.retired_control
        WHERE occurrence=ANY(CAST(:ids AS uuid[])) LIMIT 1
    """
            ),
            dict(ids=[s.occurrence for s, _ in init]),
        )
    ).scalar_one_or_none()
    require(taken is None)
    expected = [
        (s.due, s.plan_hash(), True, s.prepare_at, s.deadline, p.predecessor)
        for s, p in init
    ]
    require(len(existing) <= len(expected))
    require(all(tuple(r[:6]) == e for r, e in zip(existing, expected)))
    if plan.run:
        require(len(existing) in (1, 10) and existing[0].state == "confirmed")
        if spec.identity_policy() is not None:
            require(
                (
                    await conn.execute(
                        text(
                            """
                SELECT EXISTS(SELECT 1 FROM publication_f6.vk_identity_confirmed
                WHERE target=:target AND due=:due AND plan_hash=:plan_hash AND occurrence=:occurrence
                AND policy_version=:version AND source_sha=:source AND source_tree=:tree AND installed_oci=:image
                AND content_status='exact_ref_match')
            """
                        ),
                        dict(
                            target=spec.target,
                            due=spec.due,
                            plan_hash=spec.plan_hash(),
                            occurrence=spec.occurrence,
                            version=spec.identity_policy_version,
                            source=spec.source,
                            tree=spec.identity_source_tree,
                            image=spec.image,
                        ),
                    )
                ).scalar_one()
                is True
            )
    else:
        require(len(existing) in (0, 1))
    remaining = init[len(existing) :]
    now = await Queue(engine)._now(conn)
    require(all(now < s.prepare_at for s, _ in remaining))
    require(
        await Queue(engine).schedule_locked(conn, tuple(p for _, p in remaining))
        == len(remaining)
    )
    for s, _ in remaining:
        await conn.execute(
            text(
                """
            INSERT INTO publication_f6.runtime_arm (target,due,plan_hash,enabled)
            VALUES (:target,:due,:digest,true)
        """
            ),
            dict(target=s.target, due=s.due, digest=s.plan_hash()),
        )
    # Backfill an already materialized exact roster after the additive migration.
    for s, _ in init:
        p = dict(
            target=s.target,
            due=s.due,
            prepare=s.prepare_at,
            deadline=s.deadline,
            digest=s.plan_hash(),
            epoch=s.epoch,
            occurrence=s.occurrence,
        )
        await conn.execute(
            text(
                """
            INSERT INTO publication_f6.expiry_scope
                (target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
            VALUES (:target,:due,:prepare,:deadline,:digest,:epoch,:occurrence)
            ON CONFLICT (target,due) DO NOTHING
        """
            ),
            p,
        )
        row = (
            await conn.execute(
                text(
                    """
            SELECT prepare_at,deadline,plan_hash,epoch,occurrence
              FROM publication_f6.expiry_scope WHERE (target,due)=(:target,:due)
        """
                ),
                p,
            )
        ).one_or_none()
        require(row == (s.prepare_at, s.deadline, s.plan_hash(), s.epoch, s.occurrence))
        # Split semantics are activated only for a newly materialized
        # approved plan. A legacy occurrence can never gain this policy.
        policy = s.identity_policy()
        if policy is not None:
            values = dict(target=s.target, due=s.due, **policy.parameters())
            if any(new_spec == s for new_spec, _ in remaining):
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.vk_identity_policy
                        (target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
                    VALUES (:target,:due,:plan_hash,:occurrence,:policy_version,:source_sha,:source_tree,:installed_oci)
                """
                    ),
                    values,
                )
                if s.marked_stock():
                    await conn.execute(
                        text(
                            """
                        INSERT INTO publication_f6.stock_plan(target,due,plan_hash)
                        VALUES(:target,:due,:plan_hash)
                    """
                        ),
                        values,
                    )

            actual = (
                await conn.execute(
                    text(
                        """
                SELECT occurrence,plan_hash,source_sha,source_tree,installed_oci,policy_version
                FROM publication_f6.vk_identity_policy WHERE target=:target AND due=:due
            """
                    ),
                    values,
                )
            ).one_or_none()
            require(
                tuple(actual or ())
                == (
                    policy.occurrence,
                    policy.plan_hash,
                    policy.source_sha,
                    policy.source_tree,
                    policy.installed_oci,
                    policy.version,
                )
            )
    return "materialized" if remaining else "already_materialized"


def _exact_archive(retired, spec, reason):
    return any(
        (
            r.due,
            r.plan_hash,
            r.prepare_at,
            r.deadline,
            r.valid_retired,
            r.retired_reason,
        )
        == (
            spec.due,
            spec.plan_hash(),
            spec.prepare_at,
            spec.deadline,
            spec.occurrence,
            reason,
        )
        for r in retired
    )


async def _archive_reconcile(engine, admin, spec, reason):
    async with engine.connect() as conn, conn.begin():
        await conn.execute(text("SET TRANSACTION READ ONLY"))
        await _admission(conn, spec, admin, locked=False)
        _, retired = await _history(conn, spec.target)
        return _exact_archive(retired, spec, reason)


async def retire_control(engine, admin, plan, *, reason=UNSTARTED):
    """Archive an exact expired one-slot plan with positively bounded evidence."""
    spec = plan.control
    committing = False
    try:
        async with engine.begin() as conn:
            status = await _retire_control(conn, admin, plan, reason)
            committing = status == "retired"
        return status
    except (DBAPIError, TimeoutError, OSError):
        # If acknowledgement is lost, only read once; never retry the write.
        if committing and await _archive_reconcile(engine, admin, spec, reason):
            return "retired"
        raise


async def _retire_control(conn, admin, plan, reason):
    require(reason in (UNSTARTED, GENERATION_UNRESOLVED))
    plan.validate()
    spec = plan.control
    require(not plan.run and admin["database"] == spec.database)
    p = dict(
        target=spec.target,
        due=spec.due,
        digest=spec.plan_hash(),
        occurrence=spec.occurrence,
        reason=reason,
    )
    await _admission(conn, spec, admin, locked=True)
    active, retired = await _history(conn, spec.target)
    if _exact_archive(retired, spec, reason):
        return "already_retired"
    require(all(r.due < spec.due for r in retired))
    require(
        len(active) == 1
        and tuple(active[0][:6])
        == (
            spec.due,
            spec.plan_hash(),
            True,
            spec.prepare_at,
            spec.deadline,
            None,
        )
    )
    # Queue claims take a SHARE lock on the target first; this admin
    # transaction holds UPDATE plus both exact rows through commit.
    locked = (
        await conn.execute(
            text(
                """
        SELECT 1 FROM publication_f6.runtime_arm arm
        JOIN publication_f6.appointment a USING (target,due)
        WHERE arm.target=:target AND arm.due=:due AND arm.plan_hash=:digest
          AND arm.enabled AND clock_timestamp()>=a.deadline
        FOR UPDATE OF arm,a
    """
            ),
            p,
        )
    ).scalar_one_or_none()
    require(locked == 1)
    if reason == GENERATION_UNRESOLVED:
        safe = (
            await conn.execute(
                text(
                    """
            SELECT state FROM publication_f6.generation_quarantine_candidate
            WHERE target=:target AND due=:due AND epoch=:epoch AND wall_group_id=:group
              AND generation_account=:account
              AND clock_timestamp()>=greatest(deadline,lease_until)
        """
                ),
                p
                | {
                    "epoch": spec.epoch,
                    "group": spec.group,
                    "account": spec.generation_account,
                },
            )
        ).scalar_one_or_none()
        require(safe in ("preparing", "prep_unknown"))
        terminal = "prep_unknown"
    else:
        safe = (
            await conn.execute(
                text(
                    """
            SELECT state FROM publication_f6.retire_control_candidate
            WHERE target=:target AND due=:due
        """
                ),
                p,
            )
        ).scalar_one_or_none()
        require(safe in ("pending", "missed"))
        terminal = "missed"
    await conn.execute(
        text(
            """
        INSERT INTO publication_f6.retired_control
            (target,due,plan_hash,occurrence,retired_at,reason)
        VALUES (:target,:due,:digest,:occurrence,clock_timestamp(),:reason)
    """
        ),
        p,
    )
    arm = await conn.execute(
        text(
            """
        UPDATE publication_f6.runtime_arm SET enabled=false
        WHERE target=:target AND due=:due AND plan_hash=:digest AND enabled
    """
        ),
        p,
    )
    slot = await conn.execute(
        text(
            """
        UPDATE publication_f6.appointment SET state=:terminal
        WHERE target=:target AND due=:due AND state=:expected
    """
        ),
        p | {"expected": safe, "terminal": terminal},
    )
    require(arm.rowcount == slot.rowcount == 1)
    return "retired"


async def _retire_marked_control_v2(conn, admin, plan):
    """Transaction-only building block; caller owns the future regrant transaction."""
    plan.validate()
    spec = plan.control
    require(not plan.run and spec.marked_stock())
    require(admin["database"] == spec.database)
    root = (
        await conn.execute(
            text(
                """
        SELECT root.pool FROM publication_f6.stock_allowance root
        JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
        WHERE (s.target,s.due,s.plan_hash,s.occurrence)=
              (:target,:due,:plan,:occurrence) FOR UPDATE OF root
    """
            ),
            dict(
                target=spec.target,
                due=spec.due,
                plan=spec.plan_hash(),
                occurrence=spec.occurrence,
            ),
        )
    ).scalar_one_or_none()
    require(root is not None)
    await _admission(conn, spec, admin, locked=True)
    active, retired = await _history(conn, spec.target)
    require(not any(r.due == spec.due for r in retired))
    require(active and active[-1].due == spec.due)
    latest = active[-1]
    require(
        tuple(latest[:5])
        == (spec.due, spec.plan_hash(), True, spec.prepare_at, spec.deadline)
    )
    require(all(r.state == "confirmed" and r.due < spec.due for r in active[:-1]))
    for earlier in active[:-1]:
        require(
            (
                await conn.execute(
                    text(
                        """
            SELECT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed c
            JOIN publication_f6.appointment a USING(target,due)
            WHERE c.target=:target AND c.due=:due AND c.plan_hash=:plan
              AND c.known_post=a.post_id AND c.content_status='exact_ref_match')
        """
                    ),
                    dict(target=spec.target, due=earlier.due, plan=earlier.plan_hash),
                )
            ).scalar_one()
        )
    require(latest.predecessor == (active[-2].due if len(active) > 1 else None))
    require(all(r.due < spec.due for r in retired))
    params = dict(
        target=spec.target,
        due=spec.due,
        plan=spec.plan_hash(),
        occurrence=spec.occurrence,
    )
    # Trigger rechecks the full candidate under root, target and exact row locks.
    await conn.execute(
        text(
            """
        INSERT INTO publication_f6.retired_control
          (target,due,plan_hash,occurrence,retired_at,reason)
        VALUES (:target,:due,:plan,:occurrence,clock_timestamp(),
                'prepublication_generation_unresolved')
    """
        ),
        params,
    )
    receipt = await conn.execute(
        text(
            """
        INSERT INTO publication_f6.marked_retirement_v2
          (target,due,admission_digest,retirement_binding,scope_binding,appointment_binding,
           plan_binding,identity_binding,opening_spent)
        SELECT c.target,c.due,c.proof_digest,to_jsonb(r),to_jsonb(s),to_jsonb(a)-'state',
               to_jsonb(p),to_jsonb(i),root.spent
        FROM publication_f6.marked_generation_quarantine_candidate_v2 c
        JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
        JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
        JOIN publication_f6.vk_identity_policy i USING(target,due,plan_hash,occurrence)
        JOIN publication_f6.appointment a USING(target,due)
        JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
        JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
        WHERE (c.target,c.due,c.plan_hash,c.occurrence)=
              (:target,:due,:plan,:occurrence)
    """
        ),
        params,
    )
    require(receipt.rowcount == 1)
    changed = await conn.execute(
        text(
            """
        UPDATE publication_f6.appointment SET state='prep_unknown'
        WHERE target=:target AND due=:due AND state='preparing'
    """
        ),
        params,
    )
    if changed.rowcount:
        await conn.execute(
            text(
                """
            INSERT INTO publication_f6.event(target,due,kind,at)
            VALUES (:target,:due,'prep_unknown',clock_timestamp())
        """
            ),
            params,
        )
    arm = await conn.execute(
        text(
            """
        UPDATE publication_f6.runtime_arm SET enabled=false
        WHERE target=:target AND due=:due AND plan_hash=:plan AND enabled
    """
        ),
        params,
    )
    require(arm.rowcount == 1)
    require(
        (
            await conn.execute(
                text(
                    """
        SELECT count(*) FROM publication_f6.retired_control_valid
        WHERE target=:target AND due=:due AND plan_hash=:plan AND occurrence=:occurrence
    """
                ),
                params,
            )
        ).scalar_one()
        == 1
    )
    return "retired"


def _sha_json(value):
    return digest(canonical(value))


def continuation(old, new, old_grant, evidence, operation, input_digest):
    """Derive both hashes from reviewed inputs, without a grant/hash cycle."""
    require(old.valid() and new.valid() and old.marked_stock() and new.marked_stock())
    changed = (
        "due",
        "deadline",
        "occurrence",
        "source",
        "identity_source_tree",
        "image",
    )
    require(replace(new, **{k: getattr(old, k) for k in changed}) == old)
    require(
        old.due < new.prepare_at
        and old.occurrence != new.occurrence
        and old.identity_source_tree != new.identity_source_tree
        and old.image != new.image
        and new.group == 209710041
        and new.deadline == new.due + timedelta(minutes=5)
    )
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
        }
    )
    require(
        all(
            evidence[k] == old_grant[k]
            for k in ("provider", "account", "pool", "day", "units", "balance")
        )
    )
    observed, expiry = (_datetime(evidence[k]) for k in ("observed", "expires"))
    day = observed.date()
    require(
        day.isoformat() == evidence["day"]
        and day == old.due.date() == new.prepare_at.date()
        and new.deadline
        <= expiry
        <= datetime.combine(day + timedelta(days=1), time(), UTC)
        and evidence["coverage"] in ("isolated", "all_consumers")
        and evidence["provider"] == "cloudflare"
        and evidence["account"] == new.generation_account
        and type(evidence["spent"]) in (int,)
        and evidence["spent"] == 0
        and evidence["balance"] == 5770
        and old_grant["caption_cost"] == 730
        and old_grant["image_cost"] == 420
    )
    units = evidence["units"]
    economics = cost_contract(old, units, 730, 420)
    require(economics == cost_contract(new, units, 730, 420))
    c = dict(
        operation_id=operation,
        target=new.target,
        old_due=old.due,
        new_due=new.due,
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
        base_digest=old_grant["allocation"],
        provider="cloudflare",
        account=new.generation_account,
        pool=evidence["pool"],
        utc_day=day,
        units=units,
        image_cost=420,
        caption_cost=730,
        cost_digest=economics,
        evidence_digest=_sha_json(evidence),
        coverage=evidence["coverage"],
        observed_at=observed,
        effective_expiry=expiry,
    )
    fields = {
        k: (
            v.isoformat()
            if isinstance(v, date)
            else str(v) if isinstance(v, UUID) else v
        )
        for k, v in c.items()
    }
    c["continuation_digest"] = _sha_json(["stock-allowance-continuation-v1", fields])
    scope = SimpleNamespace(
        **c,
        allocation_digest=c["continuation_digest"],
        balance=5770,
        allocation_expires=expiry,
        grant_expires=new.deadline,
    )
    grant = grant_fields(new, scope)
    c.update(input_digest=input_digest, grant_digest=_sha_json(grant))
    return c, grant


async def _resume_transaction(
    engine, admin, old, new, old_grant, c, grant, *, write, oid, probe=False
):
    repo = StockRepository(engine, new)
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL synchronous_commit=on"))
        await conn.execute(text("SET LOCAL lock_timeout='3s'"))
        await conn.execute(text("SET LOCAL statement_timeout='5s'"))
        await _check_db(conn, admin)
        require(
            (
                await conn.execute(
                    text(
                        """
            SELECT d.oid FROM pg_database d WHERE d.datname=current_database()
              AND has_table_privilege(:worker,'publication_f6.stock_allowance_continuation','SELECT')
              AND current_user=(SELECT pg_get_userbyid(relowner) FROM pg_class
                WHERE oid='publication_f6.stock_allowance_continuation'::regclass)
              AND NOT EXISTS (SELECT FROM pg_class c, LATERAL aclexplode(c.relacl) acl
                WHERE c.oid='publication_f6.stock_allowance_continuation'::regclass
                  AND acl.grantee<>c.relowner
                  AND (acl.grantee=0 OR acl.privilege_type<>'SELECT' OR acl.is_grantable))
              AND NOT EXISTS (SELECT FROM pg_roles r WHERE pg_has_role(:worker,r.oid,'MEMBER')
                AND (has_table_privilege(r.oid,'publication_f6.stock_allowance_continuation',
                        'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
                  OR has_any_column_privilege(r.oid,'publication_f6.stock_allowance_continuation',
                        'INSERT,UPDATE,REFERENCES')))
        """
                    ),
                    dict(worker=new.db_role),
                )
            ).scalar_one()
            == oid
        )
        # Even an absence read waits for a preceding writer's commit or rollback.
        base = (
            (
                await conn.execute(
                    text(
                        """
            SELECT x.*, s.grant_digest,s.grant_expires,x.expires_at AS allocation_expires
            FROM publication_f6.stock_allowance x
            JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
            WHERE (s.target,s.due,s.plan_hash,s.occurrence,s.source_tree,s.installed_oci)=
                  (:target,:old_due,:old_plan,:old_occurrence,:old_tree,:old_image)
              AND (x.provider,x.account,x.pool,x.utc_day,x.profile,x.allocation_digest)=
                  (:provider,:account,:pool,:utc_day,:old_profile,:base_digest)
              AND (s.profile,s.allocation_digest,s.units)=(x.profile,x.allocation_digest,x.units)
              AND x.units=:units AND NOT x.denied AND x.spent=0 AND x.balance=5770
              AND (x.caption_cost,x.image_cost)=(730,420)
              AND x.expires_at<=:observed_at AND s.grant_expires<=:observed_at
              AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
            FOR UPDATE OF x
        """
                    ),
                    c,
                )
            )
            .mappings()
            .one_or_none()
        )
        require(
            base is not None
            and old_grant == grant_fields(old, base)
            and _sha_json(old_grant) == base.grant_digest
        )
        await _admission(conn, new, admin, locked=True)
        now = await repo._now(conn)
        require(c["observed_at"] <= now < new.prepare_at - timedelta(seconds=30))
        # Serialize dependent evidence inserts (their FKs take KEY SHARE).
        # The base and target locks precede both scope and appointment locks.
        locked = await conn.execute(
            text(
                """
            SELECT s.claim,s.run,s.held FROM publication_f6.stock_scope s
            JOIN publication_f6.appointment a USING(target,due)
            WHERE s.target=:target AND s.due IN (:old_due,:new_due)
            ORDER BY s.due FOR UPDATE OF a,s
        """
            ),
            c,
        )
        require(all(tuple(record) == (None, None, False) for record in locked))
        require(
            (
                await conn.execute(
                    text(
                        """
            SELECT NOT EXISTS (
                SELECT target,due FROM publication_f6.stock_attempt WHERE target=:target AND due IN (:old_due,:new_due)
                UNION ALL SELECT target,due FROM publication_f6.stock_probe WHERE target=:target AND due IN (:old_due,:new_due)
                UNION ALL SELECT target,due FROM publication_f6.caption_attempt WHERE target=:target AND due IN (:old_due,:new_due)
                UNION ALL SELECT target,due FROM publication_f6.generation_diagnostic WHERE target=:target AND due IN (:old_due,:new_due)
                UNION ALL SELECT target,due FROM publication_f6.vk_identity_observation WHERE target=:target AND due IN (:old_due,:new_due)
                UNION ALL SELECT target,due FROM publication_f6.vk_identity_read_lifecycle WHERE target=:target AND due IN (:old_due,:new_due))
        """
                    ),
                    c,
                )
            ).scalar_one()
        )
        lookup = text(
            """
            SELECT * FROM publication_f6.stock_allowance_continuation
            WHERE operation_id=:operation_id OR (target,old_due)=(:target,:old_due)
               OR (target,new_due)=(:target,:new_due)
        """
        )
        found = (await conn.execute(lookup, c)).mappings().one_or_none()
        if found is None:
            if probe:
                return False
            require(write)
            require(
                await _retire_control(conn, admin, Plan(old, ()), UNSTARTED)
                == "retired"
            )
            require(
                await _materialize(conn, engine, admin, Plan(new, ())) == "materialized"
            )
            await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.stock_scope(target,due,plan_hash,occurrence,source_tree,
                    installed_oci,provider,account,pool,utc_day,units,profile,allocation_digest,
                    grant_digest,grant_expires)
                VALUES(:target,:new_due,:new_plan,:new_occurrence,:new_tree,:new_image,
                    :provider,:account,:pool,:utc_day,:units,:new_profile,:continuation_digest,
                    :grant_digest,:deadline)
            """
                ),
                c | {"deadline": new.deadline},
            )
            columns = ", ".join(c)
            bindings = ", ".join(":" + col for col in c)
            await conn.execute(
                text(
                    f"INSERT INTO publication_f6.stock_allowance_continuation "
                    f"({columns}) VALUES ({bindings})"
                ),
                c,
            )
            found = (await conn.execute(lookup, c)).mappings().one()
        require(dict(found) == c)
        active, retired = await _history(conn, new.target)
        require(
            _exact_archive(retired, old, UNSTARTED)
            and len(active) == 1
            and tuple(active[0][:7])
            == (
                new.due,
                new.plan_hash(),
                True,
                new.prepare_at,
                new.deadline,
                None,
                "pending",
            )
        )
        require(
            (
                await conn.execute(
                    text(
                        """
            SELECT EXISTS (SELECT FROM publication_f6.retire_control_candidate
               WHERE target=:target AND due=:new_due AND state='pending')
        """
                    ),
                    c,
                )
            ).scalar_one()
        )
        scope, now = await repo.bound(conn)
        require(
            scope.claim is None
            and scope.run is None
            and not scope.prep_attempts
            and not scope.prepare_started
            and not scope.dispatch_started
        )
        validate_grant(new, grant, scope, now)
        require(now < new.prepare_at - timedelta(seconds=30))
    return True


_UNIT = "catruler-queue.service"


def _stopped(supervisor):
    fields = (
        "LoadState",
        "ActiveState",
        "UnitFileState",
        "MainPID",
        "Job",
        "NeedDaemonReload",
        "FragmentPath",
        "DropInPaths",
        "ControlPID",
    )
    output = supervisor.check_output(
        ["/usr/bin/systemctl", "show", "--all", "--property=" + ",".join(fields), _UNIT]
    )
    state = dict(line.split("=", 1) for line in output.splitlines())
    require(
        state.keys() == set(fields)
        and state["LoadState"] == "loaded"
        and state["ActiveState"] in ("inactive", "failed")
        and state["MainPID"] == "0"
        and state["ControlPID"] == "0"
        and state["UnitFileState"] == "disabled"
        and state["Job"] == ""
        and state["NeedDaemonReload"] == "no"
        and state["DropInPaths"] == ""
    )
    unit = Path(state["FragmentPath"])
    require(unit.is_absolute() and unit.name == _UNIT)
    supervisor.protected_path(unit)
    st = unit.lstat()
    require(stat.S_ISREG(st.st_mode) and not st.st_uid and not st.st_mode & 0o022)
    return digest(unit.read_bytes())


def _private_bytes(path, maximum=4_000_000):
    from tools.catruler_queue_supervisor import open_fd

    with ExitStack() as stack:
        return read_protected_fd(open_fd(path, stack), maximum)


def _persist(path, raw):
    from tools.catruler_queue_supervisor import protected_path

    parent = os.open(protected_path(path.parent), os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fd = os.open(
                path.name,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
                0o600,
                dir_fd=parent,
            )
        except FileExistsError:
            pass
        else:
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
        require(_private_bytes(path) == raw)
        os.fsync(parent)
    finally:
        os.close(parent)


def _fsync_directory(path):
    from tools.catruler_queue_supervisor import protected_path

    fd = os.open(protected_path(path), os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        opened = os.fstat(fd)
        current = path.lstat()
        require(
            stat.S_ISDIR(opened.st_mode)
            and opened.st_uid == 0
            and not opened.st_mode & 0o022
            and os.path.samestat(opened, current)
        )
        os.fsync(fd)
    finally:
        os.close(fd)


def _exchange(first, second):
    require(first.parent == second.parent)
    fd = os.open(first.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        rename = ctypes.CDLL(None, use_errno=True).renameat2
        if rename(fd, os.fsencode(first.name), fd, os.fsencode(second.name), 2):
            raise OSError(ctypes.get_errno(), "protected exchange failed")
        os.fsync(fd)
    finally:
        os.close(fd)


def _native(path, spec, raw_manifest, seal, receipt_digest):
    from hashlib import file_digest

    from tools import catruler_queue_supervisor as supervisor

    require("sha256:" + digest(raw_manifest) == spec.image)
    manifest = json.loads(raw_manifest, object_pairs_hook=_pairs)
    worker = pwd.getpwnam(supervisor.USER)
    gid = worker.pw_gid
    require(
        worker.pw_uid > 0
        and gid > 0
        and manifest["worker"] == dict(name=supervisor.USER, uid=worker.pw_uid, gid=gid)
    )
    interpreter = manifest["system_interpreter"]
    binary = supervisor.protected_path(Path(interpreter["path"]))
    info = binary.lstat()
    require(
        binary.is_absolute()
        and stat.S_ISREG(info.st_mode)
        and not info.st_uid
        and not info.st_mode & 0o022
        and os.access(binary, os.X_OK)
        and manifest["fixed_links"]["venv/bin/python"]["target"] == str(binary)
    )
    with binary.open("rb") as stream:
        require(file_digest(stream, "sha256").hexdigest() == interpreter["sha256"])
    receipt = path / "native-stage-receipt.json"
    st = receipt.lstat()
    require(
        stat.S_ISREG(st.st_mode)
        and st.st_size <= 16384
        and (st.st_uid, st.st_gid, st.st_nlink, stat.S_IMODE(st.st_mode))
        == (0, gid, 1, 0o640)
        and digest(receipt.read_bytes()) == receipt_digest
    )
    record = json.loads(receipt.read_bytes(), object_pairs_hook=_pairs)
    inode = path.stat()
    require(
        record["source"] == spec.source
        and record["tree"] == spec.identity_source_tree
        and record["native_content_id"] == spec.image
        and record["native_manifest_sha256"] == digest(raw_manifest)
        and record["stage_inode"] == [inode.st_dev, inode.st_ino]
        and (record["worker_uid"], record["worker_gid"]) == (worker.pw_uid, gid)
    )
    files, directories, links = set(), set(), set()
    for base, dirs, names in os.walk(path, followlinks=False, onerror=_raise_error):
        root = Path(base)
        rel = root.relative_to(path).as_posix()
        info = root.lstat()
        require(
            stat.S_ISDIR(info.st_mode)
            and info.st_uid == 0
            and info.st_gid == gid
            and stat.S_IMODE(info.st_mode) == manifest["directories"][rel]["mode"]
            and not info.st_mode & 0o022
        )
        directories.add(rel)
        require(all(not (root / directory).is_symlink() for directory in dirs))
        for name in names:
            leaf = root / name
            rel = leaf.relative_to(path).as_posix()
            st = leaf.lstat()
            require(st.st_uid == 0 and st.st_gid == gid)
            if stat.S_ISLNK(st.st_mode):
                require(os.readlink(leaf) == manifest["fixed_links"][rel]["target"])
                links.add(rel)
                continue
            require(
                stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and not st.st_mode & 0o022
            )
            if rel == "native-stage-receipt.json":
                continue
            meta = manifest["files"][rel]
            require(
                (st.st_size, stat.S_IMODE(st.st_mode)) == (meta["bytes"], meta["mode"])
            )
            with leaf.open("rb") as stream:
                require(file_digest(stream, "sha256").hexdigest() == meta["sha256"])
            files.add(rel)
    require(
        files == manifest["files"].keys()
        and directories == manifest["directories"].keys()
        and links == manifest["fixed_links"].keys()
    )
    supervisor.bundle_identity(spec, seal, root=path)


def _raise_error(exc):
    raise exc


def _file_layout(live, staged, old_hash, new_bytes, *, create=False):
    live_bytes = _private_bytes(live)
    if digest(live_bytes) == old_hash:
        if create:
            _persist(staged, new_bytes)
        require(_private_bytes(staged) == new_bytes)
        return False
    require(live_bytes == new_bytes and digest(_private_bytes(staged)) == old_hash)
    return True


async def _commit_or_reconcile(transaction, pristine):
    try:
        await transaction(write=pristine)
    except (DBAPIError, TimeoutError, OSError):
        # The probe takes the same base and target locks before reporting absence.
        if not await transaction(write=False, probe=True):
            require(pristine)
            await transaction(write=True)


def _activation_status(intent, receipt, raw):
    if os.path.lexists(receipt):
        require(_private_bytes(intent) == _private_bytes(receipt) == raw)
        return "resume_stock_previously_started"
    if os.path.lexists(intent):
        require(_private_bytes(intent) == raw)
        return "resume_stock_activation_unknown"
    return None


def _start_and_record(sup, receipt, raw):
    try:
        sup.check_output(["/usr/bin/systemctl", "start", _UNIT])
        state = sup.check_output(
            [
                "/usr/bin/systemctl",
                "show",
                "--property=ActiveState,MainPID,UnitFileState,NRestarts",
                _UNIT,
            ]
        )
        state = dict(line.split("=", 1) for line in state.splitlines())
        require(
            state["ActiveState"] == "active"
            and int(state["MainPID"]) > 0
            and state["UnitFileState"] == "disabled"
            and state["NRestarts"] == "0"
        )
        _persist(receipt, raw)
    except Exception:
        return "resume_stock_activation_unknown"
    return "resume_stock_started"


async def resume_stock(engine, admin, old_plan, args):
    from tools import catruler_queue_supervisor as sup

    operation = args.operation_id
    old, new = old_plan.control, load_plan(args.successor_fd).control
    require(
        operation is not None
        and operation.int
        and admin["database"] == old.database == new.database
    )
    request_raw = read_protected_fd(args.resume_fd, 65536)
    req = json.loads(request_raw, object_pairs_hook=_pairs)
    require(
        set(req)
        == {
            "operation_id",
            "old_plan_sha256",
            "old_bundle_sha256",
            "old_grant_sha256",
            "old_grant",
            "evidence",
            "activation",
            "database",
            "database_oid",
            "old_receipt_sha256",
            "new_receipt_sha256",
        }
        and req["database"] == admin["database"]
        and type(req["database_oid"]) in (int,)
        and 0 < req["database_oid"] <= 0xFFFFFFFF
        and req["operation_id"] == str(operation)
        and req["activation"] == "start-once"
    )
    require(digest(read_protected_fd(args.plan_fd, 65536)) == req["old_plan_sha256"])
    plan_bytes = read_protected_fd(args.successor_fd, 65536)
    bundle_bytes = read_protected_fd(args.bundle_fd, 4_000_000)
    manifests = [
        read_protected_fd(fd, 4_000_000)
        for fd in (args.old_manifest_fd, args.new_manifest_fd)
    ]
    inputs = dict(
        request=digest(request_raw),
        successor=digest(plan_bytes),
        bundle=digest(bundle_bytes),
        marker=digest(admin["marker"].encode()),
        database=admin["database"],
        oid=req["database_oid"],
        role=admin["role"],
        host=admin["host"],
        port=admin["port"],
        old_native=digest(manifests[0]),
        new_native=digest(manifests[1]),
    )
    c, grant = continuation(
        old, new, req["old_grant"], req["evidence"], operation, _sha_json(inputs)
    )
    raw = canonical(
        dict(
            inputs=inputs,
            operation=str(operation),
            old_plan=old.plan_hash(),
            new_plan=new.plan_hash(),
            grant=c["grant_digest"],
            continuation=c["continuation_digest"],
            activation=req["activation"],
        )
    )
    prefix = "resume-stock-" + str(operation)
    intent = sup.BILLING_STATE / (prefix + ".intent")
    activation = sup.BILLING_STATE / (prefix + ".start")
    staged = sup.BUNDLE.with_name(prefix + ".release")
    layout = [
        (sup.CONFIG / name, sup.CONFIG / (prefix + "." + name), req[pin], data)
        for name, pin, data in (
            ("plan.json", "old_plan_sha256", plan_bytes),
            ("bundle.json", "old_bundle_sha256", bundle_bytes),
            ("stock-refresh.json", "old_grant_sha256", canonical(grant)),
        )
    ]
    receipt = intent.with_suffix(".started")

    if os.path.lexists(activation):
        require(_private_bytes(intent) == raw)
        return _activation_status(activation, receipt, raw)

    async def transaction(write, probe=False):
        return await _resume_transaction(
            engine,
            admin,
            old,
            new,
            req["old_grant"],
            c,
            grant,
            write=write,
            oid=req["database_oid"],
            probe=probe,
        )

    with ExitStack() as owner:
        with sup._effect_fence() as fence:
            _persist(intent, raw)
            lock = sup.open_fd(intent, owner)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            prior = _activation_status(activation, receipt, raw)
            if prior:
                return prior
            unit_hash = _stopped(sup)
            sup.cleanup_stale_preflights(fence)
            states = [_file_layout(*item, create=True) for item in layout]

            def original_bytes(index):
                live, pending, _, _ = layout[index]
                return _private_bytes(pending if states[index] else live)

            require(
                json.loads(original_bytes(2), object_pairs_hook=_pairs)
                == req["old_grant"]
            )
            seals = [
                json.loads(data, object_pairs_hook=_pairs)
                for data in (original_bytes(1), bundle_bytes)
            ]
            # Keep both directory inodes across exchange, including a lost exchange ACK.
            identity_file = intent.with_suffix(".directories")

            def identity(path):
                st = sup.protected_path(path).lstat()
                require(
                    stat.S_ISDIR(st.st_mode)
                    and not st.st_uid
                    and not st.st_mode & 0o022
                )
                return [st.st_dev, st.st_ino]

            pair = [identity(p) for p in (sup.BUNDLE, staged)]
            require(pair[0] != pair[1] and pair[0][0] == pair[1][0])
            if not os.path.lexists(identity_file):
                require(not any(states))
                _persist(identity_file, canonical(pair))
            identities = json.loads(_private_bytes(identity_file))
            require(pair == identities or pair[::-1] == identities)
            swapped = pair != identities
            for path, spec, manifest, seal, receipt_pin in zip(
                (staged, sup.BUNDLE) if swapped else (sup.BUNDLE, staged),
                (old, new),
                manifests,
                seals,
                (req["old_receipt_sha256"], req["new_receipt_sha256"]),
                strict=True,
            ):
                _native(path, spec, manifest, seal, receipt_pin)
                require(
                    digest((path / "deploy/catruler-queue" / _UNIT).read_bytes())
                    == unit_hash
                )
            require(
                digest(Path(__file__).read_bytes())
                == seals[1]["files"]["tools/catruler_queue_install.py"]
            )
            policy = json.loads(
                _private_bytes(sup.CONFIG / "local.json"), object_pairs_hook=_pairs
            )
            require(policy["queue_marker"] == admin["marker"])
            sup.check_local(new if swapped else old, policy, seals[int(swapped)])
            fence.vacant()
            require(_stopped(sup) == unit_hash)
            worker_db = sup.read_json(sup.CONFIG / "roles.json", owner)["queue_db"]
            require(
                all(
                    worker_db[k] == admin[k]
                    for k in ("database", "host", "port", "marker")
                )
                and worker_db["role"] == new.db_role
            )
            await _commit_or_reconcile(transaction, not swapped and not any(states))
            if not swapped:
                _exchange(sup.BUNDLE, staged)
            require([identity(staged), identity(sup.BUNDLE)] == identities)
            for item in layout:
                if not _file_layout(*item):
                    _exchange(item[0], item[1])
                require(_file_layout(*item))
            _native(sup.BUNDLE, new, manifests[1], seals[1], req["new_receipt_sha256"])
            require(_stopped(sup) == unit_hash)
            # Standalone preflight obtains its own shared lock, using installed code.
            fcntl.flock(fence.lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            result = await asyncio.to_thread(
                subprocess.run,
                [
                    str(sup.PYTHON),
                    "-s",
                    "-B",
                    "-m",
                    "tools.catruler_queue_supervisor",
                    "--preflight",
                ],
                cwd=sup.BUNDLE,
                env=sup._ENV,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=150,
                check=True,
            )
            require(result.stdout == b"preflight_ok\n")
            fcntl.flock(fence.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fence.vacant()
            require(
                _stopped(sup) == unit_hash
                and all(_file_layout(*item) for item in layout)
                and [identity(staged), identity(sup.BUNDLE)] == identities
            )
            await transaction(False)
            # A replay can observe an exchange whose parent sync never completed.
            _fsync_directory(sup.BUNDLE.parent)
            _fsync_directory(sup.CONFIG)
            _persist(activation, raw)
        # A previous start intent always holds, including an unknown manager reply.
        return _start_and_record(sup, receipt, raw)


async def execute(args):
    engine = None
    try:
        require(os.geteuid() == 0)
        plan = load_plan(args.plan_fd)
        require((args.phase == "pilot") == bool(plan.run))
        admin = _db(
            json.loads(read_protected_fd(args.admin_fd, 8192), object_pairs_hook=_pairs)
        )
        engine = _engine(admin)
        if args.phase == "resume-stock":
            return await resume_stock(engine, admin, plan, args)
        async with asyncio.timeout(30):
            if args.phase in ("retire-control", "quarantine-generation"):
                reason = (
                    UNSTARTED
                    if args.phase == "retire-control"
                    else GENERATION_UNRESOLVED
                )
                return await retire_control(engine, admin, plan, reason=reason)
            return await materialize(engine, admin, plan)
    except Exception:
        return "install_not_admitted"
    finally:
        if engine is not None:
            try:
                await engine.dispose()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "phase",
        choices=(
            "control",
            "pilot",
            "retire-control",
            "quarantine-generation",
            "resume-stock",
        ),
    )
    parser.add_argument("--plan-fd", type=int, required=True)
    parser.add_argument("--admin-fd", type=int, required=True)
    parser.add_argument("--operation-id", type=UUID)
    for flag in ("successor", "resume", "bundle", "old-manifest", "new-manifest"):
        parser.add_argument("--" + flag + "-fd", type=int)
    status = asyncio.run(execute(parser.parse_args()))
    print(status)
    return int(status in ("install_not_admitted", "resume_stock_activation_unknown"))


if __name__ == "__main__":
    raise SystemExit(main())
