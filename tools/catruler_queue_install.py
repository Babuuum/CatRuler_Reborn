"""Administrative materialization of exactly one control, then an exact nine-post plan."""

import argparse
import asyncio
import json
import os
from dataclasses import dataclass, replace
from datetime import time, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.deployment_resolver import (
    RESOLVER,
    _check_db,
    _db,
    _engine,
    _pairs,
    read_protected_fd,
)
from app.publication_queue.domain import Slot, recurring
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import RuntimeSpec, require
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
            require(spec.valid() and spec.entry_source == RESOLVER)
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
    retired = [r for r in rows if r.retired_occurrence is not None]
    require(tuple(counts) == (len(rows), len(rows), len(retired)))
    require(all(r.retired_occurrence == r.valid_retired for r in retired))
    return [r for r in rows if r.retired_occurrence is None], retired


async def materialize(engine, admin, plan):
    plan.validate()
    spec = plan.control
    require(admin["database"] == spec.database)
    async with engine.begin() as conn:
        await _admission(conn, spec, admin, locked=True)
        init = list(plan.rows())
        existing, retired = await _history(conn, spec.target)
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
            require(
                row == (s.prepare_at, s.deadline, s.plan_hash(), s.epoch, s.occurrence)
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
    committing = False
    try:
        async with engine.begin() as conn:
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
            committing = True
        return "retired"
    except (DBAPIError, TimeoutError, OSError):
        # If acknowledgement is lost, only read once; never retry the write.
        if committing and await _archive_reconcile(engine, admin, spec, reason):
            return "retired"
        raise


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
        "phase", choices=("control", "pilot", "retire-control", "quarantine-generation")
    )
    parser.add_argument("--plan-fd", type=int, required=True)
    parser.add_argument("--admin-fd", type=int, required=True)
    status = asyncio.run(execute(parser.parse_args()))
    print(status)
    return int(status == "install_not_admitted")


if __name__ == "__main__":
    raise SystemExit(main())
