"""PostgreSQL transactions end at each method boundary; adapters stay outside."""

from datetime import datetime, timedelta
from uuid import uuid4

from sqlalchemy import BigInteger, LargeBinary, String, bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .child_protocol import PrepTicket
from .derivative_guard import DerivativeHoldError, derivative_key
from .domain import (
    _WALL_EVENTS,
    Claim,
    Evidence,
    Material,
    Proof,
    Receipt,
    Result,
    Slot,
    WallEvent,
    digest,
    utc,
    valid_post_id,
)

# All SQL choices are compile-time constants, not caller text.
_MATCH = "a.target=:target AND a.due=:due AND a.owner=:owner AND a.epoch=:epoch"
_PREDECESSOR = """(NOT EXISTS (
    SELECT 1 FROM publication_f6.appointment earlier
    WHERE earlier.target=a.target AND earlier.due<a.due AND earlier.state<>'confirmed'
      AND NOT EXISTS (SELECT 1 FROM publication_f6.retired_control_valid retired
                      WHERE (retired.target,retired.due)=(earlier.target,earlier.due))
) AND (a.predecessor IS NULL OR EXISTS (
    SELECT 1 FROM publication_f6.appointment prior
    WHERE prior.target=a.target AND prior.due=a.predecessor AND prior.state='confirmed'
)))"""

_IDENTITY_PREDECESSOR = """(NOT EXISTS (
    SELECT 1 FROM publication_f6.appointment earlier
    WHERE earlier.target=a.target AND earlier.due<a.due AND (
      earlier.state<>'confirmed' OR (
          EXISTS (SELECT 1 FROM publication_f6.vk_identity_policy p WHERE (p.target,p.due)=(earlier.target,earlier.due))
          AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_identity_confirmed ic WHERE (ic.target,ic.due,ic.known_post)=(earlier.target,earlier.due,earlier.post_id) AND ic.content_status='exact_ref_match')
      ))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.retired_control_valid retired
                      WHERE (retired.target,retired.due)=(earlier.target,earlier.due))
) AND (a.predecessor IS NULL OR EXISTS (
    SELECT 1 FROM publication_f6.appointment prior
    WHERE prior.target=a.target AND prior.due=a.predecessor AND prior.state='confirmed'
      AND (NOT EXISTS (SELECT 1 FROM publication_f6.vk_identity_policy p WHERE (p.target,p.due)=(prior.target,prior.due))
           OR EXISTS (SELECT 1 FROM publication_f6.vk_identity_confirmed ic WHERE (ic.target,ic.due,ic.known_post)=(prior.target,prior.due,prior.post_id) AND ic.content_status='exact_ref_match'))
)))"""


class _ClaimBoundaryMovedError(Exception):
    """An atomic claim attempt must roll back without any quota debit."""


async def _stock_exclusion(conn, *, allow_legacy=False):
    marker, helper, can_read = (
        await conn.execute(
            text(
                """
        SELECT to_regclass('publication_f6.stock_plan') IS NOT NULL,
               h.oid IS NOT NULL,
               has_function_privilege(h.oid,'EXECUTE')
        FROM (SELECT to_regprocedure('publication_f6.is_stock_key_v1(text,timestamp with time zone)') AS oid) h
    """
            )
        )
    ).one()
    if marker != helper:
        raise _ClaimBoundaryMovedError("incomplete stock marker")
    if not marker:
        return "FALSE"
    if can_read is True:
        return "publication_f6.is_stock_key_v1(a.target,a.due)"
    if not allow_legacy:
        raise _ClaimBoundaryMovedError("stock marker unavailable")
    # Older roles may only see the immutable identity roster. Stock markers
    # require a policy on insertion, so exclude all policy keys for those roles.
    readable_policy = (
        await conn.execute(
            text(
                """SELECT EXISTS (
                    SELECT FROM pg_catalog.pg_class c
                    WHERE c.oid=to_regclass('publication_f6.vk_identity_policy')
                      AND c.relkind='r' AND NOT c.relrowsecurity
                      AND has_column_privilege(c.oid,'target','SELECT')
                      AND has_column_privilege(c.oid,'due','SELECT')
                )"""
            )
        )
    ).scalar_one()
    if readable_policy is True:
        return """EXISTS (SELECT FROM publication_f6.vk_identity_policy p
                          WHERE (p.target,p.due)=(a.target,a.due))"""
    raise _ClaimBoundaryMovedError("stock marker unavailable")


async def stock_marked(conn, target, due, *, allow_legacy=False):
    exclusion = await _stock_exclusion(conn, allow_legacy=allow_legacy)
    if exclusion == "FALSE":
        return False
    marked = (
        await conn.execute(
            text(
                f"""SELECT {exclusion} FROM (
                    SELECT CAST(:target AS text) AS target,
                           CAST(:due AS timestamptz) AS due
                ) a"""
            ),
            dict(target=target, due=due),
        )
    ).scalar_one()
    if marked is not True and marked is not False:
        raise _ClaimBoundaryMovedError("invalid stock marker")
    return marked


class Queue:
    bridge_fixture = False
    resume_generation = False

    def __init__(self, engine: AsyncEngine, *, fixture_clock=None):
        if engine.echo or not engine.sync_engine.hide_parameters:
            raise ValueError("queue requires hidden SQL parameters and disabled echo")
        self.engine = engine
        self.fixture_clock = fixture_clock
        self.exact_prep_due = None

    async def _now(self, conn: AsyncConnection) -> datetime:
        if self.fixture_clock is not None:
            return utc(self.fixture_clock())
        return (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()

    @staticmethod
    async def _event(conn, target, due, at, kind, *, diagnostic_v3=None):
        if diagnostic_v3 is not None:
            await conn.execute(
                text(
                    "INSERT INTO publication_f6.event(target,due,at,kind,diagnostic_v3) VALUES (:target,:due,:at,:kind,:diagnostic_v3)"
                ),
                dict(
                    target=target,
                    due=due,
                    at=at,
                    kind=kind,
                    diagnostic_v3=diagnostic_v3,
                ),
            )
            return
        await conn.execute(
            text(
                "INSERT INTO publication_f6.event(target,due,at,kind) VALUES (:target,:due,:at,:kind)"
            ),
            dict(target=target, due=due, at=at, kind=kind),
        )

    @staticmethod
    def _identity(claim: Claim) -> dict:
        return dict(
            target=claim.target, due=claim.due, owner=claim.owner, epoch=claim.epoch
        )

    async def schedule(self, slots: tuple[Slot, ...]) -> int:
        if len(slots) > 336:
            raise ValueError("materialization bound exceeded")
        async with self.engine.begin() as conn:
            return await self.schedule_locked(conn, slots)

    async def schedule_locked(self, conn, slots: tuple[Slot, ...]) -> int:
        """Materialize inside an existing administrator transaction."""
        if len(slots) > 336:
            raise ValueError("materialization bound exceeded")
        added = 0
        now = await self._now(conn)
        for slot in slots:
            p = slot.params()
            if p["due"] < now:
                continue
            new = await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor)
                VALUES (:target,:due,:prepare_at,:deadline,:predecessor)
                ON CONFLICT (target,due) DO NOTHING RETURNING due
                """
                ),
                p,
            )
            if new.scalar_one_or_none() is not None:
                await self._event(conn, slot.target, slot.due, now, "scheduled")
                added += 1
        return added

    async def _gate(self, conn, e: Evidence, now: datetime):
        if e.free is not True or e.scoped is not True or utc(e.expires) <= now:
            return None
        # SHARE prevents unarming/restore ownership change while admitting a claim;
        # it is released before any remote work.
        result = await conn.execute(
            text(
                """
            SELECT publication_f6.claim_policy_limit(
                :target,:epoch,:group,:bridge_fixture,:account,:model
            )
            """
            ),
            dict(
                target=e.target,
                epoch=e.epoch,
                account=e.account,
                model=e.model,
                group=e.group_id,
                bridge_fixture=self.bridge_fixture,
            ),
        )
        return result.scalar_one_or_none()

    async def claim_prep(self, e: Evidence, *, lease: timedelta) -> Claim | None:
        if not timedelta(seconds=1) <= lease <= timedelta(minutes=10):
            raise ValueError("invalid prep lease")
        return await self._claim(e, prep_lease=lease)

    async def claim_send(self, e: Evidence) -> Claim | None:
        try:
            return await self._claim(e, prep_lease=None)
        except _ClaimBoundaryMovedError:
            return None

    async def _claim(
        self, e: Evidence, *, prep_lease: timedelta | None
    ) -> Claim | None:
        prep = prep_lease is not None
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            allowance = await self._gate(conn, e, now)
            if allowance is None:
                return None
            where = (
                """a.prepare_at <= :now AND a.prep_attempts < 2 AND
                (a.state='pending' OR (a.state='preparing' AND NOT a.prepare_started AND a.lease_until<=:now))"""
                if prep
                else "a.state='ready' AND a.due<=:now"
            )
            if prep and self.resume_generation:
                where = """a.prepare_at<=:now AND a.prep_attempts<2 AND
                  (a.state='pending' OR (a.state='preparing' AND a.lease_until<=:now
                  AND a.epoch=:epoch AND a.wall_group_id=:group AND
                  (NOT a.prepare_started OR (
                    (SELECT count(*) FROM publication_f6.generation_item i
                     WHERE (i.target,i.due)=(a.target,a.due))=5 AND NOT EXISTS (
                     SELECT FROM publication_f6.generation_item i
                     WHERE (i.target,i.due)=(a.target,a.due)
                       AND i.status NOT IN ('planned','ready'))))))"""
            if prep and self.bridge_fixture:
                where = """a.prepare_at<=:now AND a.prep_attempts<2 AND
                  (a.state='pending' OR (a.state='preparing' AND a.lease_until<=:now
                  AND a.epoch=:epoch AND a.wall_group_id=:group AND
                  (NOT a.prepare_started OR (a.fixture_checkpoint IS NOT NULL AND NOT EXISTS (
                    SELECT FROM publication_f6.fixture_item i WHERE (i.target,i.due)=(a.target,a.due)
                    AND NOT i.completed)))))"""
            p = dict(target=e.target, now=now, epoch=e.epoch, group=e.group_id)
            exclusion = await _stock_exclusion(conn, allow_legacy=True)
            where += f" AND NOT ({exclusion})"
            if prep and self.exact_prep_due is not None:
                p["exact_prep_due"] = self.exact_prep_due
                where += " AND a.due=:exact_prep_due"
            if not prep:
                p["epoch"] = e.epoch
                where += " AND a.epoch=:epoch"
            columns = "a.due" if prep else "a.due,a.frames,a.caption,a.frame_hashes"
            query = text(
                f"""
                SELECT {columns} FROM publication_f6.appointment a
                WHERE a.target=:target AND a.deadline>:now AND {where} AND {_PREDECESSOR}
                ORDER BY a.due FOR UPDATE OF a SKIP LOCKED LIMIT 1
            """
            )
            row = (await conn.execute(query, p)).mappings().one_or_none()
            if row is None:
                return None
            if await derivative_key(conn, e.target, row["due"]):
                return None
            now = await self._now(conn)
            if utc(e.expires) <= now:
                return None
            owner = uuid4()
            lease_until = now + prep_lease if prep_lease is not None else None
            p.update(
                due=row["due"],
                owner=owner,
                epoch=e.epoch,
                lease=lease_until,
                now=now,
                group=e.group_id,
            )
            if prep:
                quota = await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.prep_budget(account,utc_day,used)
                    VALUES (:account,:day,1)
                    ON CONFLICT (account,utc_day) DO UPDATE SET used=prep_budget.used+1
                    WHERE prep_budget.used < :limit RETURNING used
                    """
                    ),
                    dict(account=e.account, day=utc(now).date(), limit=allowance),
                )
                if quota.scalar_one_or_none() is None:
                    return None
                change = "state='preparing', lease_until=:lease, prepare_started=false, prep_attempts=prep_attempts+1"
                event = "preparing"
                bound = "prepare_at<=:now AND deadline>:now"
                material = None
            else:
                material = Material(tuple(map(bytes, row["frames"])), row["caption"])
                try:
                    valid = material.hashes() == tuple(row["frame_hashes"])
                except ValueError:
                    valid = False
                if not valid:
                    await conn.execute(
                        text(
                            """
                        UPDATE publication_f6.appointment SET state='missed'
                        WHERE target=:target AND due=:due
                        """
                        ),
                        p,
                    )
                    await self._event(
                        conn, e.target, row["due"], now, "invalid_material"
                    )
                    return None
                change = "state='intent',lease_until=NULL"
                event = "intent"
                bound = "due<=:now AND deadline>:now"
            result = await conn.execute(
                text(
                    f"""
                UPDATE publication_f6.appointment SET {change}, owner=:owner, epoch=:epoch, wall_group_id=:group
                WHERE target=:target AND due=:due AND {bound} RETURNING due
            """
                ),
                p,
            )
            if result.scalar_one_or_none() is None:
                return None
            await self._event(conn, e.target, row["due"], now, event)
            return Claim(e.target, row["due"], owner, e.epoch, e.group_id, material)

    @staticmethod
    def _exact_prep_params(spec, e, now):
        return dict(
            target=e.target,
            due=spec.due,
            prepare=spec.prepare_at,
            deadline=spec.deadline,
            digest=spec.plan_hash(),
            epoch=e.epoch,
            group=e.group_id,
            account=e.account,
            db=spec.database,
            role=spec.db_role,
            now=now,
        )

    async def claim_pending_prep(self, spec, e: Evidence):
        """One strict live claim; the return crosses the transaction ACK boundary."""
        if not spec.stock() or spec.marked_stock():
            return "not_admitted", None
        try:
            async with self.engine.begin() as conn:
                await conn.execute(text("SET LOCAL lock_timeout='500ms'"))
                if await stock_marked(conn, e.target, spec.due) or await derivative_key(
                    conn, e.target, spec.due
                ):
                    return "not_admitted", None
                now = await self._now(conn)
                p = self._exact_prep_params(spec, e, now)
                limit = await self._gate(conn, e, now)
                if type(limit) not in (int,) or limit <= 0:
                    return "not_admitted", None
                row = (
                    await conn.execute(
                        text(
                            f"""
                    SELECT a.state,
                      (a.owner IS NULL AND a.epoch IS NULL AND a.wall_group_id IS NULL
                       AND a.lease_until IS NULL AND a.prep_attempts=0 AND NOT a.prepare_started
                       AND NOT a.dispatch_started AND a.caption IS NULL AND a.frames IS NULL
                       AND a.frame_hashes IS NULL AND a.bridge_refs IS NULL
                       AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
                       AND a.post_id IS NULL AND a.accepted_at IS NULL
                       AND NOT EXISTS (SELECT 1 FROM publication_f6.event event
                           WHERE (event.target,event.due)=(a.target,a.due)
                           AND event.kind<>'scheduled')
                       AND NOT EXISTS (SELECT 1 FROM publication_f6.generation_item i
                           WHERE (i.target,i.due)=(a.target,a.due))
                       AND NOT EXISTS (SELECT 1 FROM publication_f6.caption_attempt c
                           WHERE (c.target,c.due)=(a.target,a.due))
                       AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent v
                           WHERE (v.target,v.due)=(a.target,a.due))
                       AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run v
                           WHERE (v.target,v.due)=(a.target,a.due))) AS untouched
                    FROM publication_f6.appointment a
                    JOIN publication_f6.runtime_arm arm USING (target,due)
                    WHERE (a.target,a.due,a.prepare_at,a.deadline)=(:target,:due,:prepare,:deadline)
                      AND arm.plan_hash=:digest AND arm.enabled AND {_PREDECESSOR}
                      AND current_database()=:db AND current_user=:role AND session_user=:role
                    FOR UPDATE OF a NOWAIT
                """
                        ),
                        p,
                    )
                ).one_or_none()
                if row is None or await derivative_key(conn, e.target, spec.due):
                    return "not_admitted", None
                if row.state == "ready":
                    return "standby", None
                if row.state != "pending" or row.untouched is not True:
                    return "prep_unresolved", None
                now = utc(await self._now(conn))
                if not spec.prepare_at <= now < min(spec.due, utc(e.expires)):
                    return "standby", None
                day = now.date()
                quota = await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.prep_budget(account,utc_day,used)
                    VALUES (:account,:day,1)
                    ON CONFLICT (account,utc_day) DO UPDATE SET used=prep_budget.used+1
                    WHERE prep_budget.used < :limit RETURNING used
                """
                    ),
                    dict(account=e.account, day=day, limit=limit),
                )
                after = utc(await self._now(conn))
                if after.date() != day or not spec.prepare_at <= after < min(
                    spec.due, utc(e.expires)
                ):
                    raise _ClaimBoundaryMovedError
                if quota.scalar_one_or_none() is None:
                    result = "prep_budget_exhausted", PrepTicket(spec.plan_hash(), day)
                else:
                    owner = uuid4()
                    lease = min(
                        after + timedelta(seconds=150), spec.due, utc(e.expires)
                    )
                    write = await conn.execute(
                        text(
                            """
                        UPDATE publication_f6.appointment SET state='preparing',
                          owner=:owner, epoch=:epoch, wall_group_id=:group,
                          lease_until=:lease, prep_attempts=prep_attempts+1
                        WHERE target=:target AND due=:due AND state='pending'
                          AND prepare_at=:prepare AND deadline=:deadline
                        RETURNING due
                    """
                        ),
                        p | dict(owner=owner, lease=lease),
                    )
                    if write.scalar_one_or_none() is None:
                        # The debit must never survive absent owner/event.
                        raise _ClaimBoundaryMovedError
                    await self._event(conn, e.target, spec.due, after, "preparing")
                    result = "prep_claimed", PrepTicket(
                        spec.plan_hash(), day, owner, lease
                    )
            return result
        except _ClaimBoundaryMovedError:
            return "prep_busy", None
        except DerivativeHoldError:
            return "not_admitted", None
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) == "55P03":
                return "prep_busy", None
            return "prep_unresolved", None

    async def current_pending_prep_claim(
        self, spec, e: Evidence, ticket: PrepTicket, *, started=False
    ):
        if (
            not spec.stock()
            or type(ticket) is not PrepTicket
            or ticket.plan != spec.plan_hash()
            or ticket.owner is None
        ):
            return False
        async with self.engine.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            if await derivative_key(conn, e.target, spec.due):
                return False
            now = utc(await self._now(conn))
            if not spec.prepare_at <= now < min(spec.due, ticket.lease, utc(e.expires)):
                return False
            p = self._exact_prep_params(spec, e, now)
            match = await conn.execute(
                text(
                    f"""
                SELECT EXISTS (
                  SELECT 1 FROM publication_f6.appointment a
                  JOIN publication_f6.runtime_arm arm USING (target,due)
                  JOIN publication_f6.target t ON t.name=a.target
                  WHERE (a.target,a.due,a.prepare_at,a.deadline,a.epoch,a.wall_group_id,a.owner,a.lease_until)
                    =(:target,:due,:prepare,:deadline,:epoch,:group,:owner,:lease)
                    AND arm.plan_hash=:digest AND arm.enabled AND a.state='preparing'
                    AND a.prep_attempts=1 AND NOT a.dispatch_started
                    AND (CAST(:started AS boolean) IS NULL OR a.prepare_started=:started)
                    AND t.epoch=:epoch AND t.wall_group_id=:group
                    AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture
                    AND t.free_account=:account AND t.free_model=:model
                    AND current_database()=:db AND current_user=:role AND session_user=:role
                    AND EXISTS (SELECT 1 FROM publication_f6.event event
                      WHERE (event.target,event.due)=(a.target,a.due) AND event.kind='preparing'
                      AND (event.at AT TIME ZONE 'UTC')::date=:day)
                    AND {_PREDECESSOR}
                )
            """
                ),
                p
                | dict(
                    owner=ticket.owner,
                    lease=ticket.lease,
                    day=ticket.day,
                    model=e.model,
                    started=started,
                ),
            )
            return match.scalar_one() is True

    async def prep_fence(self, claim: Claim, e: Evidence) -> bool:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            p = self._identity(claim) | dict(now=now, expires=utc(e.expires))
            clock = (
                "CAST(:now AS timestamptz)"
                if self.fixture_clock is not None
                else "clock_timestamp()"
            )
            row = await conn.execute(
                text(
                    f"""
                UPDATE publication_f6.appointment a SET prepare_started=true
                WHERE {_MATCH} AND a.state='preparing' AND NOT a.prepare_started
                  AND a.prepare_at<={clock} AND a.deadline>{clock}
                  AND a.lease_until>{clock} AND CAST(:expires AS timestamptz)>{clock}
                  AND {_PREDECESSOR}
                RETURNING due
            """
                ),
                p,
            )
            if row.scalar_one_or_none() is None:
                return False
            await self._event(conn, claim.target, claim.due, now, "prepare_started")
            return True

    async def finish_prep(self, claim: Claim, e: Evidence, material: Material) -> bool:
        hashes = material.hashes()
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            return await self._finish_prep_locked(conn, claim, material, hashes, now)

    async def _finish_prep_locked(self, conn, claim, material, hashes, now):
        stmt = text(
            f"""
            UPDATE publication_f6.appointment a SET state='ready',caption=:caption,
                frames=:frames,frame_hashes=:hashes,lease_until=NULL
            WHERE {_MATCH} AND a.state='preparing' AND a.prepare_started AND a.deadline>:now
              AND a.lease_until>:now AND {_PREDECESSOR}
            RETURNING due
        """
        ).bindparams(
            bindparam("frames", type_=ARRAY(LargeBinary)),
            bindparam("hashes", type_=ARRAY(String)),
        )
        p = self._identity(claim) | dict(
            now=now,
            caption=material.caption,
            frames=list(material.frames),
            hashes=list(hashes),
        )
        if (await conn.execute(stmt, p)).scalar_one_or_none() is None:
            return False
        await self._event(conn, claim.target, claim.due, now, "ready")
        return True

    async def send_fence(self, claim: Claim, e: Evidence) -> bool:
        """Fresh DB gate before injected transport; this cannot fence an external provider."""
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            if utc(e.expires) <= now:
                return False
            p = self._identity(claim) | dict(now=now, expires=utc(e.expires))
            clock = (
                "CAST(:now AS timestamptz)"
                if self.fixture_clock is not None
                else "clock_timestamp()"
            )
            row = await conn.execute(
                text(
                    f"""
                UPDATE publication_f6.appointment a SET dispatch_started=true
                WHERE {_MATCH} AND a.state='intent' AND NOT a.dispatch_started
                  AND a.due<={clock} AND a.deadline>{clock}
                  AND CAST(:expires AS timestamptz)>{clock} AND {_PREDECESSOR}
                RETURNING due
            """
                ),
                p,
            )
            if row.scalar_one_or_none() is not None:
                await self._event(
                    conn, claim.target, claim.due, now, "transport_started"
                )
                return True
            return False

    async def transport_still_allowed(self, claim: Claim, e: Evidence) -> bool:
        """Observe the committed marker/fence again in a separate transaction."""
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ):
                return False
            if await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            p = self._identity(claim) | dict(now=now, expires=utc(e.expires))
            clock = (
                "CAST(:now AS timestamptz)"
                if self.fixture_clock is not None
                else "clock_timestamp()"
            )
            row = await conn.execute(
                text(
                    f"""
                SELECT 1 FROM publication_f6.appointment a
                WHERE {_MATCH} AND a.state='intent' AND a.dispatch_started
                  AND a.due<={clock} AND a.deadline>{clock}
                  AND CAST(:expires AS timestamptz)>{clock} AND {_PREDECESSOR}
            """
                ),
                p,
            )
            return row.scalar_one_or_none() is not None

    async def record_receipt(self, claim: Claim, receipt: Receipt) -> bool:
        result, post = receipt.result, receipt.post_id
        if (
            result is Result.ACCEPTED
            and valid_post_id(post)
            and valid_post_id(receipt.group_id)
            and receipt.group_id == claim.group_id
        ):
            state = "accepted"
        elif result is Result.REJECTED and post is None:
            state = "rejected"
        else:
            state, post = "unknown", None
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            p = self._identity(claim) | dict(state=state, post=post, now=now)
            stmt = text(
                f"""
                UPDATE publication_f6.appointment a SET state=:state,post_id=:post,
                    accepted_at=CASE WHEN :post IS NOT NULL THEN CAST(:now AS timestamptz) END
                WHERE {_MATCH} AND a.state='intent' AND a.dispatch_started
                RETURNING due
            """
            ).bindparams(bindparam("post", type_=BigInteger))
            if (await conn.execute(stmt, p)).scalar_one_or_none() is None:
                return False
            await self._event(conn, claim.target, claim.due, now, state)
            return True

    async def known_acceptance(
        self, target: str, due: datetime
    ) -> tuple[Claim, int] | None:
        """Recover exactly the durably known positive ID; no global or uncertain lookup."""
        async with self.engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        """
                SELECT owner,epoch,post_id,wall_group_id FROM publication_f6.appointment
                WHERE target=:target AND due=:due AND state='accepted'
            """
                    ),
                    dict(target=target, due=utc(due)),
                )
            ).one_or_none()
            if row is None:
                return None
            return (
                Claim(target, utc(due), row.owner, row.epoch, row.wall_group_id),
                row.post_id,
            )

    async def record_proof(self, claim: Claim, proof: Proof) -> bool:
        match = (claim.target, claim.due, claim.owner) == (
            proof.target,
            utc(proof.due),
            proof.owner,
        )
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            row = (
                (
                    await conn.execute(
                        text(
                            f"""
                SELECT a.caption,a.frame_hashes,a.post_id,a.wall_group_id,a.accepted_at FROM publication_f6.appointment a
                WHERE {_MATCH} AND a.state='accepted' FOR UPDATE
            """
                        ),
                        self._identity(claim),
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return False
            valid = (
                match
                and proof.visible is True
                and valid_post_id(proof.post_id)
                and proof.post_id == row["post_id"]
                and valid_post_id(proof.group_id)
                and proof.group_id == claim.group_id == row["wall_group_id"]
                and row["accepted_at"] <= utc(proof.observed_at) <= now
                and now - utc(proof.observed_at) <= timedelta(minutes=2)
                and digest(row["caption"].encode()) == proof.caption_hash
                and tuple(row["frame_hashes"]) == proof.frame_hashes
            )
            if valid:
                await conn.execute(
                    text(
                        f"""
                    UPDATE publication_f6.appointment a SET state='confirmed' WHERE {_MATCH}
                """
                    ),
                    self._identity(claim),
                )
            await self._event(
                conn,
                claim.target,
                claim.due,
                now,
                "confirmed" if valid else "proof_mismatch",
            )
            return valid

    async def sweep(
        self, limit: int = 40, *, slot: tuple[str, datetime] | None = None
    ) -> int:
        if not 1 <= limit <= 100:
            raise ValueError("invalid sweep bound")
        scope = " AND target=:target AND due=:due" if slot is not None else ""
        params = dict(zip(("target", "due"), slot)) if slot is not None else {}
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            rows = (
                await conn.execute(
                    text(
                        f"""
              WITH picked AS MATERIALIZED (
                SELECT target,due,state,prepare_started FROM publication_f6.appointment
                WHERE ((deadline<=:now AND state IN ('pending','preparing','ready','uploading','intent'))
                   OR (state='preparing' AND prepare_started AND lease_until<=:now AND (fixture_checkpoint IS NULL OR prep_attempts>=2))){scope}
                ORDER BY due,target FOR UPDATE SKIP LOCKED LIMIT :limit
              )
              UPDATE publication_f6.appointment a
              SET state=CASE WHEN picked.state='intent' THEN 'unknown'
                WHEN picked.state='uploading' THEN 'upload_unknown'
                WHEN picked.state='preparing' AND picked.prepare_started THEN 'prep_unknown' ELSE 'missed' END
              FROM picked WHERE a.target=picked.target AND a.due=picked.due
              RETURNING a.target,a.due,a.state
            """
                    ),
                    dict(now=now, limit=limit) | params,
                )
            ).all()
            for target, due, state in rows:
                await self._event(conn, target, due, now, state)
            return len(rows)

    async def inspect(self, target: str, *, after: int = 0, limit: int = 40) -> tuple:
        if after < 0 or not 1 <= limit <= 100:
            raise ValueError("invalid inspection bound")
        async with self.engine.connect() as conn:
            return tuple(
                (
                    await conn.execute(
                        text(
                            """
                SELECT seq,due,at,kind FROM publication_f6.operator_events
                WHERE target=:target AND seq>:after ORDER BY seq LIMIT :limit
            """
                        ),
                        dict(target=target, after=after, limit=limit),
                    )
                ).all()
            )

    async def wall_events(
        self, target: str, *, after: int = 0, limit: int = 40
    ) -> tuple[WallEvent, ...]:
        """Project only fixed diagnostics, retaining the original event sequence."""
        if after < 0 or not 1 <= limit <= 100:
            raise ValueError("invalid inspection bound")
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                text(
                    """
                    SELECT seq,due,at,kind FROM publication_f6.operator_events
                    WHERE target=:target AND seq>:after AND kind IN :kinds
                    ORDER BY seq LIMIT :limit
                    """
                ).bindparams(bindparam("kinds", expanding=True)),
                dict(
                    target=target, after=after, kinds=tuple(_WALL_EVENTS), limit=limit
                ),
            )
            return tuple(WallEvent.from_event(target, *row) for row in rows)
