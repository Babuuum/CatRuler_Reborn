"""Marked stock transactions. A returned mutation always means COMMIT ACK."""

from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text

from .derivative_guard import derivative_key
from .domain import Claim, Material, digest
from .generation_adapter import image_fingerprint
from .prep_worker import GenerationQueue, check
from .repository import _IDENTITY_PREDECESSOR
from .stock_timing import CAPTION_SECONDS, CLAIM_WINDOW, IMAGE_SECONDS, cutoff


@dataclass(frozen=True)
class StockAttempt:
    ordinal: int
    number: int
    attempt: UUID
    debit: UUID


@dataclass(frozen=True)
class StockWire:
    attempt: StockAttempt
    at: datetime
    deadline: datetime
    request_hash: str


async def row(conn, sql, p):
    return (await conn.execute(text(sql), p)).mappings().one_or_none()


async def change(conn, sql, p):
    result = await conn.execute(text(sql), p)
    check(result.rowcount == 1)


_SCOPE = (
    """
    SELECT s.*, a.state, a.prepare_at, a.deadline, a.lease_until, a.owner,
           a.prepare_started, a.dispatch_started, a.prep_attempts,
           coalesce(d.effective_expiry,c.effective_expiry,x.expires_at) AS allocation_expires, x.caption_cost, x.image_cost,
           x.spent, x.balance, x.denied, coalesce(d.observed_at,c.observed_at,x.observed_at) AS observed_at,
           coalesce(d.coverage,c.coverage,x.coverage) AS coverage,
           coalesce(d.operation_id,c.operation_id) AS operation_id,
           coalesce(d.base_digest,c.base_digest) AS base_digest,
           c.continuation_digest, coalesce(d.evidence_digest,c.evidence_digest) AS evidence_digest,
           coalesce(d.cost_digest,c.cost_digest) AS cost_digest,
           d.regrant_digest,d.proof_digest,d.opening_spent,
           coalesce(d.absolute_ceiling,x.balance) AS absolute_ceiling
    FROM publication_f6.stock_scope s
    JOIN publication_f6.stock_allowance x USING(provider,account,pool,utc_day)
    JOIN publication_f6.appointment a USING(target,due)
    JOIN publication_f6.runtime_arm r USING(target,due)
    JOIN publication_f6.target t ON t.name=s.target
    LEFT JOIN publication_f6.stock_daily_regrant_v2 d ON (d.target,d.new_due)=(s.target,s.due)
    LEFT JOIN publication_f6.stock_allowance_continuation c ON (c.target,c.new_due)=(s.target,s.due)
    LEFT JOIN publication_f6.stock_scope o ON (o.target,o.due)=(c.target,c.old_due)
    LEFT JOIN publication_f6.retired_control_valid v ON (v.target,v.due)=(o.target,o.due)
    LEFT JOIN publication_f6.retired_control h ON (h.target,h.due)=(o.target,o.due)
    WHERE (s.target,s.due,s.plan_hash,s.occurrence,s.source_tree,s.installed_oci,s.account)
          =(:target,:due,:plan,:occurrence,:tree,:image,:account)
      AND a.prepare_at=:prepare AND a.deadline=:deadline
      AND r.plan_hash=s.plan_hash AND r.enabled
      AND x.units=s.units
      AND ((d.operation_id IS NULL AND c.operation_id IS NULL AND (x.profile,x.allocation_digest)=(s.profile,s.allocation_digest))
        OR ((c.provider,c.account,c.pool,c.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
          AND (o.provider,o.account,o.pool,o.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
          AND (o.units,o.profile,o.allocation_digest)=(x.units,x.profile,x.allocation_digest)
          AND (c.units,c.old_profile,c.base_digest,c.image_cost,c.caption_cost)=
              (x.units,x.profile,x.allocation_digest,x.image_cost,x.caption_cost)
          AND (o.plan_hash,o.occurrence,o.source_tree,o.installed_oci)=
              (c.old_plan,c.old_occurrence,c.old_tree,c.old_image)
          AND (v.plan_hash,v.occurrence)=(c.old_plan,c.old_occurrence)
          AND h.reason='pre_dispatch_unstarted' AND o.claim IS NULL AND o.run IS NULL AND NOT o.held
          AND (s.plan_hash,s.occurrence,s.source_tree,s.installed_oci,s.profile,s.allocation_digest,s.grant_digest)=
              (c.new_plan,c.new_occurrence,c.new_tree,c.new_image,c.new_profile,c.continuation_digest,c.grant_digest)
          AND s.grant_expires<=least(c.effective_expiry,a.deadline))
        OR (c.operation_id IS NULL AND
          (d.provider,d.account,d.pool,d.utc_day,d.units,d.base_digest,d.image_cost,d.caption_cost)=
          (s.provider,s.account,s.pool,s.utc_day,s.units,x.allocation_digest,x.image_cost,x.caption_cost)
          AND (d.new_plan,d.new_occurrence,d.new_tree,d.new_image,d.new_profile,d.regrant_digest,d.grant_digest)=
          (s.plan_hash,s.occurrence,s.source_tree,s.installed_oci,s.profile,s.allocation_digest,s.grant_digest)
          AND d.regrant_digest<>x.allocation_digest
          AND d.opening_spent<=x.spent AND x.spent<=d.absolute_ceiling AND d.absolute_ceiling<=x.balance
          AND s.grant_expires<=least(d.effective_expiry,a.deadline)))
      AND t.epoch=:epoch AND t.wall_group_id=:group AND t.free_account=:account
      AND t.free_model='cf_flux_klein' AND NOT t.bridge_fixture
      AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT a.dispatch_started
      AND (
        (a.state='pending' AND a.owner IS NULL AND a.epoch IS NULL AND a.wall_group_id IS NULL)
        OR (a.epoch=:epoch AND a.wall_group_id=:group AND a.owner=s.claim)
      )
      AND """
    + _IDENTITY_PREDECESSOR
)

_ATTEMPT = """
    SELECT * FROM publication_f6.stock_attempt
    WHERE (target,due,ordinal,attempt_no,attempt,debit,claim,run,epoch)=
          (:target,:due,:ordinal,:number,:attempt,:debit,:owner,:run,:epoch)
"""


class StockRepository(GenerationQueue):
    def __init__(self, engine, spec):
        super().__init__(engine)
        self.spec = spec
        self._reservations = set()
        self._wires = {}
        self._definitive = set()
        self.key = dict(
            target=spec.target,
            due=spec.due,
            plan=spec.plan_hash(),
            occurrence=spec.occurrence,
            tree=spec.identity_source_tree,
            image=spec.image,
            account=spec.generation_account,
            prepare=spec.prepare_at,
            deadline=spec.deadline,
            epoch=spec.epoch,
            group=spec.group,
        )

    async def bound(self, conn, *, locked=False, allowance=True):
        await conn.execute(text("SET LOCAL statement_timeout='2s'"))
        if locked:
            await conn.execute(text("SET LOCAL lock_timeout='1500ms'"))
            await conn.execute(text("SET LOCAL synchronous_commit=on"))
            # One lock order for every mutation, including finish and pool deny.
            # The first statement locks only the shared pool-day row.
            check(
                await row(
                    conn,
                    """
                SELECT x.pool FROM publication_f6.stock_allowance x
                JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
                WHERE (s.target,s.due)=(:target,:due) FOR UPDATE OF x
            """,
                    self.key,
                )
                is not None
            )
            target = await row(
                conn,
                """
                SELECT publication_f6.claim_policy_limit(
                    :target,:epoch,:group,false,:account,'cf_flux_klein'
                ) AS enabled
            """,
                self.key,
            )
            check(target is not None and target.enabled is not None)
        join_limit, from_limit = (
            await conn.execute(
                text(
                    "SELECT current_setting('join_collapse_limit'), "
                    "current_setting('from_collapse_limit')"
                )
            )
        ).one()
        await conn.execute(text("SET LOCAL join_collapse_limit = 1"))
        await conn.execute(text("SET LOCAL from_collapse_limit = 1"))
        scope = await row(
            conn, _SCOPE + (" FOR UPDATE OF a,s" if locked else ""), self.key
        )
        await conn.execute(
            text(
                "SELECT set_config('join_collapse_limit', :join_limit, true), "
                "set_config('from_collapse_limit', :from_limit, true)"
            ),
            {"join_limit": join_limit, "from_limit": from_limit},
        )
        now = await self._now(conn)
        check(
            scope is not None
            and (
                not allowance
                or (
                    not scope.held
                    and not scope.denied
                    and now.date() == scope.utc_day
                    and scope.observed_at
                    <= now
                    < min(scope.allocation_expires, scope.grant_expires)
                )
            )
        )
        return scope, now

    def current(self, scope, now, owner, run=None):
        check(
            scope.state == "preparing"
            and scope.claim == scope.owner == owner
            and scope.lease_until == cutoff(self.spec, "lease")
            and scope.prep_attempts == 1
            and now < cutoff(self.spec, "worker")
            and (run is None or (scope.run == run and scope.prepare_started))
        )

    @staticmethod
    def authority(scope, now, permit, phase, attempt=None):
        check(
            permit.phase == phase
            and permit.attempt == attempt
            and permit.grant == scope.grant_digest
            and permit.day == scope.utc_day
            and permit.until > now
            and permit.owner == scope.claim
        )

    async def claim(self, permit):
        from .stock_ticket import StockTicket

        owner = uuid4()
        lease = cutoff(self.spec, "lease")
        async with self.engine.begin() as conn:
            scope, now = await self.bound(conn, locked=True)
            self.authority(scope, now, permit, "claim")
            check(
                self.spec.prepare_at
                <= now
                < self.spec.prepare_at + timedelta(seconds=CLAIM_WINDOW)
            )
            check(
                scope.claim is None and scope.run is None and scope.state == "pending"
            )
            check(not await derivative_key(conn, self.spec.target, self.spec.due))
            p = self.key | dict(owner=owner, now=now, lease=lease)
            await change(
                conn,
                """
                UPDATE publication_f6.appointment SET state='preparing',owner=:owner,
                    epoch=:epoch,wall_group_id=:group,lease_until=:lease,prep_attempts=1
                WHERE (target,due)=(:target,:due) AND state='pending' AND prep_attempts=0
                  AND NOT prepare_started AND NOT dispatch_started AND caption IS NULL
                  AND frames IS NULL AND bridge_refs IS NULL AND post_id IS NULL
                  AND accepted_at IS NULL AND fixture_checkpoint IS NULL AND fixture_recipe IS NULL
                  AND NOT EXISTS (SELECT FROM publication_f6.generation_item WHERE (target,due)=(:target,:due))
                  AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt WHERE (target,due)=(:target,:due))
                  AND NOT EXISTS (SELECT FROM publication_f6.vk_run WHERE (target,due)=(:target,:due))
                  AND NOT EXISTS (SELECT FROM publication_f6.vk_intent WHERE (target,due)=(:target,:due))
                  AND NOT EXISTS (SELECT FROM publication_f6.event WHERE (target,due)=(:target,:due) AND kind<>'scheduled')
            """,
                p,
            )
            await change(
                conn,
                """
                UPDATE publication_f6.stock_scope SET claim=:owner,claimed_at=:now
                WHERE (target,due)=(:target,:due) AND claim IS NULL
            """,
                p,
            )
            await self._event(conn, self.spec.target, self.spec.due, now, "preparing")
            final = await self._now(conn)
            check(
                final.date() == now.date()
                and final < permit.until
                and final < self.spec.prepare_at + timedelta(seconds=CLAIM_WINDOW)
            )
        return StockTicket(
            self.spec.plan_hash(), self.spec.occurrence, now.date(), owner, lease
        )

    async def verify(self, ticket):
        check(ticket.matches(self.spec))
        async with self.engine.connect() as conn:
            scope, now = await self.bound(conn)
            self.current(scope, now, ticket.owner)
            check(
                ticket.day == scope.utc_day
                and scope.run is None
                and not scope.prepare_started
            )

    async def start(self, ticket, run, recipe, permit):
        check(ticket.matches(self.spec))
        async with self.engine.begin() as conn:
            scope, now = await self.bound(conn, locked=True)
            self.current(scope, now, ticket.owner)
            self.authority(scope, now, permit, "bootstrap")
            check(
                ticket.day == scope.utc_day
                and scope.run is None
                and not scope.prepare_started
            )
            p = self.key | dict(owner=ticket.owner, run=run)
            await change(
                conn,
                """
                UPDATE publication_f6.stock_scope SET run=:run
                WHERE (target,due)=(:target,:due) AND claim=:owner AND run IS NULL
            """,
                p,
            )
            await change(
                conn,
                """
                UPDATE publication_f6.appointment SET prepare_started=true
                WHERE (target,due)=(:target,:due) AND owner=:owner AND NOT prepare_started
            """,
                p,
            )
            await self._event(
                conn, self.spec.target, self.spec.due, now, "prepare_started"
            )
            for n in range(5):
                await change(
                    conn,
                    """
                    INSERT INTO publication_f6.generation_item
                    (target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
                    VALUES (:target,:due,:n,:fingerprint,:account,:prompt,:route,:model,:seed)
                """,
                    p | self._plan(recipe, n),
                )

    @staticmethod
    def window(scope, spec):
        day_end = datetime.combine(scope.utc_day + timedelta(days=1), time.min, UTC)
        return min(
            cutoff(spec, "worker"),
            day_end,
            scope.grant_expires,
            scope.allocation_expires,
        )

    def params(self, ticket, run, a):
        return self.key | dict(
            owner=ticket.owner,
            run=run,
            ordinal=a.ordinal,
            number=a.number,
            attempt=a.attempt,
            debit=a.debit,
        )

    async def reserve(self, ticket, run, a, recipe, permit):
        p = self.params(ticket, run, a)
        if a.number > 1:
            check((ticket.owner, run, a.ordinal, a.number - 1) in self._definitive)
        async with self.engine.begin() as conn:
            scope, now = await self.bound(conn, locked=True)
            self.current(scope, now, ticket.owner, run)
            self.authority(scope, now, permit, "reserve", a.attempt)
            seconds = IMAGE_SECONDS if a.ordinal else CAPTION_SECONDS
            check(now + timedelta(seconds=seconds) <= self.window(scope, self.spec))
            plan = self._plan(recipe, a.ordinal)
            prior = await row(
                conn,
                """
                SELECT attempt_no,fate,recipe,route,seed FROM publication_f6.stock_attempt
                WHERE (target,due,ordinal)=(:target,:due,:ordinal) ORDER BY attempt_no DESC LIMIT 1
            """,
                p,
            )
            check(
                (prior is None and a.number == 1)
                or (
                    prior is not None
                    and a.number == prior.attempt_no + 1
                    and prior.fate == "definitive"
                    and (prior.recipe, prior.route, prior.seed)
                    == (plan["fingerprint"], plan["route"], plan["seed"])
                )
            )
            if a.ordinal:
                check(
                    await row(
                        conn,
                        """
                    SELECT 1 FROM publication_f6.stock_attempt
                    WHERE (target,due,ordinal,fate)=(:target,:due,0,'winner')
                """,
                        p,
                    )
                    is not None
                )
            cost = scope.image_cost if a.ordinal else scope.caption_cost
            p |= plan | dict(
                now=now,
                day=scope.utc_day,
                cost=cost,
                units=scope.units,
                pool=scope.pool,
                provider=scope.provider,
                absolute_ceiling=scope.absolute_ceiling,
            )
            await change(
                conn,
                """
                UPDATE publication_f6.stock_allowance SET spent=spent+:cost
                WHERE (provider,account,pool,utc_day)=(:provider,:account,:pool,:day)
                  AND NOT denied AND balance-spent>=:cost
                  AND spent+:cost<=:absolute_ceiling
            """,
                p,
            )
            await change(
                conn,
                """
                INSERT INTO publication_f6.stock_attempt
                (target,due,ordinal,attempt_no,attempt,debit,claim,run,epoch,recipe,route,seed,
                 utc_day,units,charge,reserved_at,fate)
                SELECT target,due,ordinal,:number,:attempt,:debit,:owner,:run,:epoch,recipe_hash,route,seed,
                       :day,:units,:cost,:now,'reserved'
                FROM publication_f6.generation_item
                WHERE (target,due,ordinal,recipe_hash,route)=(:target,:due,:ordinal,:fingerprint,:route)
                  AND seed IS NOT DISTINCT FROM :seed AND status IN ('planned','reserved')
            """,
                p,
            )
            if a.number == 1:
                await change(
                    conn,
                    """
                    UPDATE publication_f6.generation_item SET status='reserved',
                        reserved_at=:now,utc_day=:day,reserved_owner=:owner
                    WHERE (target,due,ordinal)=(:target,:due,:ordinal) AND status='planned'
                """,
                    p,
                )

            final = await self._now(conn)
            self.authority(scope, final, permit, "reserve", a.attempt)
            check(
                final.date() == scope.utc_day
                and final + timedelta(seconds=seconds) <= self.window(scope, self.spec)
            )

        self._reservations.add((ticket.owner, run, a))

    async def fence(self, ticket, run, a, request_hash, permit):
        binding = (ticket.owner, run, a)
        check(binding in self._reservations)
        self._reservations.remove(binding)
        p = self.params(ticket, run, a)
        async with self.engine.begin() as conn:
            scope, now = await self.bound(conn, locked=True)
            self.current(scope, now, ticket.owner, run)
            self.authority(scope, now, permit, "wire", a.attempt)
            prior = await row(conn, _ATTEMPT, p)
            seconds = IMAGE_SECONDS if a.ordinal else CAPTION_SECONDS
            end = self.window(scope, self.spec)
            check(
                prior is not None
                and prior.fate == "reserved"
                and prior.utc_day == now.date()
                and now + timedelta(seconds=seconds) <= end
            )
            await change(
                conn,
                """
                UPDATE publication_f6.stock_attempt SET fate='wired',
                    wire_at=:now,deadline=:end,request_hash=:request_hash
                WHERE attempt=:attempt AND fate='reserved'
            """,
                p | dict(now=now, end=end, request_hash=request_hash),
            )
            final = await self._now(conn)
            self.authority(scope, final, permit, "wire", a.attempt)
            check(
                final.date() == scope.utc_day
                and final + timedelta(seconds=seconds) <= end
            )
        wire = StockWire(a, now, end, request_hash)
        self._wires[(ticket.owner, run, a)] = wire
        return wire

    async def finish(
        self,
        ticket,
        run,
        wire,
        fate,
        reason,
        observation,
        data=None,
        pixels=None,
        *,
        entered_at,
    ):
        check(self._wires.get((ticket.owner, run, wire.attempt)) is wire)
        p = self.params(ticket, run, wire.attempt)
        async with self.engine.begin() as conn:
            scope, now = await self.bound(conn, locked=True, allowance=False)
            prior = await row(conn, _ATTEMPT, p)
            check(
                prior is not None
                and (prior.wire_at, prior.deadline, prior.request_hash, prior.utc_day)
                == (wire.at, wire.deadline, wire.request_hash, ticket.day)
            )
            check(fate in ("unknown", "definitive", "winner", "pool_denied"))
            check(
                fate == "unknown"
                or (
                    observation.handler_entered
                    and observation.body_complete
                    and observation.response_closed
                    and observation.http_status
                    == (429 if fate == "pool_denied" else 200)
                    and not observation.transport_reason
                )
            )
            data_hash = digest(data) if data is not None else None
            deadline = entered_at + timedelta(
                seconds=IMAGE_SECONDS if wire.attempt.ordinal else CAPTION_SECONDS
            )
            check(deadline <= wire.deadline)
            at = prior.finished_at if prior.finished_at is not None else now
            if at >= deadline:
                fate, reason, data_hash, pixels = (
                    "unknown",
                    "attempt_deadline",
                    None,
                    None,
                )
            if fate == "winner":
                check(
                    data is not None and (wire.attempt.ordinal == 0) == (pixels is None)
                )
                if (
                    pixels is not None
                    and await row(
                        conn,
                        """
                    SELECT 1 FROM publication_f6.stock_attempt
                    WHERE (target,due,pixel_hash,fate)=(:target,:due,:pixels,'winner') AND attempt<>:attempt
                """,
                        p | dict(pixels=pixels),
                    )
                    is not None
                ):
                    fate, reason = "definitive", "image_duplicate_pixels"
            evidence = (
                fate,
                reason,
                observation.handler_entered,
                observation.http_status,
                data_hash,
                pixels,
            )
            if prior.fate != "wired":
                if (
                    prior.entered_at == entered_at
                    and tuple(
                        prior[k]
                        for k in (
                            "fate",
                            "reason",
                            "handler_entered",
                            "http_status",
                            "bytes_hash",
                            "pixel_hash",
                        )
                    )
                    == evidence
                ):
                    return fate
                await change(
                    conn,
                    """
                    UPDATE publication_f6.stock_scope SET held=true WHERE (target,due)=(:target,:due)
                """,
                    p,
                )
                return "hold"

            self.current(scope, now, ticket.owner, run)
            check(
                now.date() == prior.utc_day
                and wire.at - timedelta(seconds=5)
                <= entered_at
                <= now + timedelta(seconds=5)
            )
            if fate == "pool_denied":
                await change(
                    conn,
                    """
                    UPDATE publication_f6.stock_allowance SET denied=true
                    WHERE (provider,account,pool,utc_day)=(:provider,:account,:pool,:day)
                """,
                    p
                    | dict(provider=scope.provider, pool=scope.pool, day=scope.utc_day),
                )
            if fate == "winner":
                await change(
                    conn,
                    """
                    UPDATE publication_f6.generation_item SET status='ready',payload=:data,payload_hash=:hash
                    WHERE (target,due,ordinal)=(:target,:due,:ordinal) AND status='reserved' AND reserved_owner=:owner
                """,
                    p | dict(data=data, hash=data_hash),
                )
            await change(
                conn,
                """
                UPDATE publication_f6.stock_attempt SET fate=:fate,reason=:reason,finished_at=:now,entered_at=:entered_at,attempt_deadline=:deadline,
                    handler_entered=:entered,http_status=:status,bytes_hash=:hash,pixel_hash=:pixels
                WHERE attempt=:attempt AND fate='wired'
            """,
                p
                | dict(
                    fate=fate,
                    reason=reason,
                    now=now,
                    entered_at=entered_at,
                    deadline=deadline,
                    entered=observation.handler_entered,
                    status=observation.http_status,
                    hash=data_hash,
                    pixels=pixels,
                ),
            )
            final = await self._now(conn)
            self.current(scope, final, ticket.owner, run)
            check(
                final.date() == prior.utc_day
                and (fate == "unknown" or final < deadline)
            )
        if fate == "definitive":
            self._definitive.add(
                (ticket.owner, run, wire.attempt.ordinal, wire.attempt.number)
            )
        return fate

    async def seal(self, ticket, run, recipe):
        async with self.engine.begin() as conn:
            scope, now = await self.bound(conn, locked=True, allowance=False)
            self.current(scope, now, ticket.owner, run)
            check(not scope.held and not scope.denied and scope.utc_day == now.date())
            rows = await self._rows(conn, self.key, recipe)
            winners = (
                await conn.execute(
                    text(
                        """
                SELECT ordinal,bytes_hash,pixel_hash FROM publication_f6.stock_attempt
                WHERE (target,due,claim,run,fate)=(:target,:due,:owner,:run,'winner') ORDER BY ordinal
            """
                    ),
                    self.key | dict(owner=ticket.owner, run=run),
                )
            ).all()
            check([x.ordinal for x in winners] == list(range(5)))
            pixels = set()
            for item, winner in zip(rows, winners, strict=True):
                check(
                    item.status == "ready"
                    and digest(item.payload) == item.payload_hash == winner.bytes_hash
                )
                check(
                    winner.pixel_hash
                    == (image_fingerprint(item.payload) if winner.ordinal else None)
                )
                self._check_payload(
                    winner.ordinal, item.payload, pixels, recipe.caption_version
                )
            now = await self._now(conn)
            self.current(scope, now, ticket.owner, run)
            check(now.date() == scope.utc_day)
            claim = Claim(
                self.spec.target,
                self.spec.due,
                ticket.owner,
                self.spec.epoch,
                self.spec.group,
            )
            material = Material(
                tuple(item.payload for item in rows[1:]), rows[0].payload.decode()
            )
            return await self._finish_prep_locked(
                conn,
                claim,
                material,
                tuple(item.payload_hash for item in rows[1:]),
                now,
            )
