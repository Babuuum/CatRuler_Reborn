"""One fenced preparation step using the existing daily provider path."""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta

from sqlalchemy import text

from app.core.services.generation.provider_foundation.caption_contract import (
    CaptionContractError,
)
from app.core.services.generation.quota_denial import (
    DefinitiveQuotaDeniedError,
    ProviderError,
)
from app.services.catruler_workers_free import DAILY_PAIR

from .caption_fallback import RANK_BUDGET_SECONDS, AdmissionReason, CaptionFallback
from .domain import Material, digest, utc
from .generation_adapter import (
    DailyGeneration,
    GenerationObservation,
    ImagePayloadError,
    Recipe,
    image_fingerprint,
    item_bytes,
)
from .provider_wire_trace import AuthorityOutcome, Terminal
from .repository import _MATCH, _PREDECESSOR, Queue


@dataclass(frozen=True)
class DirectFreeAuthority:
    """Trusted account control separately established from dashboard observation.

    Does not assert any remaining Neurons. An exhausted hard cap fails closed.
    """

    account: str
    valid_until: datetime
    hard_free_cap: bool
    direct_only: bool
    plan_change_controlled: bool
    allow_unknown_headroom: bool
    known_exhausted: bool | None = None

    def permits(self, recipe, now):
        return (
            self.account == recipe.account
            and utc(self.valid_until) > now
            and self.hard_free_cap is True
            and self.direct_only is True
            and self.plan_change_controlled is True
            and self.allow_unknown_headroom is True
            and (self.known_exhausted is None or self.known_exhausted is False)
        )


class PrepBlockedError(Exception):
    pass


def check(condition):
    if not condition:
        raise PrepBlockedError


class GenerationQueue(Queue):
    resume_generation = True

    async def _bound_generation(self, conn, claim, evidence, recipe, authority):
        now = await self._now(conn)
        check(
            (claim.target, claim.epoch, claim.group_id)
            == (evidence.target, evidence.epoch, evidence.group_id)
            and evidence.account == recipe.account
            and evidence.model == DAILY_PAIR["image"]
            and type(authority) is DirectFreeAuthority
            and authority.permits(recipe, now)
            and await self._gate(conn, evidence, now) is not None
        )
        p = self._identity(claim)
        row = (
            await conn.execute(
                text(
                    f"""
            SELECT a.lease_until,a.deadline,a.prepare_at FROM publication_f6.appointment a
            WHERE {_MATCH} AND a.wall_group_id=:group AND a.prepare_started
              AND a.state='preparing' AND {_PREDECESSOR}
            FOR UPDATE OF a
        """
                ),
                p | {"group": claim.group_id},
            )
        ).one_or_none()
        check(row is not None)
        now = await self._now(conn)
        check(
            row.prepare_at
            <= now
            < min(row.lease_until, row.deadline, utc(evidence.expires))
            and authority.permits(recipe, now)
        )
        return (
            p,
            now,
            min(
                row.lease_until,
                row.deadline,
                utc(evidence.expires),
                utc(authority.valid_until),
            ),
        )

    @staticmethod
    def _plan(recipe, n):
        _, route, model, seed = recipe.item(n)
        return dict(
            n=n,
            fingerprint=recipe.fingerprint(n),
            account=recipe.account,
            prompt=recipe.item_prompt(n),
            route=route,
            model=model,
            seed=seed,
        )

    async def _rows(self, conn, p, recipe):
        rows = (
            await conn.execute(
                text(
                    """
            SELECT ordinal,recipe_hash,account,prompt,route,model,seed,status,payload,payload_hash
            FROM publication_f6.generation_item WHERE target=:target AND due=:due
            ORDER BY ordinal FOR UPDATE
        """
                ),
                p,
            )
        ).all()
        check(len(rows) == 5)
        for n, row in enumerate(rows):
            check(tuple(row[:7]) == tuple(self._plan(recipe, n).values()))
        return rows

    async def load_generation(self, claim, evidence, recipe, authority):
        async with self.engine.begin() as conn:
            p, _, until = await self._bound_generation(
                conn, claim, evidence, recipe, authority
            )
            for n in range(5):
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.generation_item
                    (target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
                    VALUES (:target,:due,:n,:fingerprint,:account,:prompt,:route,:model,:seed)
                    ON CONFLICT DO NOTHING
                """
                    ),
                    p | self._plan(recipe, n),
                )
            rows = await self._rows(conn, p, recipe)
            completed = []
            seen_pixels = set()
            for n, row in enumerate(rows):
                check(row.status in ("ready", "planned"))
                if row.status == "ready":
                    check(
                        n == len(completed) and digest(row.payload) == row.payload_hash
                    )
                    self._check_payload(
                        n, row.payload, seen_pixels, recipe.caption_version
                    )
                    completed.append(row.payload)
            check(await self._now(conn) < until)
        return completed

    @staticmethod
    def _check_payload(n, payload, seen_pixels, caption_version, *, new=False):
        if n == 0:
            check(
                item_bytes(n, payload.decode(), caption_version=caption_version)
                == payload
            )
        else:
            pixels = image_fingerprint(payload)
            if new and pixels in seen_pixels:
                raise ImagePayloadError("image_duplicate_pixels")
            check(pixels not in seen_pixels)
            seen_pixels.add(pixels)

    async def _reserve_generation_on(self, conn, claim, evidence, recipe, authority, n):
        p, now, until = await self._bound_generation(
            conn, claim, evidence, recipe, authority
        )
        rows = await self._rows(conn, p, recipe)
        check([row.status for row in rows] == ["ready"] * n + ["planned"] * (5 - n))
        now = await self._now(conn)
        check(now < until)
        changed = await conn.execute(
            text(
                """
            UPDATE publication_f6.generation_item SET status='reserved',
                reserved_at=:now,utc_day=:day,reserved_owner=:owner
            WHERE target=:target AND due=:due AND ordinal=:n AND status='planned'
        """
            ),
            p | dict(n=n, now=now, day=utc(now).date()),
        )
        check(changed.rowcount == 1 and await self._now(conn) < until)
        return utc(now).date()

    async def reserve_generation(self, claim, evidence, recipe, authority, n):
        async with self.engine.begin() as conn:
            await self._reserve_generation_on(
                conn, claim, evidence, recipe, authority, n
            )
        return True

    async def store_generation(self, claim, evidence, recipe, authority, n, data):
        async with self.engine.begin() as conn:
            p, _, until = await self._bound_generation(
                conn, claim, evidence, recipe, authority
            )
            rows = await self._rows(conn, p, recipe)
            check(
                [row.status for row in rows]
                == ["ready"] * n + ["reserved"] + ["planned"] * (4 - n)
            )
            if data is not None:
                seen_pixels = set()
                for ordinal, row in enumerate(rows[:n]):
                    check(digest(row.payload) == row.payload_hash)
                    self._check_payload(
                        ordinal, row.payload, seen_pixels, recipe.caption_version
                    )
                self._check_payload(
                    n, data, seen_pixels, recipe.caption_version, new=True
                )
            changed = await conn.execute(
                text(
                    """
                UPDATE publication_f6.generation_item SET status=:status,payload=:payload,payload_hash=:hash
                WHERE target=:target AND due=:due AND ordinal=:n
                  AND status='reserved' AND reserved_owner=:owner
            """
                ),
                p
                | dict(
                    n=n,
                    status="ready" if data is not None else "free_cap_exhausted",
                    payload=data,
                    hash=digest(data) if data is not None else None,
                ),
            )
            check(changed.rowcount == 1 and await self._now(conn) < until)

    async def _caption_context(
        self,
        conn,
        claim,
        evidence,
        recipe,
        authority,
        chain,
        choice,
        deadline,
        *,
        finish,
    ):
        p, now, until = await self._bound_generation(
            conn, claim, evidence, recipe, authority
        )
        until = min(until, deadline)
        check(now < until and chain.choices[choice.rank] == choice)
        items = await self._rows(conn, p, recipe)
        check(
            [r.status for r in items]
            == ["reserved", "planned", "planned", "planned", "planned"]
        )
        exact = (
            p
            | dict(
                profile=chain.profile_hash, recipe=recipe.fingerprint(0), until=until
            )
            | choice.params()
        )
        before_vk = (
            await conn.execute(
                text(
                    """
            SELECT 1 FROM publication_f6.appointment a
            WHERE (a.target,a.due)=(:target,:due)
              AND NOT a.dispatch_started AND a.bridge_refs IS NULL
              AND a.post_id IS NULL AND a.accepted_at IS NULL
              AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
              AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
              AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
              AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
              AND NOT EXISTS (
                  SELECT 1 FROM publication_f6.event e
                  WHERE (e.target,e.due)=(a.target,a.due)
                    AND e.kind NOT IN ('scheduled','preparing','prepare_started')
              )
        """
                ),
                p,
            )
        ).scalar_one_or_none()
        check(before_vk == 1)
        existing = (
            await conn.execute(
                text(
                    """
            SELECT rank,profile_hash,recipe_hash,route,provider,account_ref,model,state,owner
            FROM publication_f6.caption_attempt WHERE target=:target AND due=:due
            ORDER BY rank FOR UPDATE
        """
                ),
                p,
            )
        ).all()
        check(len(existing) == choice.rank + int(finish))
        for index, row in enumerate(existing):
            r = chain.choices[index]
            check(
                tuple(row[:7])
                == (
                    index,
                    chain.profile_hash,
                    recipe.fingerprint(0),
                    r.route,
                    r.provider,
                    r.account_ref,
                    r.model,
                )
                and row.owner == claim.owner
            )
            check(
                row.state in ("skipped", "unknown")
                if index < choice.rank
                else row.state == "reserved"
            )
        return exact, now

    async def begin_caption(
        self,
        *context,
        chain,
        choice,
        deadline,
        skip=False,
        rank0_atomic=False,
        reason=AdmissionReason.UNVERIFIED,
    ):
        async with self.engine.begin() as conn:
            check(type(reason) is AdmissionReason)
            rank0_day = None
            if rank0_atomic:
                check(choice.rank == 0 and not skip)
                rank0_day = await self._reserve_generation_on(conn, *context, 0)
            p, now = await self._caption_context(
                conn, *context, chain, choice, deadline, finish=False
            )
            check(rank0_day is None or utc(now).date() == rank0_day)
            result = await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.caption_attempt
                    (target,due,rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,
                     reserved_at,valid_until,state,finished_at,stage,reason,handler_entered,atomic_rank0)
                VALUES(:target,:due,:rank,:profile,:recipe,:route,:provider,:account,:model,:owner,
                       :now,:until,:state,:finished,:stage,:reason,:entered,:atomic_rank0)
            """
                ),
                p
                | dict(
                    now=now,
                    state="skipped" if skip else "reserved",
                    finished=now if skip else None,
                    stage="pre_wire" if skip else None,
                    reason=reason.value if skip else None,
                    atomic_rank0=rank0_atomic,
                    entered=False if skip else None,
                ),
            )
            final = await self._now(conn)
            check(result.rowcount == 1 and final < p["until"])
            check(rank0_day is None or utc(final).date() == rank0_day)
        return True

    async def end_caption(
        self, *context, chain, choice, deadline, observation, result, data=None
    ):
        check(result in ("unknown", "winner", "pool_exhausted"))
        async with self.engine.begin() as conn:
            p, now = await self._caption_context(
                conn, *context, chain, choice, deadline, finish=True
            )
            if result == "winner":
                check(
                    type(data) in (bytes,)
                    and item_bytes(
                        0, data.decode(), caption_version=context[2].caption_version
                    )
                    == data
                    and observation.handler_entered
                    and observation.http_status is not None
                    and 200 <= observation.http_status < 300
                )
                diagnostic = dict(
                    stage="response",
                    reason="caption_accepted",
                    handler_entered=True,
                    http_status=observation.http_status,
                )
            else:
                check(data is None)
                diagnostic = observation.failure(
                    quota=result == "pool_exhausted", include_generation=False
                )
            changed = await conn.execute(
                text(
                    """
                UPDATE publication_f6.caption_attempt
                SET state=:result,finished_at=:now,stage=:stage,reason=:reason,
                    handler_entered=:handler_entered,http_status=:http_status
                WHERE target=:target AND due=:due AND rank=:rank AND owner=:owner AND state='reserved'
                  AND valid_until>:now
            """
                ),
                p | diagnostic | dict(result=result, now=now),
            )
            check(changed.rowcount == 1)
            if result in ("winner", "pool_exhausted"):
                stored = await conn.execute(
                    text(
                        """
                    UPDATE publication_f6.generation_item
                    SET status=:status,payload=:payload,payload_hash=:hash
                    WHERE target=:target AND due=:due AND ordinal=0 AND status='reserved'
                      AND reserved_owner=:owner
                """
                    ),
                    p
                    | dict(
                        status="ready" if result == "winner" else "free_cap_exhausted",
                        payload=data,
                        hash=digest(data) if data is not None else None,
                    ),
                )
                check(stored.rowcount == 1)
            check(await self._now(conn) < p["until"])

    async def record_generation_failure(self, claim, ordinal, observation):
        async with self.engine.begin() as conn:
            await conn.execute(
                text(
                    """
                INSERT INTO publication_f6.generation_diagnostic
                    (target,due,ordinal,claim_owner,observed_at,stage,reason,handler_entered,http_status)
                SELECT a.target,a.due,g.ordinal,a.owner,clock_timestamp(),
                       :stage,:reason,:handler_entered,:http_status
                FROM publication_f6.appointment a
                JOIN publication_f6.generation_item g USING (target,due)
                JOIN publication_f6.target t ON t.name=a.target
                WHERE a.target=:target AND a.due=:due AND a.owner=:owner
                  AND a.epoch=:epoch AND t.epoch=:epoch AND g.ordinal=:ordinal
                  AND a.state='preparing' AND a.prepare_started
                  AND a.lease_until>clock_timestamp()
                ON CONFLICT DO NOTHING
            """
                ),
                self._identity(claim) | {"ordinal": ordinal} | observation,
            )

    async def finish_generation(self, claim, evidence, recipe, authority, completed):
        async with self.engine.begin() as conn:
            p, _, until = await self._bound_generation(
                conn, claim, evidence, recipe, authority
            )
            rows = await self._rows(conn, p, recipe)
            check(len(completed) == 5)
            seen_pixels = set()
            for n, row in enumerate(rows):
                check(
                    row.status == "ready"
                    and row.payload == completed[n]
                    and digest(row.payload) == row.payload_hash
                )
                self._check_payload(n, row.payload, seen_pixels, recipe.caption_version)
            material = Material(tuple(completed[1:]), completed[0].decode())
            hashes = material.hashes()
            now = await self._now(conn)
            check(now < until)
            ready = await self._finish_prep_locked(conn, claim, material, hashes, now)
            check(ready and await self._now(conn) < until)
        return True


async def close_expired_atomic_caption(conn, *, target, due, owner):
    """Call only in separately admitted expiry transaction with its parent lock."""
    return (
        (
            await conn.execute(
                text(
                    """
        SELECT publication_f6.close_expired_atomic_caption(:target,:due,:owner)
    """
                ),
                dict(target=target, due=due, owner=owner),
            )
        ).scalar_one()
        is True
    )


class PreparationWorker:
    def __init__(
        self,
        queue: GenerationQueue,
        generator,
        evidence,
        authority,
        *,
        caption=None,
        caption_version=1,
        before_fence=None,
    ):
        self.queue = queue
        self.generator = generator
        self.evidence = evidence
        self.authority = authority
        self.caption = caption
        self.caption_version = caption_version
        self.before_fence = before_fence or self.evidence
        self.admin_phase_diagnostics = before_fence is not None

    def _finish_generation_trace(self, authority, terminal):
        if type(self.generator) is DailyGeneration:
            self.generator.finish_wire_trace(authority, terminal)

    def _finish_caption_trace(self, rank, authority, terminal):
        if rank == 0:
            self._finish_generation_trace(authority, terminal)
        elif type(self.caption) is CaptionFallback:
            self.caption.finish_inference_trace(authority, terminal)

    def _finish_admission_trace(self, authority, terminal):
        if type(self.caption) is CaptionFallback:
            self.caption.finish_admission_trace(authority, terminal)

    async def _record_failure(
        self, claim, ordinal, *, storage=False, timed_out=False, quota=False
    ):
        trace = getattr(self.generator, "observation", None)
        if trace is None:
            return
        try:
            async with asyncio.timeout(2):
                await self.queue.record_generation_failure(
                    claim,
                    ordinal,
                    trace.failure(storage=storage, timed_out=timed_out, quota=quota),
                )
        except Exception:
            # Diagnostic loss never releases a reservation or permits a retry.
            pass

    async def _generate_caption(self, claim, recipe, context):
        chain = self.caption
        now = datetime.now(UTC)
        midnight = datetime.combine(
            now.date() + timedelta(days=1), time.min, tzinfo=UTC
        )
        deadline = min(chain.deadline(claim), midnight)
        if now >= deadline:
            return "prep_unresolved", None
        for choice in chain.choices:
            auth = None
            if choice.rank:
                try:
                    admission = await chain.admission(choice.rank)
                    auth = admission.authorization
                    if auth is None:
                        check(
                            await self.queue.begin_caption(
                                *(await context()),
                                chain=chain,
                                choice=choice,
                                deadline=deadline,
                                skip=True,
                                reason=admission.reason,
                            )
                            is True
                        )
                        self._finish_admission_trace(
                            AuthorityOutcome.DENIED, Terminal.DENIED
                        )
                        continue
                except BaseException:
                    self._finish_admission_trace(
                        AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN
                    )
                    raise
            try:
                check(
                    await self.queue.begin_caption(
                        *(await context()),
                        chain=chain,
                        choice=choice,
                        deadline=deadline,
                        rank0_atomic=choice.rank == 0,
                    )
                    is True
                )
            except BaseException:
                self._finish_admission_trace(AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN)
                raise
            else:
                self._finish_admission_trace(
                    AuthorityOutcome.ACCEPTED, Terminal.ACCEPTED
                )
            trace = GenerationObservation()
            fate = "unknown"
            payload = None
            try:
                rank_end = min(
                    deadline,
                    datetime.now(claim.due.tzinfo)
                    + timedelta(seconds=RANK_BUDGET_SECONDS),
                )
                remaining = (rank_end - datetime.now(claim.due.tzinfo)).total_seconds()
                check(remaining > 0)

                async def before_rank_wire():
                    check(datetime.now(claim.due.tzinfo) < rank_end)

                async with asyncio.timeout(remaining):
                    if choice.rank == 0:

                        async def committed_once():
                            return True

                        payload = await self.generator.generate(
                            recipe, 0, committed_once, wire_guard=before_rank_wire
                        )
                    else:
                        payload = await chain.infer(
                            choice,
                            recipe.item_prompt(0),
                            auth,
                            rank_end,
                            trace,
                            caption_version=recipe.caption_version,
                        )
                if datetime.now(claim.due.tzinfo) >= rank_end:
                    payload = None
                    raise TimeoutError("caption_rank_deadline")
                fate = "winner"
            except asyncio.CancelledError:
                self._finish_caption_trace(
                    choice.rank, AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN
                )
                raise
            except DefinitiveQuotaDeniedError as exc:
                if choice.rank == 0 and (exc.provider, exc.scope, exc.pool) == (
                    "cloudflare",
                    "pool",
                    "cloudflare",
                ):
                    fate = "pool_exhausted"
            except CaptionContractError as exc:
                trace.caption_reason = exc.reason
            except TimeoutError:
                trace.transport_reason = "operation_timeout"
            except Exception:
                pass
            if choice.rank == 0:
                observed = getattr(self.generator, "observation", None)
                if observed is not None:
                    if trace.transport_reason and not observed.transport_reason:
                        observed.transport_reason = trace.transport_reason
                    trace = observed
            try:
                await self.queue.end_caption(
                    *(await context()),
                    chain=chain,
                    choice=choice,
                    deadline=deadline,
                    observation=trace,
                    result=fate,
                    data=payload,
                )
            except BaseException:
                self._finish_caption_trace(
                    choice.rank, AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN
                )
                raise
            else:
                trace_status = {
                    "winner": (AuthorityOutcome.ACCEPTED, Terminal.ACCEPTED),
                    "pool_exhausted": (AuthorityOutcome.DENIED, Terminal.DENIED),
                    "unknown": (AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN),
                }[fate]
                self._finish_caption_trace(choice.rank, *trace_status)
            if fate == "winner":
                return "ready", payload
            if fate == "pool_exhausted":
                return "free_cap_exhausted", None
        return "prep_unresolved", None

    async def prep_once(self, *, acquired=None):
        active = None
        storage = False
        stage = "admin_prep_proof_denied"
        try:
            async with asyncio.timeout(120):
                e = await self.before_fence()
                claim = acquired
                if claim is None:
                    claim = await self.queue.claim_prep(e, lease=timedelta(seconds=150))
                if claim is None:
                    return "idle"
                if type(self.generator) is DailyGeneration:
                    self.generator.bind_trace_claim(claim)
                if type(self.caption) is CaptionFallback:
                    self.caption.bind_trace_claim(claim)
                recipe = Recipe.from_due(
                    e.account, claim.due, caption_version=self.caption_version
                )
                stage = "admin_prep_preflight_failed"
                await self.generator.preflight(recipe)
                stage = "admin_prep_fence_unconfirmed"
                if not await self.queue.prep_fence(claim, await self.before_fence()):
                    return stage if self.admin_phase_diagnostics else "prep_unresolved"
                stage = "admin_prep_post_fence_denied"

                async def context():
                    return claim, await self.evidence(), recipe, await self.authority()

                completed = await self.queue.load_generation(*(await context()))
                stage = "admin_generation_unresolved"
                if self.caption is not None and not completed:
                    caption_status, data = await self._generate_caption(
                        claim, recipe, context
                    )
                    if caption_status != "ready":
                        return caption_status
                    completed.append(data)
                for n in range(len(completed), 5):

                    async def admit():
                        return await self.queue.reserve_generation(
                            *(await context()), n
                        )

                    active, storage = (claim, n), False
                    try:
                        data = await self.generator.generate(recipe, n, admit)
                    except DefinitiveQuotaDeniedError as exc:
                        if (exc.provider, exc.scope, exc.pool) != (
                            "cloudflare",
                            "pool",
                            "cloudflare",
                        ):
                            self._finish_generation_trace(
                                AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN
                            )
                            return "prep_unresolved"
                        await self._record_failure(claim, n, quota=True)
                        storage = True
                        await self.queue.store_generation(*(await context()), n, None)
                        self._finish_generation_trace(
                            AuthorityOutcome.DENIED, Terminal.DENIED
                        )
                        return "free_cap_exhausted"
                    storage = True
                    try:
                        await self.queue.store_generation(*(await context()), n, data)
                    except ImagePayloadError as exc:
                        # Only an exact new-payload pixel comparison raises this
                        # pre-mutation diagnosis. DB/ACK uncertainty stays storage.
                        if exc.reason == "image_duplicate_pixels":
                            trace = getattr(self.generator, "observation", None)
                            if trace is not None:
                                trace.generation_reason = exc.reason
                                storage = False
                        raise
                    self._finish_generation_trace(
                        AuthorityOutcome.ACCEPTED, Terminal.ACCEPTED
                    )
                    completed.append(data)
                    active = None
                return (
                    "ready"
                    if await self.queue.finish_generation(*(await context()), completed)
                    else "prep_unresolved"
                )
        except asyncio.CancelledError:
            self._finish_generation_trace(AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN)
            raise
        except Exception as exc:
            if active is not None:
                await self._record_failure(
                    *active,
                    storage=storage,
                    timed_out=(
                        isinstance(exc, TimeoutError)
                        or (
                            type(exc) is ProviderError
                            and exc.provider == "cloudflare"
                            and exc.reason == "generation_deadline_reached"
                        )
                    ),
                )
            self._finish_generation_trace(AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN)
            return stage if self.admin_phase_diagnostics else "prep_unresolved"
