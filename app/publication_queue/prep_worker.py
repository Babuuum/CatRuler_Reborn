"""One fenced preparation step using the existing daily provider path."""

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import text

from app.core.services.generation.quota_denial import (
    DefinitiveQuotaDeniedError,
    ProviderError,
)
from app.services.catruler_workers_free import DAILY_PAIR

from .domain import Material, digest, utc
from .generation_adapter import Recipe, image_fingerprint, item_bytes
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
            prompt=recipe.prompt,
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
                    self._check_payload(n, row.payload, seen_pixels)
                    completed.append(row.payload)
            check(await self._now(conn) < until)
        return completed

    @staticmethod
    def _check_payload(n, payload, seen_pixels):
        if n == 0:
            check(item_bytes(n, payload.decode()) == payload)
        else:
            pixels = image_fingerprint(payload)
            check(pixels not in seen_pixels)
            seen_pixels.add(pixels)

    async def reserve_generation(self, claim, evidence, recipe, authority, n):
        async with self.engine.begin() as conn:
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
                    self._check_payload(ordinal, row.payload, seen_pixels)
                self._check_payload(n, data, seen_pixels)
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
                self._check_payload(n, row.payload, seen_pixels)
            material = Material(tuple(completed[1:]), completed[0].decode())
            hashes = material.hashes()
            now = await self._now(conn)
            check(now < until)
            ready = await self._finish_prep_locked(conn, claim, material, hashes, now)
            check(ready and await self._now(conn) < until)
        return True


class PreparationWorker:
    def __init__(self, queue: GenerationQueue, generator, evidence, authority):
        self.queue = queue
        self.generator = generator
        self.evidence = evidence
        self.authority = authority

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

    async def prep_once(self):
        active = None
        storage = False
        try:
            async with asyncio.timeout(120):
                e = await self.evidence()
                claim = await self.queue.claim_prep(e, lease=timedelta(seconds=150))
                if claim is None:
                    return "idle"
                recipe = Recipe.from_due(e.account, claim.due)
                await self.generator.preflight(recipe)
                if not await self.queue.prep_fence(claim, await self.evidence()):
                    return "prep_unresolved"

                async def context():
                    return claim, await self.evidence(), recipe, await self.authority()

                completed = await self.queue.load_generation(*(await context()))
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
                            return "prep_unresolved"
                        await self._record_failure(claim, n, quota=True)
                        storage = True
                        await self.queue.store_generation(*(await context()), n, None)
                        return "free_cap_exhausted"
                    storage = True
                    await self.queue.store_generation(*(await context()), n, data)
                    completed.append(data)
                    active = None
                return (
                    "ready"
                    if await self.queue.finish_generation(*(await context()), completed)
                    else "prep_unresolved"
                )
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
            return "prep_unresolved"
