"""One marked run, with distinct image adapters and durable ordinal outcomes."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import httpx

from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError

from .domain import Claim, digest
from .generation_adapter import (
    DailyGeneration,
    Recipe,
    album_delivery_frame,
    image_fingerprint,
)
from .prep_worker import check
from .provider_wire_trace import AuthorityOutcome, Terminal
from .stock_repository import StockAttempt, StockRepository
from .stock_timing import CAPTION_SECONDS, IMAGE_SECONDS, remaining, schedule_images

# These diagnoses happen only after a fully observed successful reply. No
# generic exception, status, body limit, truncated response or timeout qualifies.
_DEFINITIVE = frozenset(
    {
        "provider_json_invalid",
        "provider_envelope_invalid",
        "image_base64_invalid",
        "image_signature_or_mime_invalid",
        "image_decode_or_bounds",
    }
)


class StockOperation:
    def __init__(self, fence, *, cutoff, seconds, clock, started, stopped):
        self._fence = fence
        self.cutoff, self.seconds, self.clock = cutoff, seconds, clock
        self.started, self.stopped = started, stopped
        self.timer = asyncio.timeout_at(cutoff)
        self.wire = self.permit = self.entered_at = None
        self.deadline = cutoff

    @property
    def remaining(self):
        return max(0, self.deadline - asyncio.get_running_loop().time())

    async def fence(self, request):
        check(not self.stopped() and self.wire is None)
        # Exact serialized request bytes (including multipart framing), without
        # credential headers or request contents in the resulting ledger.
        request_hash = digest(
            request.method.encode()
            + b"\0"
            + str(request.url).encode()
            + b"\0"
            + await request.aread()
        )
        self.wire, self.permit = await self._fence(request_hash)

    def enter(self, request):
        now = self.clock()
        mono = asyncio.get_running_loop().time()
        end = mono + self.seconds
        check(
            not self.stopped()
            and end <= self.cutoff
            and now < self.permit.until
            and now + timedelta(seconds=self.seconds) <= self.wire.deadline
        )
        self.entered_at = now
        self.deadline = end
        self.timer.reschedule(end)
        remaining = self.remaining
        request.extensions["timeout"] = httpx.Timeout(
            min(30, remaining),
            connect=5,
            read=remaining if self.seconds == IMAGE_SECONDS else min(30, remaining),
        ).as_dict()
        self.started()


async def prepare_marked(runtime, ticket):
    spec = runtime.spec
    repository = StockRepository(runtime.engine, spec)
    authority = runtime._stock_authority
    guard = authority.current_stock_authority
    loop = asyncio.get_running_loop()
    until = loop.time() + remaining(spec, "worker", runtime.clock())
    async with asyncio.timeout_at(until):
        await repository.verify(ticket)
        run = uuid4()
        permit = await guard("bootstrap", ticket.owner)
        recipe = Recipe.from_due(spec.generation_account, spec.due, caption_version=2)
        role = await runtime.roles.provider()
        check(
            role.source == spec.entry_source and role.policy.uses_subscription_evidence
        )
        await repository.start(ticket, run, recipe, permit)
        claim = Claim(spec.target, spec.due, ticket.owner, spec.epoch, spec.group)
        stopped = False

        async def dispatch(ordinal, number, started, halt):
            nonlocal stopped
            attempt = StockAttempt(ordinal, number, uuid4(), uuid4())

            def stop():
                nonlocal stopped
                stopped = True
                halt()

            async def reserve():
                check(not stopped)
                await repository.reserve(ticket, run, attempt, recipe, reservation)
                return True

            async def fence(request_hash):
                permit = await guard("wire", ticket.owner, attempt.attempt, run)
                check(not stopped)
                check((await role.policy.evidence()).allowed)
                return (
                    await repository.fence(ticket, run, attempt, request_hash, permit),
                    permit,
                )

            async def before_wire():
                check(not stopped and (await role.policy.evidence()).allowed)

            trace_scope = runtime.provider_wire_scope()
            generator = DailyGeneration(
                role.settings,
                role.policy,
                transport_factory=runtime.transport_factory,
                before_wire=before_wire,
                trace_scope=(
                    replace(trace_scope, invocation=attempt.attempt)
                    if trace_scope
                    else None
                ),
                trace_sink=runtime._provider_trace_sink,
            )
            generator.bind_trace_claim(claim)
            operation = StockOperation(
                fence,
                cutoff=until,
                seconds=IMAGE_SECONDS if ordinal else CAPTION_SECONDS,
                clock=runtime.clock,
                started=started,
                stopped=lambda: stopped,
            )
            fate, reason, data, pixels = "unknown", "unconfirmed", None, None
            try:
                reservation = await guard("reserve", ticket.owner, attempt.attempt, run)
                try:
                    async with operation.timer:
                        try:
                            data = await generator.generate(
                                recipe, ordinal, reserve, operation=operation
                            )
                            if ordinal and spec.photo_album_id is not None:
                                data = album_delivery_frame(data)
                            pixels = image_fingerprint(data) if ordinal else None
                            fate, reason = "winner", "complete"
                        except DefinitiveQuotaDeniedError as exc:
                            if (exc.provider, exc.scope, exc.pool) == (
                                "cloudflare",
                                "pool",
                                "cloudflare",
                            ):
                                stop()
                                fate, reason = "pool_denied", "free_cap_exhausted"
                        except Exception:
                            seen = generator.observation
                            if (
                                ordinal
                                and seen is not None
                                and seen.http_status == 200
                                and seen.body_complete
                                and seen.response_closed
                                and seen.generation_reason in _DEFINITIVE
                                and not seen.transport_reason
                            ):
                                fate, reason = "definitive", seen.generation_reason
                except TimeoutError:
                    fate, reason, data, pixels = (
                        "unknown",
                        "attempt_deadline",
                        None,
                        None,
                    )
                if operation.entered_at is None:
                    stop()
                    return "hold"
                if loop.time() >= operation.deadline:
                    fate, reason, data, pixels = (
                        "unknown",
                        "attempt_deadline",
                        None,
                        None,
                    )
                if fate == "unknown":
                    data, pixels = None, None
                fate = await repository.finish(
                    ticket,
                    run,
                    operation.wire,
                    fate,
                    reason,
                    generator.observation,
                    data,
                    pixels,
                    entered_at=operation.entered_at,
                )
                if fate == "winner":
                    generator.finish_wire_trace(
                        AuthorityOutcome.ACCEPTED, Terminal.ACCEPTED
                    )
                elif fate in ("pool_denied", "definitive"):
                    generator.finish_wire_trace(
                        AuthorityOutcome.DENIED, Terminal.DENIED
                    )
                if fate in ("pool_denied", "hold"):
                    stop()
                return fate
            except Exception:
                # A DB commit, its ACK and the transaction's outcome are distinct.
                # This same scope closes admissions without a recovery read.
                stop()
                return "hold"
            finally:
                generator.finish_wire_trace(AuthorityOutcome.UNKNOWN, Terminal.UNKNOWN)

        caption = await dispatch(0, 1, lambda: None, lambda: None)
        if caption != "winner":
            return (
                "free_cap_exhausted" if caption == "pool_denied" else "prep_unresolved"
            )
        if not await schedule_images(dispatch, clock=loop.time):
            return "prep_unresolved"
        return (
            "ready" if await repository.seal(ticket, run, recipe) else "prep_unresolved"
        )
