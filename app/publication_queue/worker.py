"""Single-step offline worker entry points with injected local fakes only."""

import asyncio
from datetime import datetime, timedelta
from typing import Protocol

from .domain import Claim, Evidence, Material, Proof, Receipt, Result, valid_post_id
from .repository import Queue


class FixtureAdapters(Protocol):
    async def evidence(self) -> Evidence: ...
    async def prepare(self, claim: Claim) -> Material: ...
    async def publish(self, claim: Claim) -> Receipt: ...
    async def readback(self, claim: Claim, post: int) -> Proof: ...


class Worker:
    """No daemon, configuration loader, credentials, or real provider bootstrap."""

    def __init__(self, queue: Queue, adapters: FixtureAdapters):
        self.queue = queue
        self.adapters = adapters

    async def prep_once(self) -> str:
        e = await self.adapters.evidence()
        claim = await self.queue.claim_prep(e, lease=timedelta(seconds=150))
        if claim is None:
            return "idle"
        try:
            async with asyncio.timeout(120):
                e = await self.adapters.evidence()
                if not await self.queue.prep_fence(claim, e):
                    return "prep_unresolved"
                material = await self.adapters.prepare(claim)
                material.hashes()
                e = await self.adapters.evidence()
        except Exception:
            # Unknown or failed preparation waits for fenced lease expiry.
            return "prep_unresolved"
        return (
            "ready"
            if await self.queue.finish_prep(claim, e, material)
            else "prep_unresolved"
        )

    async def send_once(self) -> str:
        e = await self.adapters.evidence()
        claim = await self.queue.claim_send(e)
        if claim is None:
            return "idle"
        try:
            async with asyncio.timeout(120):
                e = await self.adapters.evidence()
                if not await self.queue.send_fence(claim, e):
                    return "intent_unresolved"
                e = await self.adapters.evidence()
                if not await self.queue.transport_still_allowed(claim, e):
                    return "intent_unresolved"
                receipt = await self.adapters.publish(claim)
        except Exception:
            receipt = Receipt(Result.UNKNOWN)
        if not await self.queue.record_receipt(claim, receipt):
            return "intent_unresolved"
        p = receipt.post_id
        if receipt.result is Result.REJECTED and p is None:
            return "rejected"
        if (
            receipt.result is not Result.ACCEPTED
            or not valid_post_id(p)
            or receipt.group_id != claim.group_id
        ):
            return "unknown"
        return await self._verify(claim, p)

    async def verify_known(self, target: str, due: datetime) -> str:
        known = await self.queue.known_acceptance(target, due)
        return "no_known_receipt" if known is None else await self._verify(*known)

    async def _verify(self, claim: Claim, p: int) -> str:
        try:
            async with asyncio.timeout(30):
                proof = await self.adapters.readback(claim, p)
        except Exception:
            return "accepted_unverified"
        try:
            return (
                "confirmed"
                if await self.queue.record_proof(claim, proof)
                else "accepted_unverified"
            )
        except (ValueError, TypeError, AttributeError):
            return "accepted_unverified"
