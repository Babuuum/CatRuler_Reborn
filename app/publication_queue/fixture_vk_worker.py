"""One step per actual bridge entry; intentionally no provider clients or boot code."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime

from .domain import (
    FRAME_LIMIT,
    Claim,
    Evidence,
    Material,
    Proof,
    Receipt,
    Result,
    digest,
    valid_post_id,
)
from .fixture_vk import (
    OfflineFixture,
    PhotoRef,
    Recipe,
    Temporary,
    Uploaded,
    bind_saved,
    digest_caption,
)
from .fixture_vk_queue import FixtureBridgeQueue
from .worker import Worker


class FixtureVKBridge:
    def __init__(
        self,
        q: FixtureBridgeQueue,
        fixture: OfflineFixture,
        recipe: Recipe,
        evidence: Callable[[], Awaitable[Evidence]],
    ):
        if type(fixture) is not OfflineFixture or type(q) is not FixtureBridgeQueue:
            raise ValueError("dedicated isolated fixture required")
        self.q, self.writer, self.reader, self.recipe = (
            q,
            fixture.writer,
            fixture.reader,
            recipe,
        )
        self.evidence = evidence
        self._prep = Worker(q, self)

    async def prep_once(self) -> str:
        return await self._prep.prep_once()

    async def prepare(self, claim: Claim) -> Material:
        async def reserve(i: int):
            if not await self.q.reserve_item(claim, await self.evidence(), i):
                raise ValueError("fixture generation denied")

        await reserve(0)
        caption = await self.writer.text(claim, self.recipe)
        if (
            not isinstance(caption, str)
            or not caption.strip()
            or len(caption.encode()) > 4096
        ):
            raise ValueError("invalid fixture caption")
        if not await self.q.complete_item(claim, await self.evidence(), 0):
            raise ValueError("fixture generation completion denied")
        frames = []
        for i in range(1, 5):
            await reserve(i)
            frame = await self.writer.frame(claim, i, self.recipe)
            if (
                not isinstance(frame, bytes)
                or not 0 < len(frame) <= FRAME_LIMIT
                or frame in frames
            ):
                raise ValueError("invalid fixture frame")
            if not await self.q.complete_item(claim, await self.evidence(), i):
                raise ValueError("fixture generation completion denied")
            frames.append(frame)
        material = Material(tuple(frames), caption)
        material.hashes()
        return material

    async def upload_once(self) -> str:
        try:
            claim = await self.q.claim_upload(await self.evidence())
        except Exception:
            return "upload_unresolved"
        if claim is None:
            return "idle"
        try:
            async with asyncio.timeout(90):

                async def guard():
                    if not await self.q.upload_allowed(claim, await self.evidence()):
                        raise ValueError("fixture upload denied")

                material = claim.material
                assert material is not None
                saved = []
                for i, frame in enumerate(material.frames, 1):
                    await guard()
                    temp = await self.writer.temporary(claim, i)
                    if type(temp) is not Temporary or (temp.ordinal, temp.group) != (
                        i,
                        claim.group_id,
                    ):
                        raise ValueError("unbound temporary upload")
                    await guard()
                    uploaded = await self.writer.upload(claim, i, temp, frame)
                    if type(uploaded) is not Uploaded or (
                        uploaded.ordinal,
                        uploaded.group,
                        uploaded.source_hash,
                    ) != (i, claim.group_id, digest(frame)):
                        raise ValueError("unbound uploaded bytes")
                    await guard()
                    saved.append(await self.writer.save(claim, i, uploaded))
                refs = tuple(
                    r.wire() for r in bind_saved(material, claim.group_id, tuple(saved))
                )
                if await self.q.seal_refs(claim, await self.evidence(), refs):
                    return "attachments_ready"
        except Exception:
            pass
        try:
            await self.q.upload_uncertain(claim)
        except Exception:
            pass  # The committed upload owner cannot be pulled again; sweep resolves it.
        return "upload_unresolved"

    async def send_once(self) -> str:
        try:
            claim = await self.q.claim_wall(await self.evidence())
        except Exception:
            return "intent_unresolved"
        if claim is None:
            return "idle"
        try:
            async with asyncio.timeout(120):
                manifest = await self.q.bound_manifest(claim)
                if manifest is None:
                    return "intent_unresolved"
                refs = tuple(
                    PhotoRef(*map(int, r.split("_"))) for r in manifest.bridge_refs
                )
                if not await self.q.send_fence(claim, await self.evidence()):
                    return "intent_unresolved"
                if not await self.q.transport_still_allowed(
                    claim, await self.evidence()
                ):
                    return "intent_unresolved"
        except Exception:
            return "intent_unresolved"  # No transport after uncertain durable commit/fence.
        try:
            async with asyncio.timeout(90):
                receipt = await self.writer.wall(claim, refs, manifest.caption)
                if type(receipt) is not Receipt:
                    receipt = Receipt(Result.UNKNOWN)
        except Exception:
            receipt = Receipt(Result.UNKNOWN)
        try:
            if not await self.q.record_receipt(claim, receipt):
                return "intent_unresolved"
        except Exception:
            return "intent_unresolved"
        if receipt.result == Result.REJECTED and receipt.post_id is None:
            return "rejected"
        if (
            receipt.result != Result.ACCEPTED
            or receipt.group_id != claim.group_id
            or not valid_post_id(receipt.post_id)
        ):
            return "unknown"
        return await self.verify_known(claim.target, claim.due)

    async def verify_known(self, target: str, due: datetime) -> str:
        known = await self.q.known_acceptance(target, due)
        if known is None:
            return "no_known_receipt"
        claim, post = known
        try:
            manifest = await self.q.bound_manifest(claim)
            if manifest is None:
                return "accepted_unverified"
            async with asyncio.timeout(30):
                observed = await self.reader.read(claim.group_id, post)
            refs = tuple(r.wire() for r in observed.refs)
            proof = Proof(
                claim.target,
                claim.due,
                claim.owner,
                observed.post,
                observed.group,
                observed.observed,
                observed.visible,
                digest_caption(observed.caption),
                (
                    tuple(manifest.frame_hashes)
                    if refs == tuple(manifest.bridge_refs)
                    else ()
                ),
            )
            return (
                "confirmed"
                if await self.q.record_proof(claim, proof)
                else "accepted_unverified"
            )
        except Exception:
            return "accepted_unverified"
