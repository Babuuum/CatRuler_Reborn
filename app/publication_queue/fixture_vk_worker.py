"""One step per actual bridge entry; intentionally no provider clients or boot code."""

import asyncio
import re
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
    Saved,
    Temporary,
    TemporaryRefusedError,
    Uploaded,
    WallRead,
    bind_saved,
    digest_caption,
    valid_receipt_id,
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

        prior = await self.q.sources(
            claim, await self.evidence(), digest_caption(self.recipe.prompt)
        )
        if prior:
            caption = prior[0].decode()
        else:
            await reserve(0)
            caption = await self.writer.text(claim, self.recipe)
        if (
            not isinstance(caption, str)
            or not caption.strip()
            or len(caption.encode()) > 4096
        ):
            raise ValueError("invalid fixture caption")
        if not prior and not await self.q.complete_item(
            claim, await self.evidence(), 0, caption.encode()
        ):
            raise ValueError("fixture generation completion denied")
        frames = []
        for i in range(1, 5):
            if i < len(prior):
                frame = prior[i]
            else:
                await reserve(i)
                frame = await self.writer.frame(claim, i, self.recipe)
            if (
                not isinstance(frame, bytes)
                or not 0 < len(frame) <= FRAME_LIMIT
                or frame in frames
            ):
                raise ValueError("invalid fixture frame")
            if i >= len(prior) and not await self.q.complete_item(
                claim, await self.evidence(), i, frame
            ):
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

                material = claim.material
                assert material
                saved = []
                for item in await self.q.progress(claim, await self.evidence()):
                    i = item.ordinal
                    frame = material.frames[i - 1]
                    while item.phase in ("ready", "retry") and item.attempts < 2:
                        await self.q.progress(claim, await self.evidence())
                        temp = await self.writer.temporary(claim, i)
                        if (
                            type(temp) is not Temporary
                            or not valid_post_id(temp.ordinal)
                            or not valid_post_id(temp.group)
                            or (temp.ordinal, temp.group) != (i, claim.group_id)
                            or not re.fullmatch(
                                r"https://upload[.]invalid/[a-zA-Z0-9_-]{1,64}",
                                temp.opaque,
                            )
                        ):
                            raise ValueError("invalid temporary destination")
                        item = await self.q.progress(
                            claim,
                            await self.evidence(),
                            item,
                            "uploading",
                            address=digest_caption(temp.opaque),
                        )
                        try:
                            uploaded = await self.writer.upload(claim, i, temp, frame)
                        except TemporaryRefusedError:
                            item = await self.q.progress(
                                claim, await self.evidence(), item, "retry"
                            )
                            continue
                        if (
                            type(uploaded) is not Uploaded
                            or not valid_receipt_id(uploaded.opaque)
                            or not valid_post_id(uploaded.ordinal)
                            or not valid_post_id(uploaded.group)
                            or (uploaded.ordinal, uploaded.group, uploaded.source_hash)
                            != (i, claim.group_id, digest(frame))
                        ):
                            raise ValueError("unbound upload")
                        item = await self.q.progress(
                            claim,
                            await self.evidence(),
                            item,
                            "uploaded",
                            body=uploaded.opaque,
                        )
                    if item.phase == "uploaded":
                        item = await self.q.progress(
                            claim, await self.evidence(), item, "saving"
                        )
                        if not valid_receipt_id(item.upload_body):
                            raise ValueError("invalid fixture receipt")
                        record = await self.writer.save(
                            claim,
                            i,
                            Uploaded(
                                i, claim.group_id, item.source_hash, item.upload_body
                            ),
                        )
                        if (
                            type(record) is not Saved
                            or not valid_post_id(record.ordinal)
                            or record.ordinal != i
                            or record.source_hash != item.source_hash
                            or type(record.ref) is not PhotoRef
                            or record.ref.owner != -claim.group_id
                        ):
                            raise ValueError("invalid save")
                        record.ref.wire()
                        item = await self.q.progress(
                            claim,
                            await self.evidence(),
                            item,
                            "saved",
                            photo=record.ref.photo,
                        )
                    if item.phase != "saved":
                        raise ValueError("uncertain frame")
                    saved.append(
                        Saved(
                            i, item.source_hash, PhotoRef(-claim.group_id, item.photo)
                        )
                    )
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
                if (
                    len(set(refs)) != 4
                    or len(refs) != 4
                    or any(r.owner != -claim.group_id for r in refs)
                    or tuple(r.wire() for r in refs) != tuple(manifest.bridge_refs)
                    or not manifest.caption.strip()
                ):
                    return "intent_unresolved"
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
        if receipt.result is Result.REJECTED and receipt.post_id is None:
            return "rejected"
        if (
            receipt.result is not Result.ACCEPTED
            or not valid_post_id(receipt.group_id)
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
            if type(observed) is not WallRead:
                return "accepted_unverified"
            refs = tuple(r.wire() for r in observed.refs if type(r) is PhotoRef)
            matches = (
                valid_post_id(observed.group)
                and observed.group == claim.group_id
                and valid_post_id(observed.post)
                and observed.post == post
                and len(observed.refs) == len(set(refs)) == 4
                and all(r.owner == -claim.group_id for r in observed.refs)
                and refs == tuple(manifest.bridge_refs)
                and type(observed.caption) is str  # noqa: E721 - reject subclasses
                and bool(observed.caption.strip())
                and observed.caption == manifest.caption
            )
            proof = Proof(
                claim.target,
                claim.due,
                claim.owner,
                observed.post,
                observed.group,
                observed.observed,
                observed.visible,
                digest_caption(observed.caption) if matches else "",
                tuple(manifest.frame_hashes) if matches else (),
            )
            return (
                "confirmed"
                if await self.q.record_proof(claim, proof)
                else "accepted_unverified"
            )
        except Exception:
            return "accepted_unverified"
