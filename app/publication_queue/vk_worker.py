"""A new worker can recover a proof, never upload handles."""

import asyncio
import logging
from dataclasses import dataclass
from time import time
from uuid import UUID

from .runtime_vk import WallRead
from .vk_adapter import QueueVK, verify
from .vk_contract import Committed, KnownPost
from .vk_diagnostics import Mark, Op, mark, operation
from .vk_queue import BlockedError, VKQueue

_LOG = logging.getLogger(__name__)


def _identity_marker(queue, code):
    scope = getattr(queue, "_diagnostic_scope", None)
    invocation = (
        scope[1]
        if type(scope) is tuple and len(scope) == 2 and type(scope[1]) is UUID
        else None
    )
    _LOG.info("vk_identity_%s invocation=%s", code, invocation)


@dataclass(frozen=True, repr=False)
class _FreshWall:
    due: object
    target: str
    known: KnownPost


class VKWorker:
    def __init__(self, queue: VKQueue, wire, transport, read):
        self.queue = queue
        self.wire = wire
        self.transport = transport
        self.read = read
        self._fresh_wall_token = None

    async def send_once(self, due, *, bind_photo=None):
        lease = await self.queue.claim(due)
        if lease is None:
            return "idle"
        if bind_photo is not None and bind_photo(lease) is not True:
            return "upload_unknown"
        pending = None
        save_uncertainty = None

        async def commit(request):
            nonlocal pending, save_uncertainty
            previous = pending
            try:
                ack = await self.queue.reserve(lease, request, previous)
            except Exception:
                ack = None
            if type(ack) is Committed and ack.request is request:
                pending = request
                return ack
            if request.stage == "save" and previous is not None:
                save_uncertainty = "temp_observed/save_unconfirmed"
                try:
                    save_uncertainty = await self.queue.reconcile_save(
                        lease, request, previous
                    )
                except Exception:
                    pass
            else:
                pending = None
            return None

        adapter = QueueVK(
            lease.attempt,
            self.wire,
            self.transport,
            commit,
            diagnostic_lease=lease,
            temp_authority=getattr(self.queue, "_temp_authority", None),
        )
        saved = []
        try:
            for ordinal in range(1, 5):
                result = await adapter.save(ordinal)
                if save_uncertainty is not None:
                    return save_uncertainty
                if pending is None or not await self.queue.finish(
                    lease, pending, result
                ):
                    return "upload_unknown"
                pending = None
                saved.append(result.value)
            result = await adapter.wall(tuple(saved))
            if pending is None or not await self.queue.finish(lease, pending, result):
                return "unknown"
        except Exception:
            return "unknown" if len(saved) == 4 else "upload_unknown"
        try:
            if getattr(self.queue, "identity_policy", None) is not None:
                if type(result.value) is not KnownPost:
                    return "accepted_unverified"
                self._fresh_wall_token = _FreshWall(due, lease.target, result.value)
                return await self.verify_known(
                    due, lease.target, _fresh_wall=self._fresh_wall_token
                )
            return await self.verify_known(due, lease.target)
        except Exception:
            return "accepted_unverified"
        finally:
            self._fresh_wall_token = None

    async def verify_known(self, due, target, *, _fresh_wall=None):
        try:
            snapshot = await self.queue.known(due)
            lease, known = snapshot
            if lease.target != target:
                return "no_known_receipt"
            if getattr(self.queue, "identity_policy", None) is not None:
                # A split-policy read is part of this fresh successful wall ACK,
                # not an automatic recovery operation for an accepted post.
                if (
                    type(self.read) is not WallRead
                    or type(_fresh_wall) is not _FreshWall
                    or _fresh_wall is not self._fresh_wall_token
                    or (_fresh_wall.due, _fresh_wall.target, _fresh_wall.known)
                    != (due, target, known)
                ):
                    return "accepted_unverified"
                self._fresh_wall_token = None
                try:
                    ticket = await self.queue.identity_read_ticket(snapshot)
                except Exception:
                    _identity_marker(self.queue, "start_not_observed")
                    return "accepted_unverified"

                async def close_unknown():
                    closed = await self.queue.finish_identity_unknown(snapshot, ticket)
                    _identity_marker(
                        self.queue,
                        (
                            "terminal_unverified_no_receipt"
                            if closed
                            else "start_unresolved"
                        ),
                    )
                    return "accepted_unverified"

                try:
                    # START is already durably committed. A local logging
                    # exception before the wire fails closed, not a bypass.
                    _identity_marker(self.queue, "start_acknowledged")
                    receipt = await self.read.read_identity(ticket)
                except asyncio.CancelledError:
                    # No detached cleanup during cancellation. START alone
                    # remains authoritative UNKNOWN; never repeat the read.
                    raise
                except Exception:
                    return await close_unknown()
                if receipt is None:
                    return await close_unknown()
                try:
                    result = await self.queue.record_identity(snapshot, ticket, receipt)
                except Exception:
                    # Only a proven pre-dispatch failure permits an UNKNOWN
                    # terminal marker. An uncertain recorder/COMMIT ACK is
                    # reconciled by read-only publication_proof, never a write.
                    if not ticket.record_dispatched:
                        return await close_unknown()
                    _identity_marker(self.queue, "record_unobserved")
                    return "accepted_unverified"
                _identity_marker(self.queue, "terminal_recorded")
                return result
            with operation(lease, Op.VERIFY, known_post=known.post):
                if await verify(known, self.read, lambda: int(time())):
                    mark(Mark.MATCH)
                    await self.queue.known(due, confirm=snapshot)
                    mark(Mark.CONFIRMED)
                    return "confirmed"
            try:
                await self.queue.observe_unmatched(snapshot)
            except Exception:
                pass
            return "accepted_unverified"
        except BlockedError:
            return "no_known_receipt"
