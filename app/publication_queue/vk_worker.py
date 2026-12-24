"""A new worker can recover a proof, never upload handles."""

from time import time

from .vk_adapter import QueueVK, verify
from .vk_contract import Committed
from .vk_diagnostics import Mark, Op, mark, operation
from .vk_queue import BlockedError, VKQueue


class VKWorker:
    def __init__(self, queue: VKQueue, wire, transport, read):
        self.queue = queue
        self.wire = wire
        self.transport = transport
        self.read = read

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
            lease.attempt, self.wire, self.transport, commit, diagnostic_lease=lease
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
            return await self.verify_known(due, lease.target)
        except Exception:
            return "accepted_unverified"

    async def verify_known(self, due, target):
        try:
            snapshot = await self.queue.known(due)
            lease, known = snapshot
            if lease.target != target:
                return "no_known_receipt"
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
