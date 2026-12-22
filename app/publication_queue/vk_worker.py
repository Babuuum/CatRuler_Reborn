"""A new worker can recover a proof, never upload handles."""

from time import time

from app.core.services.generation.cloudflare_observation import capture
from app.core.services.generation.observation import Reason, Signal, Stage

from .vk_adapter import QueueVK, verify
from .vk_contract import Attempt, Committed, KnownPost, Outcome, Result
from .vk_contract import Stage as DomainStage
from .vk_observation import event, scoped
from .vk_queue import BlockedError, Lease, VKQueue


class VKWorker:
    def __init__(self, queue: VKQueue, wire, transport, read, *, _observation=None):
        self.queue = queue
        self.wire = wire
        self.transport = transport
        self.read = read
        self._observation = _observation

    async def send_once(self, due, *, bind_photo=None):
        lease = await self.queue.claim(due)
        if lease is None:
            event(self._observation, Stage.VK_WALL, Signal.DENIED, Reason.NOT_CLAIMED)
            return "idle"
        operation = _lease_scope(self._observation, lease)
        event(operation, Stage.CLAIM, Signal.DURABLE_COMMIT_ACK)
        if bind_photo is not None and bind_photo(lease) is not True:
            event(operation, Stage.VK_BROKER, Signal.DENIED, Reason.NO_WIRE)
            return "upload_unknown"
        pending = None
        save_uncertainty = None

        async def commit(request):
            nonlocal pending, save_uncertainty
            previous = pending
            item = (
                scoped(operation, ordinal=request.ordinal)
                if operation is not None
                else None
            )
            stage = _intent_stage(request) if item is not None else None
            try:
                ack = await self.queue.reserve(lease, request, previous)
            except Exception:
                ack = None
            if type(ack) is Committed and ack.request is request:
                pending = request
                event(item, Stage.HANDOFF, Signal.DURABLE_COMMIT_ACK)
                event(item, stage, Signal.STARTED)
                return ack
            event(item, stage, Signal.UNKNOWN, Reason.ACK_UNKNOWN)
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

        adapter = QueueVK(lease.attempt, self.wire, self.transport, commit)
        saved = []
        try:
            for ordinal in range(1, 5):
                item = scoped(operation, ordinal=ordinal)
                with capture(item):
                    result = await adapter.save(ordinal)
                _result(item, result)
                if save_uncertainty is not None:
                    return save_uncertainty
                if pending is None:
                    return "upload_unknown"
                verdict = await _finish(self.queue, item, lease, pending, result)
                if not verdict:
                    return "upload_unknown"
                pending = None
                saved.append(result.value)
            with capture(operation):
                result = await adapter.wall(tuple(saved))
            _result(operation, result)
            if pending is None or not await _finish(
                self.queue, operation, lease, pending, result
            ):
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
                event(
                    self._observation, Stage.VK_RECONCILE, Signal.DENIED, Reason.STALE
                )
                return "no_known_receipt"
            observation = (
                _lease_scope(self._observation, lease)
                if type(known) is KnownPost
                else None
            )
            event(observation, Stage.VK_RECONCILE, Signal.KNOWN_DURABLE_RECEIPT)
            with capture(observation):
                proven = await verify(known, self.read, lambda: int(time()))
            if proven:
                event(observation, Stage.VK_RECONCILE, Signal.PROOF_CHECKED)
                try:
                    await self.queue.known(due, confirm=snapshot)
                except Exception:
                    event(
                        observation,
                        Stage.VK_RECONCILE,
                        Signal.UNKNOWN,
                        Reason.ACK_UNKNOWN,
                    )
                    raise
                event(observation, Stage.VK_RECONCILE, Signal.DURABLE_COMMIT_ACK)
                return "confirmed"
            event(observation, Stage.VK_RECONCILE, Signal.UNKNOWN, Reason.UNRESOLVED)
            return "accepted_unverified"
        except BlockedError:
            event(
                self._observation, Stage.VK_RECONCILE, Signal.DENIED, Reason.NOT_CLAIMED
            )
            return "no_known_receipt"


def _lease_scope(obs, lease):
    if obs is None or type(lease) is not Lease or type(lease.attempt) is not Attempt:
        return None
    if type(lease.epoch) is not int or lease.epoch != obs.scope.epoch:  # noqa: E721
        return None
    return scoped(obs, attempt=lease.attempt.key)


def _result(obs, result):
    if obs is None or type(result) is not Result:
        return
    for part in (*result.prior, result):
        stage = {
            DomainStage.GRANT: Stage.VK_GRANT,
            DomainStage.TEMP: Stage.VK_TEMP,
            DomainStage.SAVE: Stage.VK_SAVE,
            DomainStage.WALL: Stage.VK_WALL,
        }.get(part.stage)
        if part.outcome is Outcome.OK:
            event(obs, stage, Signal.PARSED)
        elif part.outcome is Outcome.REJECTED:
            event(obs, stage, Signal.DEFINITIVE_REJECT)
        elif part.outcome is Outcome.RETRYABLE_TEMP:
            event(obs, stage, Signal.PROOF_CHECKED, Reason.FAILED)
        else:
            event(obs, stage, Signal.UNKNOWN, Reason.UNRESOLVED)


def _intent_stage(intent):
    return {"temp": Stage.VK_TEMP, "save": Stage.VK_SAVE, "wall": Stage.VK_WALL}.get(
        intent.stage
    )


async def _finish(queue, obs, lease, pending, result):
    stage = _intent_stage(pending) if obs is not None else None
    try:
        done = await queue.finish(lease, pending, result)
    except Exception:
        event(obs, stage, Signal.UNKNOWN, Reason.ACK_UNKNOWN)
        raise
    if done is True:
        event(obs, stage, Signal.DURABLE_COMMIT_ACK)
    elif done is False:
        event(obs, stage, Signal.DURABLE_COMMIT_ACK, Reason.UNRESOLVED)
    return done
