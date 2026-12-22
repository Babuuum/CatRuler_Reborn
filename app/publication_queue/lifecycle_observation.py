"""Lifecycle-only best-effort signals, independent of domain authorization."""

from dataclasses import dataclass, field
from uuid import UUID

from app.core.services.generation.observation import (
    Channel,
    Observer,
    Reason,
    Route,
    Scope,
    Signal,
    Stage,
    StorageScope,
    bind,
    emit,
)

_S = str
_I = int
_SWEEP_REASON = {
    "missed": Reason.MISSED,
    "prep_unknown": Reason.PREP_UNKNOWN,
    "upload_unknown": Reason.UPLOAD_UNKNOWN,
    "unknown": Reason.INTENT_UNKNOWN,
}


@dataclass(frozen=True, slots=True)
class LifecycleObservation:
    """Trusted composition for one opaque occurrence; never loaded from request data.

    The expected due is matched by object identity at the already-validated
    caller boundary, avoiding extra clock, datetime or policy validation.
    """

    channel: Channel
    target: str = field(repr=False)
    due: object = field(repr=False)
    occurrence: UUID

    def for_spec(self, spec):
        if (
            type(self.channel) is not Channel
            or type(self.channel.storage_scope) is not StorageScope
            or type(self.target) is not _S
            or type(spec.target) is not _S
            or self.target != spec.target
            or spec.due is not self.due
            or type(self.occurrence) is not UUID
            or type(spec.occurrence) is not UUID
            or self.occurrence != spec.occurrence
            or self.channel.storage_scope.epoch != spec.epoch
            or self.channel.storage_fingerprint != (spec.source, spec.image)
        ):
            return None
        return _Occurrence(
            Observer(
                self.channel,
                Scope(self.occurrence, spec.epoch, self.occurrence),
                Route.QUEUE,
            ),
            self.target,
            self.due,
        )


@dataclass(frozen=True, slots=True)
class _Occurrence:
    observer: Observer
    target: str = field(repr=False)
    due: object = field(repr=False)


def for_spec(trace, spec):
    try:
        if type(trace) is LifecycleObservation:
            return trace.for_spec(spec)
    except Exception:
        pass
    return None


def lifecycle(item, stage, signal, reason=None):
    if type(item) is _Occurrence:
        emit(item.observer, stage, signal, reason=reason)


def record_sweep(item, slot, rows):
    try:
        if (
            type(item) is not _Occurrence
            or slot is None
            or type(slot[0]) is not _S
            or slot[0] != item.target
            or slot[1] is not item.due
        ):
            return
        facts = tuple((row.state, row.epoch) for row in rows)
        if not facts:
            lifecycle(item, Stage.SWEEP, Signal.DENIED, Reason.NOT_CLAIMED)
        for state, epoch in facts:
            if type(epoch) is not _I:
                lifecycle(item, Stage.SWEEP, Signal.UNKNOWN, Reason.UNRESOLVED)
            elif epoch != item.observer.scope.epoch:
                lifecycle(item, Stage.SWEEP, Signal.UNKNOWN, Reason.STALE)
            elif type(state) is _S and (reason := _SWEEP_REASON.get(state)) is not None:
                lifecycle(item, Stage.SWEEP, Signal.DURABLE_COMMIT_ACK, reason)
    except Exception:
        pass


def cloudflare_item(item, claim, ordinal):
    try:
        if (
            type(item) is not _Occurrence
            or type(claim.owner) is not UUID
            or type(claim.epoch) is not _I
            or claim.epoch != item.observer.scope.epoch
            or type(claim.target) is not _S
            or claim.target != item.target
            or claim.due != item.due
            or type(ordinal) is not _I
            or not 0 <= ordinal <= 4
        ):
            return None
        scope = item.observer.scope
        return bind(
            item.observer,
            scope=Scope(
                scope.operation,
                scope.epoch,
                scope.occurrence,
                claim.owner,
                ordinal - 1 if ordinal else None,
                0 if ordinal else None,
            ),
            mode=None,
        )
    except Exception:
        return None


def occurrence_observer(item):
    if type(item) is _Occurrence:
        return item.observer
    return None
