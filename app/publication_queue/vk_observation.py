"""Private typed VK telemetry; wrappers and queue state never establish wire proof."""

from contextlib import contextmanager
from uuid import UUID

from app.core.services.generation.cloudflare_observation import (
    capture,
    current_capture,
)
from app.core.services.generation.observation import (
    Observer,
    Route,
    Scope,
    Signal,
    Stage,
    emit,
)

_I = int
_PHYSICAL = frozenset(
    {Stage.VK_GRANT, Stage.VK_TEMP, Stage.VK_SAVE, Stage.VK_WALL, Stage.VK_READ}
)


def scoped(observer, *, attempt=None, ordinal=None):
    if type(observer) is not Observer or type(observer.scope) is not Scope:
        return None
    if attempt is not None and type(attempt) is not UUID:
        return None
    if ordinal is not None and (
        type(ordinal) is not _I or not 1 <= ordinal <= 4
    ):  # noqa: E721
        return None
    original = observer.scope
    return Observer(
        observer.channel,
        Scope(
            original.operation,
            original.epoch,
            original.occurrence,
            attempt if attempt is not None else original.attempt,
            ordinal - 1 if ordinal else None,
            0 if ordinal else None,
        ),
        Route.VK_QUEUE,
    )


@contextmanager
def wire_stage(stage):
    trace = current_capture()
    obs = (
        trace.observer
        if trace is not None and trace.observer.route is Route.VK_QUEUE
        else None
    )
    with capture(obs, stage=stage) as bound:
        yield bound


def current_wire():
    trace = current_capture()
    if (
        trace is not None
        and trace.observer.route is Route.VK_QUEUE
        and type(trace.stage_override) is Stage
        and trace.stage_override in _PHYSICAL
    ):
        return trace
    return None


def current_observer():
    trace = current_capture()
    if trace is not None and trace.observer.route is Route.VK_QUEUE:
        return trace.observer
    return None


def bounded_body(trace):
    if trace is not None and trace.entered:
        trace.event(trace.stage_override, Signal.BODY_COMPLETE)


def event(obs, stage, signal, reason=None):
    emit(obs, stage, signal, reason=reason)
