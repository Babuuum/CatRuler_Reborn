"""One local, non-authoritative trace per admitted Cloudflare call."""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

import httpx

from .observation import (
    Channel,
    Method,
    Mode,
    Model,
    Observer,
    Reason,
    Route,
    Signal,
    Stage,
    bind,
    emit,
    physical_mode,
)

_CURRENT = ContextVar("catruler_cf_observation", default=None)


@dataclass(slots=True)
class _Capture:
    observer: Observer
    stage_override: Stage | None = None
    entered: bool = False
    mode: Mode | None = None
    active: bool = True

    def event(self, stage, signal, reason=None, *, method=None, status=None):
        if not self.active:
            return
        emit(
            bind(self.observer, mode=self.mode),
            stage,
            signal,
            reason=reason,
            method=method,
            status=status,
        )


@contextmanager
def capture(observer, *, stage=None):
    safe = bind(observer, mode=None)
    current = _Capture(safe, stage) if safe is not None else None
    token = _CURRENT.set(current)
    try:
        yield current
    finally:
        if current is not None:
            current.active = False
        _CURRENT.reset(token)


def current_capture():
    trace = _CURRENT.get()
    return trace if trace is not None and trace.active else None


async def selected_request(inner, request, trace, stage, method, source, release):
    if (
        type(trace) is not _Capture
        or not trace.active
        or request.method != method.value
    ):
        return await inner.handle_async_request(request)
    trace.mode = physical_mode(source, inner, release_verified=release)
    if trace.mode is None:
        trace.event(stage, Signal.UNKNOWN, Reason.UNRESOLVED)
        return await inner.handle_async_request(request)
    trace.entered = True
    trace.event(stage, Signal.HANDLER_ENTERED, method=method)
    try:
        response = await inner.handle_async_request(request)
    except BaseException:
        trace.event(stage, Signal.TRANSPORT_INTERRUPTED, Reason.UNRESOLVED)
        raise
    try:
        trace.event(
            stage, Signal.HEADERS_RECEIVED, method=method, status=response.status_code
        )
    except Exception:
        pass
    return response


def scope_stage(trace):
    if trace.stage_override is not None:
        return trace.stage_override
    return (
        Stage.CF_IMAGE if trace.observer.scope.frame is not None else Stage.CF_CAPTION
    )


POST = Method.POST
GET = Method.GET


class _SelectedTransport(httpx.AsyncBaseTransport):
    def __init__(self, inner, trace, stage, method, source, release):
        self._inner = inner
        self._observation = (trace, stage, method, source, release)

    async def __aenter__(self):
        await self._inner.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        return await self._inner.__aexit__(exc_type, exc_value, traceback)

    async def aclose(self):
        await self._inner.aclose()

    async def handle_async_request(self, request):
        return await selected_request(self._inner, request, *self._observation)


def selected_transport(inner, trace, stage, method, source, release):
    if type(trace) is not _Capture:
        return inner
    return _SelectedTransport(inner, trace, stage, method, source, release)


def item_selection(kind, route, model):
    trace = current_capture()
    if trace is None:
        return
    selected = None
    if type(kind) is str and type(route) is str and type(model) is str:  # noqa: E721
        if (kind, route, model) == (
            "text",
            Route.CF_CAPTION.value,
            Model.CF_GLM.value,
        ) and trace.observer.scope.frame is None:
            selected = (Route.CF_CAPTION, Model.CF_GLM)
        elif (kind, route, model) == (
            "image",
            Route.CF_IMAGE.value,
            Model.CF_KLEIN.value,
        ) and trace.observer.scope.frame is not None:
            selected = (Route.CF_IMAGE, Model.CF_KLEIN)
    if selected is not None:
        trace.observer = bind(trace.observer, route=selected[0], model=selected[1])


def selected_observer(trace):
    if type(trace) is _Capture and (
        trace.observer.route is Route.CF_CAPTION
        or trace.observer.route is Route.CF_IMAGE
    ):
        return trace.observer
    return None


def billing_observer(observer):
    if type(observer) is Observer:
        return Observer(observer.channel, observer.scope, Route.CF_BILLING)
    return None


def has_bound_release(trace):
    if type(trace) is not _Capture or type(trace.observer.channel) is not Channel:
        return False
    return trace.observer.channel.storage_fingerprint[1] is not None
