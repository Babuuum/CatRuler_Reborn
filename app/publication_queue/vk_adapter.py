"""Inert VK port; only exact fixture or role-bound runtime transport."""

import asyncio
import math
from collections.abc import Awaitable, Callable
from contextlib import contextmanager, nullcontext
from copy import copy
from dataclasses import replace
from time import monotonic

import httpx

from app.core.services.posters.poster import (
    RetryUpload,
    VKAdapter,
    VKPhoto,
    VKRejection,
)

from . import vk_temp
from .runtime_vk import BoundVKTransport
from .vk_contract import (
    Attempt,
    Committed,
    Intent,
    KnownPost,
    Observation,
    Outcome,
    PhotoRef,
    Reason,
    Result,
    Saved,
    Stage,
    StageResult,
    Wire,
    positive,
)
from .vk_diagnostics import Mark, Op, failed, observed, operation


async def verify(
    known: KnownPost,
    read: Callable[[int, int, object], Awaitable[Observation]],
    clock: Callable[[], int],
    *,
    monotonic_clock=monotonic,
) -> bool:
    """Independent signed owner/ID lookup. Observation must be from this read."""
    if type(known) is not KnownPost:
        return False
    owner = -known.attempt.group
    try:
        invocation = object()
        start = clock()
        started = monotonic_clock()
        item = await read(owner, known.post, invocation)
        elapsed = monotonic_clock() - started
        end = clock()
        return (
            type(item) is Observation
            and positive(start)
            and positive(end)
            and positive(item.observed)
            and item.invocation is invocation
            and math.isfinite(elapsed)
            and 0 <= elapsed <= 30
            and abs((end - start) - elapsed) <= 1
            and observed(start <= item.observed <= end, Mark.TIMING_OK)
            and item.visible is True
            and type(item.owner) in (int,)
            and item.owner == owner
            and positive(item.post)
            and item.post == known.post
            and type(item.caption) in (str,)
            and observed(
                item.caption == known.attempt.material.caption, Mark.CAPTION_OK
            )
            and type(item.refs) is tuple
            and len(item.refs) == 4
            and all(type(ref) is PhotoRef for ref in item.refs)
            and len(set(item.refs)) == 4
            and observed(item.refs == known.refs, Mark.PHOTOS_OK)
        )
    except (Exception, asyncio.CancelledError) as exc:
        failed(exc)
        return False


class _Dispatch:
    """Per-operation evidence. Only the shared call site marks a wire start."""

    def __init__(self, stage):
        self.stage = stage
        self.wire = Wire.NOT_STARTED
        self.prior: list[StageResult] = []
        self.evidence = None

    def start(self, method):
        if method == "upload":
            self.advance(Stage.TEMP)
        self.wire = Wire.STARTED

    def advance(self, stage, outcome=Outcome.OK, reason=Reason.SUCCESS):
        self.prior.append(StageResult(self.stage, self.wire, outcome, reason))
        self.stage = stage
        self.wire = Wire.NOT_STARTED

    def finish(self, outcome, reason, value=None):
        return Result(self.stage, self.wire, outcome, reason, tuple(self.prior), value)

    def stopped(self, reason):
        return self.finish(Outcome.NOT_SENT, reason)

    def failure(self):
        if self.wire is Wire.NOT_STARTED:
            return self.stopped(Reason.SETUP)
        return self.finish(Outcome.UNKNOWN, Reason.AMBIGUOUS)


class QueueVK:
    """One attempt per instance. The injected committer owns cross-restart exclusion."""

    def __init__(
        self,
        attempt: Attempt,
        wire: VKAdapter,
        transport: httpx.MockTransport | BoundVKTransport,
        commit: Callable[[Intent], Awaitable[Committed | None]],
        *,
        qualified: frozenset[tuple[str, int]] = frozenset(),
        diagnostic_lease=None,
        temp_authority=None,
    ):
        platform = wire.platform
        if not (
            (
                type(transport) is httpx.MockTransport
                or type(transport) is BoundVKTransport
                and transport.matches(platform)
            )
            and type(attempt) is Attempt
            and platform.type == "vk"
            and platform.channel_id == str(attempt.group)
            and platform.photo_token
            and platform.token
        ):
            raise ValueError("invalid offline binding")
        self._attempt = attempt
        self._wire = copy(wire)
        self._wire.platform = replace(platform)
        self._wire.request_timeout = 30
        self._transport = transport
        self._commit = commit
        self._qualified = qualified
        self._diagnostic_lease = diagnostic_lease
        self._temp_authority = temp_authority
        self._used_urls = set()
        self._started: set[int] = set()
        self._photos: dict[int, tuple[Saved, VKPhoto]] = {}
        self._closed = False

    async def _offline_request(self, request):
        # HTTPX logs request.url at INFO after transport returns. Upload URLs
        # are ephemeral capabilities, including their path and query.
        try:
            return await self._transport.handle_async_request(request)
        finally:
            request.url = httpx.URL("https://offline.invalid/")

    def _client(self):
        return httpx.AsyncClient(
            transport=httpx.MockTransport(self._offline_request),
            timeout=self._wire._timeout(),
            trust_env=False,
            follow_redirects=False,
        )

    async def _confirmed(self, intent: Intent) -> bool:
        try:
            ack = await self._commit(intent)
            return type(ack) is Committed and ack.request is intent
        except (Exception, asyncio.CancelledError):
            return False

    @contextmanager
    def _diagnostic(self, dispatch, op, ordinal=0, seq=1):
        if self._diagnostic_lease is None:
            yield
        else:
            with operation(self._diagnostic_lease, op, ordinal, seq) as evidence:
                dispatch.evidence = evidence
                yield

    def _error(self, dispatch: _Dispatch, reply) -> Result:
        if (
            isinstance(reply, VKRejection)
            and (dispatch.stage, reply.code) in self._qualified
        ):
            if dispatch.evidence is not None:
                dispatch.evidence.marks |= Mark.QUALIFIED
            return dispatch.finish(Outcome.REJECTED, Reason.QUALIFIED)
        return dispatch.failure()

    async def save(self, ordinal: int) -> Result:
        dispatch = _Dispatch(Stage.GRANT)
        if not positive(ordinal) or ordinal > 4:
            return dispatch.stopped(Reason.INVALID)
        if self._closed or ordinal in self._started:
            return dispatch.stopped(Reason.BLOCKED)
        self._started.add(ordinal)
        attempt = self._attempt
        try:
            image = attempt.material.frames[ordinal - 1]
            base, params = self._wire._photo_target()
            async with self._client() as client:
                for number in range(1, 4):
                    request = Intent(
                        attempt, "temp", ordinal, number, prior=tuple(dispatch.prior)
                    )
                    if not await self._confirmed(request):
                        return dispatch.stopped(Reason.UNCONFIRMED)
                    strict_bound = (
                        type(self._transport) is BoundVKTransport
                        and self._temp_authority is not None
                    )
                    scope = (
                        self._temp_authority.activate(
                            self._diagnostic_lease, request, self._transport
                        )
                        if strict_bound
                        else nullcontext()
                    )
                    with scope as ticket:
                        if strict_bound and ticket is None:
                            return dispatch.stopped(Reason.UNCONFIRMED)
                        uploaded = await self._wire._temp_once(
                            client,
                            base,
                            params,
                            image,
                            number,
                            strict=True,
                            on_start=dispatch.start,
                            used_urls=self._used_urls,
                            diagnostic_scope=lambda op: self._diagnostic(
                                dispatch, op, ordinal, number
                            ),
                        )
                    if (
                        type(uploaded) is vk_temp.BlankRetry
                        and number < 3
                        and not self._transport.blank_retry_ready(
                            self._diagnostic_lease
                        )
                    ):
                        # The proof was observed, but there is no time for another
                        # acquisition. Do not present a retry decision or use its ticket.
                        if ticket is not None:
                            ticket.blank = False
                        if dispatch.evidence is not None:
                            dispatch.evidence.temp_v5 = replace(
                                dispatch.evidence.temp_v5, decision=2
                            )
                            dispatch.evidence.marks &= ~Mark.RETRY
                        return dispatch.failure()
                    if type(uploaded) in (RetryUpload, vk_temp.BlankRetry):
                        reason = (
                            Reason.TEMP_BLANK
                            if type(uploaded) is vk_temp.BlankRetry
                            else Reason.TRANSIENT_HTTP
                        )
                        if number == 3:
                            return dispatch.finish(Outcome.RETRYABLE_TEMP, reason)
                        dispatch.advance(Stage.GRANT, Outcome.RETRYABLE_TEMP, reason)
                        continue
                    if not isinstance(uploaded, dict):
                        return self._error(dispatch, uploaded)
                    break
                dispatch.advance(Stage.SAVE)
                save_intent = Intent(
                    attempt, "save", ordinal, prior=tuple(dispatch.prior)
                )
                if not await self._confirmed(save_intent):
                    return dispatch.stopped(Reason.UNCONFIRMED)
                if type(self._transport) is BoundVKTransport:
                    self._transport.bind_reuse_payload(save_intent, uploaded)
                with self._diagnostic(dispatch, Op.SAVE, ordinal):
                    photo = await self._wire._save_once(
                        client,
                        base,
                        params,
                        uploaded,
                        strict=True,
                        on_start=dispatch.start,
                    )
                    if not isinstance(photo, VKPhoto):
                        return self._error(dispatch, photo)
                saved = Saved(
                    attempt,
                    ordinal,
                    PhotoRef(photo.owner, photo.photo_id),
                    object(),
                    photo._access_key is not None,
                )
            self._photos[ordinal] = (saved, photo)
            return dispatch.finish(Outcome.OK, Reason.SUCCESS, saved)
        except (Exception, asyncio.CancelledError):
            return dispatch.failure()

    async def wall(self, saved: tuple[Saved, ...]) -> Result:
        dispatch = _Dispatch(Stage.WALL)
        if not self._photos and saved:
            # A restored manifest cannot recreate process-local capabilities.
            self._closed = True
        if (
            self._closed
            or type(saved) is not tuple
            or len(saved) != 4
            or len(self._photos) != 4
        ):
            return dispatch.stopped(Reason.INVALID)
        for ordinal, item in enumerate(saved, 1):
            original, _ = self._photos[ordinal]
            if (
                type(item) is not Saved
                or item.handle is not original.handle
                or type(item.ordinal) not in (int,)
                or type(item.ref) is not PhotoRef
                or type(item.attempt) is not Attempt
                or item != original
            ):
                return dispatch.stopped(Reason.INVALID)
        refs = tuple(item.ref for item in saved)
        if len(set(refs)) != 4:
            return dispatch.stopped(Reason.INVALID)
        self._closed = True
        try:
            async with self._client() as client:
                wall_intent = Intent(self._attempt, "wall", refs=refs)
                if not await self._confirmed(wall_intent):
                    return dispatch.stopped(Reason.UNCONFIRMED)
                with self._diagnostic(dispatch, Op.WALL):
                    attachments = ",".join(
                        self._photos[i][1].render() for i in range(1, 5)
                    )
                    if type(self._transport) is BoundVKTransport:
                        self._transport.bind_reuse_payload(wall_intent, attachments)
                    post = await self._wire._wall_once(
                        client,
                        self._attempt.material.caption,
                        attachments,
                        guid=self._attempt.key.hex,
                        strict=True,
                        on_start=dispatch.start,
                    )
                    if isinstance(post, VKRejection) or post is None:
                        return self._error(dispatch, post)
                return dispatch.finish(
                    Outcome.OK, Reason.SUCCESS, KnownPost(self._attempt, post, refs)
                )
        except (Exception, asyncio.CancelledError):
            return dispatch.failure()
        finally:
            self._photos.clear()
