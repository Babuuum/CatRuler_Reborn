"""Existing direct Workers Free generation; no ambient settings/bootstrap."""

import asyncio
import json
import re
import warnings
from dataclasses import dataclass, field
from io import BytesIO
from zoneinfo import ZoneInfo

import httpx
from PIL import Image, ImageFile, ImageOps

from app.core.services.generation.post_generator import APIConfig, PostGenerator
from app.core.services.generation.provider_foundation.adapters import (
    MAX_IMAGE_BYTES,
    ProviderError,
)
from app.core.services.generation.provider_foundation.caption_body import BODY_REASONS
from app.core.services.generation.provider_foundation.caption_contract import (
    REASONS,
    CaptionContractError,
    caption_text,
)
from app.core.services.generation.provider_foundation.response_body import (
    GENERATION_REASONS,
)
from app.core.services.generation.provider_foundation.routes import (
    MAX_IMAGE_SEED,
    ROUTES,
)
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.services.catruler_daily import cat_caption_prompt, cat_prompt, slot_image_seeds
from app.services.catruler_workers_free import DAILY_PAIR, DailyWorkersFreePolicy
from app.services.provider_account_billing import normalize_account

from .domain import ALBUM_FRAME_LIMIT, FRAME_LIMIT, digest, utc
from .provider_wire_trace import (
    ParserOutcome,
    Phase,
    Reason,
    caption_parse_reason,
    make_trace,
    transport_reason,
)


@dataclass(frozen=True)
class Recipe:
    account: str = field(repr=False)
    slot: str
    prompt: str = field(repr=False)
    seeds: tuple[int, ...]
    caption_version: int = 1

    @classmethod
    def from_due(cls, account, due, *, caption_version=1):
        slot = utc(due).astimezone(ZoneInfo("Europe/Moscow")).strftime("%Y%m%d-%H")
        return cls(
            account, slot, cat_prompt(slot), slot_image_seeds(slot), caption_version
        )

    def item_prompt(self, ordinal):
        return (
            cat_caption_prompt(self.slot)
            if ordinal == 0 and self.caption_version == 2
            else self.prompt
        )

    def item(self, ordinal):
        if type(ordinal) not in (int,) or not 0 <= ordinal <= 4:
            raise ValueError("Invalid generation ordinal")
        kind = "text" if ordinal == 0 else "image"
        route = ROUTES[DAILY_PAIR[kind]]
        return (
            kind,
            route.key,
            route.model,
            self.seeds[ordinal - 1] if ordinal else None,
        )

    def fingerprint(self, ordinal):
        return digest(
            json.dumps(
                (
                    (
                        "catruler-workers-free-caption-v2"
                        if ordinal == 0 and self.caption_version == 2
                        else "catruler-workers-free-v1"
                    ),
                    self.account,
                    self.slot,
                    self.item_prompt(ordinal),
                    self.item(ordinal),
                    ordinal,
                ),
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode()
        )


def item_bytes(ordinal, value, *, caption_version=1):
    if ordinal == 0:
        if caption_version == 2:
            return caption_text(value).encode("utf-8")
        caption = value.strip() if type(value) in (str,) else ""
        if not caption or len(caption) > 400:
            raise ValueError("Invalid generation caption")
        try:
            return caption.encode("utf-8")
        except UnicodeError:
            raise ValueError("Invalid generation caption") from None
    image_fingerprint(value)
    return value


class ImagePayloadError(ValueError):
    """Fixed local image-validation observation."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def image_fingerprint(value):
    """Identity of the bounded first decoded image, independent of stored bytes.

    Final markers screen simple truncation; they do not prove strict EOF. Bounded
    opaque suffixes may travel with the original provider bytes. No second stream
    is decoded, and metadata or suffixes never contribute to identity.
    """
    return _bounded_image_fingerprint(value, FRAME_LIMIT)


def _bounded_image_fingerprint(value, byte_limit):
    if type(value) not in (bytes,) or not 0 < len(value) <= byte_limit:
        raise ImagePayloadError("image_decode_or_bounds")
    if value.startswith(b"\x89PNG\r\n\x1a\n") and value.endswith(
        b"\x00\x00\x00\x00IEND\xaeB`\x82"
    ):
        expected = "PNG"
    elif value.startswith(b"\xff\xd8\xff") and value.endswith(b"\xff\xd9"):
        expected = "JPEG"
    else:
        raise ImagePayloadError("image_decode_or_bounds")
    if ImageFile.LOAD_TRUNCATED_IMAGES:
        raise ImagePayloadError("image_decode_or_bounds")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            for verify in (True, False):
                with Image.open(BytesIO(value), formats=[expected]) as image:
                    width, height = image.size
                    if (
                        image.format != expected
                        or not 0 < width <= 2048
                        or not 0 < height <= 2048
                        or width * height > 4_000_000
                        or getattr(image, "n_frames", 1) != 1
                    ):
                        raise ImagePayloadError("image_decode_or_bounds")
                    if verify:
                        image.verify()
                    else:
                        image.load()
                        with image.convert("RGBA") as rgba:
                            dimensions = width.to_bytes(4, "big") + height.to_bytes(
                                4, "big"
                            )
                            return digest(dimensions + rgba.tobytes())
    except Exception:
        raise ImagePayloadError("image_decode_or_bounds") from None
    raise ImagePayloadError("image_decode_or_bounds")


def album_delivery_frame(value):
    """Bound the *stored* delivery material before its durable winner hashes.

    Keep already small verified bytes unchanged. For large provider frames,
    preserve dimensions/quality first; shrink only if compression alone fails.
    Does not change the provider request, accounting or historic material.
    """
    # Provider input may exceed the *delivery* limit. Its existing wire cap
    # and the decoder's pixel/dimension/frame bounds still apply.
    _bounded_image_fingerprint(value, MAX_IMAGE_BYTES)
    if len(value) <= ALBUM_FRAME_LIMIT:
        return value
    try:
        with Image.open(BytesIO(value)) as source:
            oriented = ImageOps.exif_transpose(source)
            with oriented.convert("RGBA") as rgba:
                rgb = Image.new("RGB", rgba.size, "white")
                rgb.paste(rgba, mask=rgba.getchannel("A"))
            if oriented is not source:
                oriented.close()
        with rgb:
            width, height = rgb.size
            for scale in (1, 0.9, 0.8, 0.65, 0.5, 0.35):
                size = (max(1, int(width * scale)), max(1, int(height * scale)))
                with rgb.resize(size, Image.Resampling.LANCZOS) as frame:
                    for quality in (92, 88, 84, 80, 76, 70, 60):
                        out = BytesIO()
                        frame.save(out, "JPEG", quality=quality, optimize=True)
                        data = out.getvalue()
                        if len(data) <= ALBUM_FRAME_LIMIT:
                            image_fingerprint(data)
                            return data
    except Exception:
        raise ImagePayloadError("image_decode_or_bounds") from None
    raise ImagePayloadError("image_decode_or_bounds")


@dataclass
class GenerationObservation:
    # Handler entry is directly observed, not inferred from a reservation.
    # It does not imply the upstream received or accepted the request.
    handler_entered: bool = False
    http_status: int | None = None
    body_complete: bool = False
    response_closed: bool = False
    transport_reason: str | None = None
    caption_reason: str | None = None
    generation_reason: str | None = None

    def transport_failed(self, error):
        for kind, reason in (
            (httpx.ConnectTimeout, "connect_timeout"),
            (httpx.ReadTimeout, "read_timeout"),
            (httpx.WriteTimeout, "write_timeout"),
            (httpx.PoolTimeout, "pool_timeout"),
        ):
            if isinstance(error, kind):
                self.transport_reason = reason
                return
        self.transport_reason = "transport_error"

    def failure(
        self, *, storage=False, timed_out=False, quota=False, include_generation=True
    ):
        if storage:
            stage, reason = "storage", "storage_or_ack_unconfirmed"
        elif not self.handler_entered:
            stage, reason = "pre_wire", "pre_wire_unconfirmed"
        elif self.caption_reason in BODY_REASONS:
            reason = self.caption_reason
            stage = (
                "transport"
                if reason in ("caption_body_read", "caption_body_close")
                else "response"
            )
        elif include_generation and self.generation_reason in GENERATION_REASONS:
            reason = self.generation_reason
            stage = "transport" if reason in ("body_read", "body_close") else "response"
        elif self.transport_reason:
            stage, reason = "transport", self.transport_reason
        elif timed_out:
            stage, reason = "transport", "operation_timeout"
        elif self.http_status is None:
            stage, reason = "transport", "transport_error"
        elif quota:
            stage, reason = "response", "free_cap_exhausted"
        elif not 200 <= self.http_status < 300:
            stage, reason = "response", "upstream_http"
        else:
            stage, reason = "response", (
                self.caption_reason
                if self.caption_reason in REASONS
                else "response_invalid_or_unconfirmed"
            )
        return dict(
            stage=stage,
            reason=reason,
            handler_entered=self.handler_entered,
            http_status=self.http_status,
        )


class _ObservedBody(httpx.AsyncByteStream):
    def __init__(self, stream, observation):
        self._stream, self._observation = stream, observation

    async def __aiter__(self):
        try:
            async for chunk in self._stream:
                yield chunk
            self._observation.body_complete = True
        except Exception as exc:
            self._observation.transport_failed(exc)
            raise

    async def aclose(self):
        await self._stream.aclose()
        self._observation.response_closed = True


class _ObservedGenerationTransport(httpx.AsyncBaseTransport):
    def __init__(self, factory, before_wire, observation, trace=None, operation=None):
        self._factory, self._before_wire = factory, before_wire
        self._observation, self._inner = observation, None
        self._trace = trace
        self._operation = operation

    async def handle_async_request(self, request):
        if self._observation.handler_entered:
            raise ProviderError("Duplicate generation handler denied")
        if self._before_wire is not None:
            await self._before_wire()
        if self._inner is None:
            self._inner = self._factory()
        if self._operation is not None:
            await self._operation.fence(request)
            self._operation.enter(request)
        self._observation.handler_entered = True
        if self._trace is not None:
            self._trace.enter()
        try:
            response = await self._inner.handle_async_request(request)
            if (
                type(response.status_code) in (int,)
                and 100 <= response.status_code <= 599
            ):
                self._observation.http_status = response.status_code
            if not response.is_stream_consumed:
                response.stream = _ObservedBody(response.stream, self._observation)
            elif self._operation is not None and response.is_closed:
                self._observation.body_complete = self._observation.response_closed = (
                    True
                )
            if self._trace is not None:
                self._trace.headers(response)
                self._trace.wrap_response(response)
            return response
        except Exception as exc:
            self._observation.transport_failed(exc)
            if self._trace is not None:
                self._trace.failure(transport_reason(exc))
            raise
        except asyncio.CancelledError:
            if self._trace is not None:
                self._trace.failure(Reason.CANCELLED)
            raise

    async def aclose(self):
        if self._inner is not None:
            try:
                await self._inner.aclose()
            except BaseException as exc:
                if self._operation is not None:
                    self._observation.transport_failed(exc)
                if self._trace is not None:
                    self._trace.failure(
                        Reason.CANCELLED
                        if isinstance(exc, asyncio.CancelledError)
                        else Reason.TRANSPORT_CLOSE
                    )
                raise
            else:
                if self._trace is not None:
                    self._trace.transport_closed()


class DailyGeneration:
    """Sequential caller creates a dedicated instance from trusted server settings."""

    def __init__(
        self,
        settings,
        policy: DailyWorkersFreePolicy,
        *,
        transport_factory=None,
        before_wire=None,
        trace_scope=None,
        trace_sink=None,
        album_delivery=False,
    ):
        if type(album_delivery) not in (bool,):
            raise ValueError("Exact album delivery mode required")
        self._album_delivery = album_delivery
        if type(policy) not in (DailyWorkersFreePolicy,):
            raise ValueError("Exact direct Workers Free policy required")
        self.policy = policy
        self._settings = settings
        self._transport_factory = transport_factory or (
            lambda: httpx.AsyncHTTPTransport(retries=0)
        )
        self._before_wire = before_wire
        self.observation = None
        self._busy = False
        self._trace_scope, self._trace_sink = trace_scope, trace_sink
        self._trace_owner = None
        self._wire_trace = None
        self._trace_parser = ParserOutcome.NOT_RUN

    def bind_trace_claim(self, claim):
        scope = self._trace_scope
        if scope is None:
            return
        if (claim.due, claim.epoch) != (scope.due, scope.epoch) or (
            self._trace_owner is not None and self._trace_owner != claim.owner
        ):
            self._trace_scope = None
            self._trace_owner = None
            return
        self._trace_owner = claim.owner

    def finish_wire_trace(self, authority, terminal):
        trace, self._wire_trace = self._wire_trace, None
        if trace is not None:
            trace.finish(
                parser=self._trace_parser, authority=authority, terminal=terminal
            )
            trace.emit_once()

    async def preflight(self, recipe):
        if (
            type(recipe) not in (Recipe,)
            or type(recipe.caption_version) not in (int,)
            or recipe.caption_version not in (1, 2)
            or not re.fullmatch(r"[0-9]{8}-[0-9]{2}", recipe.slot)
            or recipe.prompt != cat_prompt(recipe.slot)
            or type(recipe.seeds) not in (tuple,)
            or len(recipe.seeds) != 4
            or not all(
                type(seed) in (int,) and 1 <= seed <= MAX_IMAGE_SEED
                for seed in recipe.seeds
            )
            or recipe.seeds != slot_image_seeds(recipe.slot)
        ):
            raise ProviderError("Verified seed and recipe configuration required")
        image_route = ROUTES.get(DAILY_PAIR["image"])
        if image_route is None or image_route.supports_seed is not True:
            raise ProviderError("Verified seed route required")
        account = getattr(self._settings, "CLOUDFLARE_ACCOUNT_ID", None)
        key = getattr(self._settings, "CLOUDFLARE_API_TOKEN", "")
        for kind, route_key in DAILY_PAIR.items():
            route = ROUTES.get(route_key)
            if (
                route is None
                or not route.enabled
                or route.provider != "cloudflare"
                or route.modality != kind
                or normalize_account("cloudflare", account) != recipe.account
                or not (
                    await self.policy.status(
                        APIConfig(
                            url="",
                            api_key=key,
                            model=route.model,
                            provider="cloudflare",
                            route_key=route_key,
                            account_id=account,
                        )
                    )
                ).allowed
            ):
                raise ProviderError("Direct Workers Free route denied")

    async def generate(
        self, recipe, ordinal, admit, *, wire_guard=None, operation=None
    ):
        if self._busy:
            raise ProviderError("Concurrent generation instance use denied")
        self._busy = True
        observation = GenerationObservation()
        self.observation = observation
        scope = self._trace_scope
        self._wire_trace = make_trace(
            (
                scope.for_claim(self._trace_owner, ordinal, 0 if ordinal == 0 else None)
                if scope is not None
                else None
            ),
            Phase.CF_CAPTION if ordinal == 0 else Phase.CF_IMAGE,
            sink=self._trace_sink,
        )
        self._trace_parser = ParserOutcome.NOT_RUN
        called = False
        try:
            await self.preflight(recipe)
            kind, route, _, seed = recipe.item(ordinal)
            if await admit() is not True:
                if self._wire_trace is not None:
                    self._wire_trace.failure(Reason.PRE_WIRE_DENIED)
                raise ProviderError("Generation dispatch not confirmed")

            async def before_wire():
                if self._before_wire is not None:
                    await self._before_wire()
                if wire_guard is not None:
                    await wire_guard()

            # Constructor and both HTTP client layers are downstream of commit ACK.
            generator = PostGenerator(
                self._settings,
                text_model=DAILY_PAIR["text"],
                image_model=DAILY_PAIR["image"],
                foundation_transport_factory=lambda: _ObservedGenerationTransport(
                    self._transport_factory,
                    before_wire,
                    observation,
                    self._wire_trace,
                    operation,
                ),
            )
            generator._bind_daily_workers_free(self.policy)
            if operation is not None:
                generator._daily_operation_budget = operation
            generator._daily_generation_rejected = lambda reason: setattr(
                observation, "generation_reason", reason
            )
            if ordinal == 0 and recipe.caption_version == 2:
                generator._daily_caption_rejected = lambda reason: setattr(
                    observation, "caption_reason", reason
                )

            async def consume(actual_kind, actual_route):
                nonlocal called
                if called or (actual_kind, actual_route) != (kind, route):
                    raise ProviderError("Generation admission mismatch")
                called = True

            generator.retry_admission = consume
            if kind == "text":
                result, provider = await generator.generate_text(
                    recipe.item_prompt(ordinal)
                )
            else:
                result, provider = await generator.generate_image(
                    recipe.prompt, seed=seed
                )
            if not called or provider != "cloudflare":
                if ordinal == 0 and recipe.caption_version == 2:
                    observation.caption_reason = "caption_result_binding"
                else:
                    observation.generation_reason = "generation_result_binding"
                raise ProviderError("Generation result not bound to dispatch")
            data = (
                album_delivery_frame(result)
                if ordinal and self._album_delivery
                else item_bytes(ordinal, result, caption_version=recipe.caption_version)
            )
            if operation is not None and operation.remaining <= 0:
                raise TimeoutError("stock attempt deadline")
            self._trace_parser = ParserOutcome.ACCEPTED
            return data
        except CaptionContractError as exc:
            observation.caption_reason = exc.reason
            self._trace_parser = ParserOutcome.DENIED
            if self._wire_trace is not None:
                self._wire_trace.failure(caption_parse_reason(exc.reason))
            raise
        except ImagePayloadError as exc:
            observation.generation_reason = exc.reason
            self._trace_parser = ParserOutcome.DENIED
            if self._wire_trace is not None:
                self._wire_trace.failure(Reason.PARSE)
            raise
        except DefinitiveQuotaDeniedError:
            self._trace_parser = ParserOutcome.DENIED
            raise
        except asyncio.CancelledError:
            if self._wire_trace is not None:
                self._wire_trace.failure(Reason.CANCELLED)
            self._trace_parser = ParserOutcome.UNKNOWN
            raise
        except Exception:
            if observation.handler_entered:
                self._trace_parser = ParserOutcome.UNKNOWN
                if (
                    (
                        observation.caption_reason in REASONS
                        or observation.generation_reason in GENERATION_REASONS
                    )
                    and observation.caption_reason
                    not in ("caption_body_read", "caption_body_close")
                    and observation.generation_reason not in ("body_read", "body_close")
                ):
                    self._trace_parser = ParserOutcome.DENIED
                    if self._wire_trace is not None:
                        self._wire_trace.failure(
                            caption_parse_reason(observation.caption_reason)
                            if ordinal == 0
                            else Reason.PARSE
                        )
            raise
        finally:
            self._busy = False
