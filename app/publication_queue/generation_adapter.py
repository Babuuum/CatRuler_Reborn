"""Existing direct Workers Free generation; no ambient settings/bootstrap."""

import json
import re
import warnings
from dataclasses import dataclass, field
from io import BytesIO
from zoneinfo import ZoneInfo

from PIL import Image, ImageFile

from app.core.services.generation.cloudflare_observation import (
    current_capture,
    item_selection,
)
from app.core.services.generation.observation import Reason, Signal, Stage
from app.core.services.generation.post_generator import APIConfig, PostGenerator
from app.core.services.generation.provider_foundation.adapters import ProviderError
from app.core.services.generation.provider_foundation.routes import (
    MAX_IMAGE_SEED,
    ROUTES,
)
from app.services.catruler_daily import cat_prompt, slot_image_seeds
from app.services.catruler_workers_free import DAILY_PAIR, DailyWorkersFreePolicy
from app.services.provider_account_billing import normalize_account

from .domain import FRAME_LIMIT, digest, utc


@dataclass(frozen=True)
class Recipe:
    account: str = field(repr=False)
    slot: str
    prompt: str = field(repr=False)
    seeds: tuple[int, ...]

    @classmethod
    def from_due(cls, account, due):
        slot = utc(due).astimezone(ZoneInfo("Europe/Moscow")).strftime("%Y%m%d-%H")
        return cls(account, slot, cat_prompt(slot), slot_image_seeds(slot))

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
                    "catruler-workers-free-v1",
                    self.account,
                    self.slot,
                    self.prompt,
                    self.item(ordinal),
                    ordinal,
                ),
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode()
        )


def item_bytes(ordinal, value):
    if ordinal == 0:
        caption = value.strip() if type(value) in (str,) else ""
        if not caption or len(caption) > 400:
            raise ValueError("Invalid generation caption")
        try:
            return caption.encode("utf-8")
        except UnicodeError:
            raise ValueError("Invalid generation caption") from None
    image_fingerprint(value)
    return value


def image_fingerprint(value):
    """Identity of the bounded first decoded image, independent of stored bytes.

    Final markers screen simple truncation; they do not prove strict EOF. Bounded
    opaque suffixes may travel with the original provider bytes. No second stream
    is decoded, and metadata or suffixes never contribute to identity.
    """
    if type(value) not in (bytes,) or not 0 < len(value) <= FRAME_LIMIT:
        raise ValueError("Invalid generation image")
    if value.startswith(b"\x89PNG\r\n\x1a\n") and value.endswith(
        b"\x00\x00\x00\x00IEND\xaeB`\x82"
    ):
        expected = "PNG"
    elif value.startswith(b"\xff\xd8\xff") and value.endswith(b"\xff\xd9"):
        expected = "JPEG"
    else:
        raise ValueError("Invalid generation image")
    if ImageFile.LOAD_TRUNCATED_IMAGES:
        raise ValueError("Unsafe image decoder configuration")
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
                        raise ValueError("Invalid generation image")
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
        raise ValueError("Invalid generation image") from None
    raise ValueError("Invalid generation image")


class DailyGeneration:
    """Sequential caller creates a dedicated instance from trusted server settings."""

    def __init__(
        self, settings, policy: DailyWorkersFreePolicy, *, transport_factory=None
    ):
        if type(policy) not in (DailyWorkersFreePolicy,):
            raise ValueError("Exact direct Workers Free policy required")
        self.policy = policy
        self._settings = settings
        self._transport_factory = transport_factory
        self._busy = False

    async def preflight(self, recipe):
        if (
            type(recipe) not in (Recipe,)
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

    async def generate(self, recipe, ordinal, admit):
        if self._busy:
            raise ProviderError("Concurrent generation instance use denied")
        self._busy = True
        called = False
        try:
            await self.preflight(recipe)
            kind, route, model, seed = recipe.item(ordinal)
            item_selection(kind, route, model)
            if await admit() is not True:
                raise ProviderError("Generation dispatch not confirmed")
            # Constructor and both HTTP client layers are downstream of commit ACK.
            generator = PostGenerator(
                self._settings,
                text_model=DAILY_PAIR["text"],
                image_model=DAILY_PAIR["image"],
                foundation_transport_factory=self._transport_factory,
            )
            generator._bind_daily_workers_free(self.policy)

            async def consume(actual_kind, actual_route):
                nonlocal called
                if called or (actual_kind, actual_route) != (kind, route):
                    raise ProviderError("Generation admission mismatch")
                called = True

            generator.retry_admission = consume
            if kind == "text":
                result, provider = await generator.generate_text(recipe.prompt)
            else:
                result, provider = await generator.generate_image(
                    recipe.prompt, seed=seed
                )
            if not called or provider != "cloudflare":
                raise ProviderError("Generation result not bound to dispatch")
            trace = current_capture()
            try:
                value = item_bytes(ordinal, result)
            except Exception:
                if trace is not None and trace.entered:
                    trace.event(Stage.FORMAT, Signal.UNKNOWN, Reason.INVALID)
                raise
            if trace is not None and trace.entered:
                trace.event(Stage.FORMAT, Signal.PARSED)
            return value
        finally:
            self._busy = False
