"""Fixed-host transports; no settings, discovery, fallback, or production wiring.

The trusted application policy owns authorization, including verified plan evidence
and atomic quota reservation. A budget estimate is never authorization.
"""

import asyncio
import base64
import binascii
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Literal, Protocol

import httpx

from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError

from .response_body import MAX_RESPONSE_BYTES as MAX_RESPONSE_BYTES
from .response_body import BodyError, BodyProfile, read_provider_reply
from .routes import MAX_IMAGE_SEED, ROUTES, Route

MAX_IMAGE_BYTES = 10 * 1024 * 1024
TIMEOUT = httpx.Timeout(connect=5, read=30, write=30, pool=5)


class ProviderError(Exception):
    """Safe, static public reason: never include upstream bodies or exceptions."""


class ProviderResponseError(ProviderError):
    """Fixed observation from the response parser, never an upstream value."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


class DispatchPolicy(Protocol):
    async def authorize(self, route: Route) -> None:
        """Raise on denial; parent supplies trusted, server-side free-only gate."""


class DenyDispatch:
    async def authorize(self, route: Route) -> None:
        raise ProviderError("Dispatch requires verified server-side free-only policy")


@dataclass(frozen=True)
class Credentials:
    token: str = field(repr=False)
    account_id: str | None = field(default=None, repr=False)

    def __post_init__(self):
        if not self.token or any(ord(c) < 33 or ord(c) > 126 for c in self.token):
            raise ProviderError("Invalid credentials")
        if self.account_id is not None and not re.fullmatch(
            r"[a-fA-F0-9]{32}", self.account_id
        ):
            raise ProviderError("Invalid account identifier")


@dataclass(frozen=True)
class Image:
    data: bytes = field(repr=False)
    mime: str


def image_bytes(data: bytes, mime: str | None = None) -> Image:
    if not data or len(data) > MAX_IMAGE_BYTES:
        raise ProviderResponseError("image_decode_or_bounds")
    detected = None
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        detected = "image/png"
    elif data.startswith(b"\xff\xd8\xff"):
        detected = "image/jpeg"
    elif data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        detected = "image/webp"
    if detected is None or (mime is not None and mime != detected):
        raise ProviderResponseError("image_signature_or_mime_invalid")
    return Image(data, detected)


def base64_image(value: object) -> Image:
    if not isinstance(value, str) or len(value) > (MAX_IMAGE_BYTES + 2) // 3 * 4:
        raise ProviderResponseError("image_base64_invalid")
    try:
        data = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error):
        raise ProviderResponseError("image_base64_invalid") from None
    return image_bytes(data)


def nonempty_text(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ProviderResponseError("provider_envelope_invalid")
    return value


def _choice_text(result):
    choices = result.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        raise ProviderResponseError("provider_envelope_invalid")
    message = choices[0].get("message")
    if not isinstance(message, dict):
        raise ProviderResponseError("provider_envelope_invalid")
    return nonempty_text(message.get("content"))


TaskState = Literal["pending", "succeeded", "failed"]
StatusDecoder = Callable[[dict], TaskState]


class ProviderRegistry:
    """Use via registry from PostGenerator when parent integration is ready.

    A transport is mandatory: constructing this object never opens the network.
    No client with inherited redirects, proxy, headers, or cookies is accepted.
    """

    def __init__(
        self,
        *,
        transport: httpx.AsyncBaseTransport,
        policy: DispatchPolicy | None = None,
        status_decoder: StatusDecoder | None = None,
        caption_rejected: Callable[[str], None] | None = None,
        generation_rejected: Callable[[str], None] | None = None,
        max_polls: int = 20,
        poll_interval: float = 1,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if not 1 <= max_polls <= 60 or not 0 <= poll_interval <= 10:
            raise ProviderError("Invalid polling bounds")
        self._transport = transport
        self._caption_rejected = caption_rejected
        self._generation_rejected = generation_rejected
        self._policy = policy if policy is not None else DenyDispatch()
        self._status_decoder = status_decoder
        self._max_polls = max_polls
        self._poll_interval = poll_interval
        self._sleep = sleep

    async def generate(
        self,
        route_key: str,
        prompt: str,
        credentials: Credentials,
        *,
        seed: int | None = None,
    ) -> str | Image:
        route = ROUTES.get(route_key)
        if route is None or not route.enabled:
            raise ProviderError("Unknown or disabled route")
        if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 10000:
            raise ProviderError("Invalid prompt")
        if seed is not None and (
            not route.supports_seed
            or not isinstance(seed, int)
            or isinstance(seed, bool)
            or not 1 <= seed <= MAX_IMAGE_SEED
        ):
            raise ProviderError("Unsupported image seed")
        if route.provider == "cloudflare" and credentials.account_id is None:
            raise ProviderError("Account identifier required")
        if route.provider == "kandinsky" and self._status_decoder is None:
            raise ProviderError("Verified Kandinsky status decoder required")
        # No boolean flag or budget can bypass this trusted parent-owned gate.
        await self._policy.authorize(route)
        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=TIMEOUT,
                follow_redirects=False,
                trust_env=False,
                headers={"Authorization": f"Bearer {credentials.token}"},
            ) as client:
                if route.provider == "cloudflare":
                    return await self._cloudflare(
                        client, route, prompt, credentials, seed=seed
                    )
                if route.provider == "zveno":
                    response = await self._request(
                        client,
                        "POST",
                        "https://api.zveno.ai/v1/chat/completions",
                        json={
                            "model": route.model,
                            "messages": [{"role": "user", "content": prompt}],
                        },
                    )
                    return _choice_text(self._json(response))
                if route.provider == "kandinsky":
                    return await self._kandinsky(client, prompt)
                raise ProviderError("Unsupported provider")
        except (BodyError, ProviderResponseError) as exc:
            if self._generation_rejected is not None:
                self._generation_rejected(exc.reason)
            raise ProviderResponseError(exc.reason) from None
        except ProviderError:
            raise
        except (httpx.HTTPError, ValueError, KeyError, TypeError, IndexError):
            raise ProviderError("Provider request or response failed") from None

    async def _request(
        self, client, method, url, *, profile=BodyProfile.SUCCESS, **kwargs
    ):
        reply = await read_provider_reply(
            client, method, url, profile=profile, cap=MAX_RESPONSE_BYTES, **kwargs
        )
        if not profile.accepts(reply.status):
            raise ProviderError("Provider returned unsuccessful HTTP status")
        return reply

    @staticmethod
    def _json(response):
        def unique(pairs):
            obj = dict(pairs)
            if len(obj) != len(pairs):
                raise ValueError
            return obj

        def reject_constant(_):
            raise ValueError

        try:
            value = json.loads(
                response.data, object_pairs_hook=unique, parse_constant=reject_constant
            )
        except (UnicodeError, ValueError, RecursionError):
            raise ProviderResponseError("provider_json_invalid") from None
        if not isinstance(value, dict):
            raise ProviderResponseError("provider_envelope_invalid")
        return value

    async def _cloudflare(self, client, route, prompt, credentials, *, seed=None):
        url = (
            "https://api.cloudflare.com/client/v4/accounts/"
            f"{credentials.account_id}/ai/run/{route.model}"
        )
        if route.contract == "multipart-base64":
            form = {"prompt": (None, prompt)}
            if seed is not None:
                form["seed"] = (None, str(seed))
            kwargs = {"files": form}
        elif route.modality == "text":
            text_payload = {"messages": [{"role": "user", "content": prompt}]}
            if route.key == "cf_glm_flash":
                # This fixed route generates short captions, not reasoning traces.
                text_payload.update(
                    chat_template_kwargs={"enable_thinking": False},
                    max_completion_tokens=160,
                )
            kwargs = {"json": text_payload}
        else:
            payload = {"prompt": prompt}
            if seed is not None:
                payload["seed"] = seed
            kwargs = {"json": payload}
        if route.key == "cf_glm_flash" and self._caption_rejected is not None:
            from .caption_body import read_caption_body
            from .caption_contract import (
                CaptionContractError,
                cloudflare_caption,
                cloudflare_quota,
            )

            try:
                reply = await read_caption_body(
                    client, url, cap=MAX_RESPONSE_BYTES, **kwargs
                )
                if reply.status == 200:
                    return cloudflare_caption(reply.data)
                if reply.status == 429:
                    cloudflare_quota(reply.data)
                    raise DefinitiveQuotaDeniedError(
                        "pool", "cloudflare", provider="cloudflare"
                    )
                raise ProviderError("Provider returned unsuccessful HTTP status")
            except CaptionContractError as exc:
                self._caption_rejected(exc.reason)
                raise ProviderError("Invalid daily caption response") from None
        response = await self._request(
            client, "POST", url, profile=BodyProfile.CLOUDFLARE, **kwargs
        )
        envelope = self._json(response)
        if response.status == 429:
            from .caption_contract import (
                CaptionContractError,
                validate_cloudflare_quota,
            )

            try:
                validate_cloudflare_quota(envelope)
            except CaptionContractError:
                raise ProviderResponseError("provider_envelope_invalid") from None
            raise DefinitiveQuotaDeniedError(
                "pool", "cloudflare", provider="cloudflare"
            )
        if envelope.get("success") is not True or (
            "errors" in envelope and envelope["errors"] != []
        ):
            raise ProviderResponseError("provider_envelope_invalid")
        result = envelope.get("result")
        if not isinstance(result, dict):
            raise ProviderResponseError("provider_envelope_invalid")
        if route.modality == "text":
            direct = result.get("response")
            if isinstance(direct, str) and direct.strip():
                return nonempty_text(direct)
            return _choice_text(result)
        if "image" not in result:
            raise ProviderResponseError("provider_envelope_invalid")
        return base64_image(result["image"])

    async def _kandinsky(self, client, prompt):
        base = "https://kandinskyapi.sberdevices.ru/v1/tasks"
        response = await self._request(
            client,
            "POST",
            f"{base}/k6-image-t2i",
            json={
                "censor": True,
                "params": {"query": prompt, "resolution": "1024x1024"},
            },
        )
        task_id = self._json(response).get("task_id")
        if not isinstance(task_id, str) or not re.fullmatch(
            r"[A-Za-z0-9_-]{1,128}", task_id
        ):
            raise ProviderResponseError("provider_envelope_invalid")
        for attempt in range(self._max_polls):
            response = await self._request(client, "GET", f"{base}/{task_id}")
            envelope = self._json(response)
            try:
                state = self._status_decoder(envelope)
            except Exception:
                raise ProviderError("Invalid task status") from None
            if state == "succeeded":
                result = await self._request(client, "GET", f"{base}/{task_id}/result")
                return image_bytes(result.data, result.mime.value)
            if state != "pending":
                raise ProviderError("Task failed or status unknown")
            if attempt + 1 < self._max_polls:
                await self._sleep(self._poll_interval)
        raise ProviderError("Task polling limit reached")
