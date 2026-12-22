"""One bounded raw-reader and explicit response owner for provider profiles."""

import asyncio
import zlib
from dataclasses import dataclass, field
from enum import StrEnum

import httpx

MAX_RESPONSE_BYTES = 15 * 1024 * 1024


class Encoding(StrEnum):
    IDENTITY = "identity"
    GZIP = "gzip"
    DEFLATE = "deflate"


class Mime(StrEnum):
    NONE = ""
    JSON = "application/json"
    PNG = "image/png"
    JPEG = "image/jpeg"
    WEBP = "image/webp"
    OTHER = "other"


class BodyProfile(StrEnum):
    SUCCESS = "success"
    CLOUDFLARE = "cloudflare"
    CLOUDFLARE_CAPTION = "cloudflare_caption"

    def accepts(self, status):
        if self is BodyProfile.CLOUDFLARE_CAPTION:
            return status in (200, 429)
        return 200 <= status < 300 or (self is BodyProfile.CLOUDFLARE and status == 429)


BODY_REASONS = (
    "body_encoding",
    "body_wire_cap",
    "body_decoded_cap",
    "body_decode",
    "body_read",
    "body_close",
)

GENERATION_REASONS = BODY_REASONS + (
    "provider_json_invalid",
    "provider_envelope_invalid",
    "image_base64_invalid",
    "image_signature_or_mime_invalid",
    "image_decode_or_bounds",
    "image_duplicate_pixels",
    "generation_result_binding",
)


class BodyError(ValueError):
    def __init__(self, reason, *, buffered=False):
        super().__init__(reason)
        self.reason = reason
        self.buffered = buffered


@dataclass(frozen=True)
class ProviderReply:
    status: int
    encoding: Encoding
    mime: Mime
    data: bytes = field(repr=False)


async def _decode(response, encoding, cap):
    inflater = (
        None
        if encoding is Encoding.IDENTITY
        else zlib.decompressobj(31 if encoding is Encoding.GZIP else 15)
    )
    result = bytearray()
    wire = 0

    def append(chunk):
        nonlocal wire
        wire += len(chunk)
        if wire > cap:
            raise BodyError("body_wire_cap")
        if inflater is not None:
            try:
                chunk = inflater.decompress(chunk, cap - len(result) + 1)
            except zlib.error:
                raise BodyError("body_decode") from None
        if len(result) + len(chunk) > cap:
            raise BodyError("body_decoded_cap")
        if inflater is not None and (inflater.unused_data or inflater.unconsumed_tail):
            raise BodyError("body_decode")
        result.extend(chunk)

    if response.is_stream_consumed:
        # A buffered identity fixture/transport supplies bytes, not wire evidence.
        # It cannot establish raw compressed input and is never decoded again.
        if inflater is not None:
            raise BodyError("body_decode")
        if len(response.content) > cap:
            raise BodyError("body_decoded_cap", buffered=True)
        return response.content
    # aiter_raw auto-closes at EOF; read the raw stream so the single confirmed
    # response close is independently observed and never replaces an earlier failure.
    async for chunk in response.stream:
        append(chunk)
    if inflater is not None and not inflater.eof:
        raise BodyError("body_decode")
    return bytes(result)


def _mime(response):
    values = response.headers.get_list("content-type")
    if len(values) != 1:
        return Mime.NONE if not values else Mime.OTHER
    value = values[0].split(";", 1)[0].strip().lower()
    try:
        return Mime(value)
    except ValueError:
        return Mime.OTHER


async def read_provider_reply(
    client, method, url, *, profile, cap=MAX_RESPONSE_BYTES, **kwargs
):
    if (
        not isinstance(profile, BodyProfile)
        or type(cap) not in (int,)
        or not 0 < cap <= MAX_RESPONSE_BYTES
    ):
        raise ValueError("Invalid response profile")
    request = client.build_request(
        method, url, headers={"Accept-Encoding": "identity"}, **kwargs
    )
    response = await client.send(request, stream=True)
    failed = True
    try:
        status = response.status_code
        if profile.accepts(status):
            codings = response.headers.get_list("content-encoding")
            if len(codings) > 1:
                raise BodyError("body_encoding")
            try:
                encoding = (
                    Encoding(codings[0].strip().lower())
                    if codings
                    else Encoding.IDENTITY
                )
            except ValueError:
                raise BodyError("body_encoding") from None
            body = ProviderReply(
                status,
                encoding,
                _mime(response),
                await _decode(response, encoding, cap),
            )
        else:
            body = ProviderReply(status, Encoding.IDENTITY, Mime.NONE, b"")
        failed = False
    except (BodyError, httpx.TimeoutException):
        raise
    except Exception:
        raise BodyError("body_read") from None
    finally:
        try:
            await response.aclose()
        except asyncio.CancelledError:
            if not failed:
                raise
        except Exception:
            if not failed:
                raise BodyError("body_close") from None
    return body
