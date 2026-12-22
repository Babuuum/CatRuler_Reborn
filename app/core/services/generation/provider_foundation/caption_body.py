"""One bounded raw-reader path for an admitted strict Cloudflare caption."""

import zlib
from dataclasses import dataclass, field
from enum import StrEnum

import httpx

from .caption_contract import CaptionContractError


class Encoding(StrEnum):
    IDENTITY = "identity"
    GZIP = "gzip"
    DEFLATE = "deflate"


BODY_REASONS = (
    "caption_body_read",
    "caption_body_close",
    "caption_encoding",
    "caption_wire_cap",
    "caption_decoded_cap",
    "caption_decode",
    "caption_quota_unconfirmed",
    "caption_result_binding",
)


@dataclass(frozen=True)
class CaptionBody:
    status: int
    encoding: Encoding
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
            raise CaptionContractError("caption_wire_cap")
        if inflater is not None:
            try:
                chunk = inflater.decompress(chunk, cap - len(result) + 1)
            except zlib.error:
                raise CaptionContractError("caption_decode") from None
        if len(result) + len(chunk) > cap:
            raise CaptionContractError("caption_decoded_cap")
        if inflater is not None and (inflater.unused_data or inflater.unconsumed_tail):
            raise CaptionContractError("caption_decode")
        result.extend(chunk)

    if response.is_stream_consumed:
        # Keep support for explicitly buffered identity transports. Do not treat
        # HTTPX's already-decoded content as compressed raw wire evidence.
        if inflater is not None:
            raise CaptionContractError("caption_decode")
        append(response.content)
    else:
        # HTTPX aiter_raw closes at EOF; read the transport's raw AsyncByteStream
        # directly so the required close has its own diagnostic stage.
        async for chunk in response.stream:
            append(chunk)
    if inflater is not None and not inflater.eof:
        raise CaptionContractError("caption_decode")
    return bytes(result)


async def read_caption_body(client, url, *, cap, **kwargs):
    # Explicit response ownership: an error during close cannot replace an
    # already-observed read failure or cancellation.
    request = client.build_request(
        "POST", url, headers={"Accept-Encoding": "identity"}, **kwargs
    )
    response = await client.send(request, stream=True)
    failed = True
    try:
        status = response.status_code
        if status not in (200, 429):
            body = CaptionBody(status, Encoding.IDENTITY, b"")
        else:
            codings = response.headers.get_list("content-encoding")
            try:
                encoding = (
                    Encoding(codings[0].strip().lower())
                    if codings
                    else Encoding.IDENTITY
                )
            except ValueError:
                raise CaptionContractError("caption_encoding") from None
            if len(codings) > 1:
                raise CaptionContractError("caption_encoding")
            body = CaptionBody(status, encoding, await _decode(response, encoding, cap))
        failed = False
    except (CaptionContractError, httpx.TimeoutException):
        raise
    except Exception:
        raise CaptionContractError("caption_body_read") from None
    finally:
        try:
            await response.aclose()
        except Exception:
            if not failed:
                raise CaptionContractError("caption_body_close") from None
    return body
