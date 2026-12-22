"""Compatibility facade preserving the strict V3 caption response diagnostics."""

from .caption_contract import CaptionContractError
from .response_body import BodyError, BodyProfile, read_provider_reply
from .response_body import Encoding as Encoding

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

_REASON = {
    "body_read": "caption_body_read",
    "body_close": "caption_body_close",
    "body_encoding": "caption_encoding",
    "body_wire_cap": "caption_wire_cap",
    "body_decoded_cap": "caption_decoded_cap",
    "body_decode": "caption_decode",
}


async def read_caption_body(client, url, *, cap, **kwargs):
    try:
        return await read_provider_reply(
            client,
            "POST",
            url,
            profile=BodyProfile.CLOUDFLARE_CAPTION,
            cap=cap,
            **kwargs,
        )
    except BodyError as exc:
        # V3 previously counted explicitly prebuffered identity as wire bytes.
        # Preserve its historical DSL diagnostic while not asserting wire evidence.
        reason = "caption_wire_cap" if exc.buffered else _REASON[exc.reason]
        raise CaptionContractError(reason) from None
