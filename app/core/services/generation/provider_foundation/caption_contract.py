"""Versioned daily caption contract; exceptions contain fixed reason codes only."""

import json
import re
import unicodedata


class CaptionContractError(ValueError):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


REASONS = (
    "caption_shape",
    "caption_finish_length",
    "caption_finish_unconfirmed",
    "caption_content_missing",
    "caption_too_long",
    "caption_format",
)


def caption_text(value):
    if type(value) not in (str,) or not value.strip():
        raise CaptionContractError("caption_content_missing")
    if len(value) > 120:
        raise CaptionContractError("caption_too_long")
    # Deliberately bounded grammar, not a language classifier. No normalization
    # or trimming; one sentence, one terminator, letters/numerals and basic prose.
    if (
        value != value.strip()
        or not re.search(r"[А-Яа-яЁё]", value)
        or value[-1] not in ".!?"
        or any(c in ".!?" for c in value[:-1])
        or any(
            not (unicodedata.category(c)[0] in "LN" or c in " ,:;–—-«».!?")
            for c in value
        )
    ):
        raise CaptionContractError("caption_format")
    return value


def choice_caption(value):
    if type(value) not in (dict,):
        raise CaptionContractError("caption_shape")
    choices = value.get("choices")
    if (
        type(choices) not in (list,)
        or len(choices) != 1
        or type(choices[0]) not in (dict,)
    ):
        raise CaptionContractError("caption_shape")
    choice = choices[0]
    reason = choice.get("finish_reason")
    if reason == "length":
        raise CaptionContractError("caption_finish_length")
    if reason != "stop":
        raise CaptionContractError("caption_finish_unconfirmed")
    message = choice.get("message")
    if type(message) not in (dict,):
        raise CaptionContractError("caption_shape")
    return caption_text(message.get("content"))


def cloudflare_caption(body):
    def unique(pairs):
        data = dict(pairs)
        if len(data) != len(pairs):
            raise CaptionContractError("caption_shape")
        return data

    try:
        envelope = json.loads(body, object_pairs_hook=unique)
    except (UnicodeError, ValueError, RecursionError):
        raise CaptionContractError("caption_shape") from None
    if (
        type(envelope) not in (dict,)
        or envelope.get("success") is not True
        or ("errors" in envelope and envelope["errors"] != [])
    ):
        raise CaptionContractError("caption_shape")
    result = envelope.get("result")
    if type(result) not in (dict,) or "response" in result:
        raise CaptionContractError("caption_shape")
    return choice_caption(result)
