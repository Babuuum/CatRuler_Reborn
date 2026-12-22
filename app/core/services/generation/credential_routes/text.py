"""Fixed-endpoint text adapters; the caller owns trusted eligibility policy."""

import asyncio
import json
import re
import time
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import httpx

from ..observation import Method, Signal, emit, observed_transport

GEMINI_MODEL = "gemini-3.1-flash-lite"
GIGACHAT_MODEL = "GigaChat-2"
GEMINI_URL = (
    "https://generativelanguage.googleapis.com/v1beta/models/"
    f"{GEMINI_MODEL}:generateContent"
)
GIGACHAT_OAUTH_URL = "https://ngw.devices.sberbank.ru:9443/api/v2/oauth"
GIGACHAT_CHAT_URL = "https://api.giga.chat/v1/chat/completions"
GIGACHAT_SCOPES = frozenset(
    {"GIGACHAT_API_PERS", "GIGACHAT_API_B2B", "GIGACHAT_API_CORP"}
)
MAX_RESPONSE = 256 * 1024
TrustedPolicy = Callable[[str, str, str | None], bool]


class CredentialRouteError(RuntimeError):
    """Fixed diagnostic category, without upstream content."""


def _authorize(
    policy: TrustedPolicy | None, route: str, model: str, scope: str | None = None
) -> None:
    try:
        allowed = policy is not None and policy(route, model, scope) is True
    except Exception:
        allowed = False
    if not allowed:
        raise CredentialRouteError("generation_not_authorized")


def _text_input(prompt: str) -> None:
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 16000:
        raise CredentialRouteError("invalid_prompt")
    try:
        prompt.encode("utf-8")
    except UnicodeEncodeError:
        pass
    else:
        return
    raise CredentialRouteError("invalid_prompt")


def _credential(value: object, reason: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[!-~]{1,8192}", value):
        raise CredentialRouteError(reason)
    return value


async def _post(
    url: str,
    *,
    headers: dict[str, str],
    transport: httpx.AsyncBaseTransport | None,
    payload: dict[str, Any] | None = None,
    form: dict[str, str] | None = None,
    _obs=None,
    _stage=None,
) -> dict[str, Any]:
    try:
        async with asyncio.timeout(35):
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(30, connect=5),
                transport=observed_transport(transport, _obs, _stage, Method.POST),
                trust_env=False,
                follow_redirects=False,
            ) as client:
                async with client.stream(
                    "POST",
                    url,
                    headers={
                        **headers,
                        "Accept": "application/json",
                        "Accept-Encoding": "identity",
                    },
                    json=payload,
                    data=form,
                ) as response:
                    if not response.is_success:
                        raise CredentialRouteError("upstream_http_error")
                    if (
                        response.headers.get("content-encoding", "identity").lower()
                        != "identity"
                    ):
                        raise CredentialRouteError("unexpected_content_encoding")
                    body = bytearray()
                    async for chunk in response.aiter_raw(chunk_size=16384):
                        if len(body) + len(chunk) > MAX_RESPONSE:
                            raise CredentialRouteError("response_too_large")
                        body.extend(chunk)
                    emit(_obs, _stage, Signal.BODY_COMPLETE)
                    result = json.loads(body)
                    if isinstance(result, dict):
                        emit(_obs, _stage, Signal.PARSED)
                        return result
    except CredentialRouteError:
        raise
    except (httpx.HTTPError, TimeoutError, OSError):
        reason = "upstream_transport_error"
    except (ValueError, RecursionError):
        reason = "invalid_upstream_json"
    else:
        reason = "invalid_upstream_json"
    raise CredentialRouteError(reason)


async def gemini_text(
    prompt: str,
    api_key: str,
    *,
    policy: TrustedPolicy | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    _authorize(policy, "gemini", GEMINI_MODEL)
    _text_input(prompt)
    result = await _post(
        GEMINI_URL,
        headers={"x-goog-api-key": _credential(api_key, "invalid_api_key")},
        transport=transport,
        payload={
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"maxOutputTokens": 512},
        },
    )
    try:
        candidate = result["candidates"][0]
        if candidate["finishReason"] == "STOP":
            parts = candidate["content"]["parts"]
            text = "".join(
                part["text"]
                for part in parts
                if isinstance(part, dict)
                and isinstance(part.get("text"), str)
                and not part.get("thought", False)
            )
            if text.strip():
                return text
    except (IndexError, KeyError, TypeError):
        pass
    raise CredentialRouteError("no_complete_text")


async def gigachat_text(
    prompt: str,
    authorization_key: str,
    *,
    scope: str,
    policy: TrustedPolicy | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    if scope not in GIGACHAT_SCOPES:
        raise CredentialRouteError("invalid_oauth_scope")
    _authorize(policy, "gigachat", GIGACHAT_MODEL, scope)
    _text_input(prompt)
    auth = await _post(
        GIGACHAT_OAUTH_URL,
        headers={
            "Authorization": f"Basic {_credential(authorization_key, 'invalid_authorization_key')}",
            "RqUID": str(uuid4()),
        },
        form={"scope": scope},
        transport=transport,
    )
    token = _credential(auth.get("access_token"), "invalid_access_token")
    expires = auth.get("expires_at")
    # Official examples show epoch seconds and milliseconds. Never use a stale
    # or implausibly long-lived token. No caching or refresh side effects.
    now = time.time()
    if isinstance(expires, bool) or not isinstance(expires, int) or expires > 10**13:
        raise CredentialRouteError("invalid_token_expiry")
    expires_s = expires / 1000 if expires > 10**12 else expires
    if not now < expires_s <= now + 1800 + 60:
        raise CredentialRouteError("invalid_token_expiry")
    _authorize(policy, "gigachat", GIGACHAT_MODEL, scope)
    result = await _post(
        GIGACHAT_CHAT_URL,
        headers={"Authorization": f"Bearer {token}"},
        transport=transport,
        payload={
            "model": GIGACHAT_MODEL,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 512,
            "stream": False,
        },
    )
    try:
        choice = result["choices"][0]
        text = choice["message"]["content"]
        if choice["finish_reason"] == "stop" and isinstance(text, str) and text.strip():
            return text
    except (IndexError, KeyError, TypeError):
        pass
    raise CredentialRouteError("no_complete_text")
